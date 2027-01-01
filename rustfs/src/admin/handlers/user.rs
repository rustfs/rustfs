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

use super::iam_error::iam_error_to_s3_error;
use super::{account_info, group, service_account, user_iam, user_lifecycle, user_policy_binding};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::{
    admin::runtime_sources::current_action_credentials,
    admin::{
        auth::{SelfServiceMutation, authorize_admin_envelope, validate_admin_request},
        handlers::site_replication::site_replication_iam_change_hook,
        router::{AdminOperation, S3Router},
        utils::{encode_compatible_admin_payload, has_space_be, read_compatible_admin_body},
    },
    auth::{check_key_valid, constant_time_eq, get_session_token},
};
use http::header::{CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderMap, StatusCode};
use matchit::Params;
use rustfs_config::{MAX_ADMIN_REQUEST_BODY_SIZE, MAX_IAM_IMPORT_EXPANDED_SIZE, MAX_IAM_IMPORT_SIZE};
use rustfs_credentials::Credentials;
use rustfs_iam::{
    store::{GroupInfo, MappedPolicy, UserType, object::ObjectStore},
    sys::{
        IamSys, NewServiceAccountOpts, SITE_REPLICATOR_SERVICE_ACCOUNT, UpdateServiceAccountOpts, claims_have_policy_boundary,
    },
};
use rustfs_madmin::{
    AccountStatus, AddOrUpdateUserReq, IAMEntities, IAMErrEntities, IAMErrEntity, IAMErrPolicyEntity, SITE_REPL_API_VERSION,
    SRIAMItem, SRIAMUser,
    user::{ImportIAMResult, SRSessionPolicy, SRSvcAccCreate},
};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::path::path_join_buf;
use serde::Deserialize;
use serde_urlencoded::from_bytes;
use std::io::{Read as _, Write};
use std::{collections::HashMap, io::Cursor, str::from_utf8};
use tracing::{debug, warn};
use zip::{ZipArchive, ZipWriter, result::ZipError, write::SimpleFileOptions};

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_USER: &str = "user";
const EVENT_ADMIN_USER_STATE: &str = "admin_user_state";

#[derive(Debug, Deserialize, Default)]
pub struct AddUserQuery {
    #[serde(rename = "accessKey", alias = "access-key")]
    pub access_key: Option<String>,
    pub status: Option<String>,
}

pub fn register_user_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    account_info::register_account_info_route(r)?;
    user_lifecycle::register_user_lifecycle_route(r)?;
    group::register_group_management_route(r)?;
    service_account::register_service_account_route(r)?;
    user_iam::register_user_iam_route(r)?;
    user_policy_binding::register_user_policy_binding_route(r)?;

    Ok(())
}

/// Returns the IAM parent user identity for a temporary (Console/STS) session credential.
///
/// Prefers `parent_user` when non-empty; otherwise reads the JWT `parent` claim.
/// Returns [`None`] when neither is available.
fn temp_identity_parent(requester: &Credentials) -> Option<&str> {
    if !requester.parent_user.is_empty() {
        return Some(requester.parent_user.as_str());
    }
    requester
        .claims
        .as_ref()
        .and_then(|c| c.get("parent"))
        .and_then(|v| v.as_str())
}

/// How the IAM parent identity was resolved for logging (no JWT claim values).
fn parent_identity_source(requester: &Credentials) -> &'static str {
    if !requester.parent_user.is_empty() {
        "parent_user_field"
    } else if requester.claims.as_ref().and_then(|c| c.get("parent")).is_some() {
        "jwt_parent"
    } else {
        "none"
    }
}

/// Returns `true` when admin policy checks should use `deny_only` mode (only explicit **Deny** blocks;
/// absence of **Allow** does not deny).
///
/// Eligible cases:
/// - **Long-term credentials**: target is the requester's own `access_key` and there is no `parent_user`.
/// - **Unrestricted Console/STS session (temp)**: target equals the IAM user this session represents,
///   resolved via [`temp_identity_parent`] as `parent_user` when set, else the JWT claim `parent`
///   (some stores persist only the token), and the session carries no session policy or federated
///   policy boundary.
///
/// Service accounts and policy-bounded sessions always use full Allow/Deny evaluation.
pub(super) fn should_check_deny_only(target_access_key: &str, requester: &Credentials) -> bool {
    if requester.is_service_account() {
        return false;
    }
    if requester.is_temp() {
        return !claims_have_policy_boundary(requester.claims_or_empty())
            && temp_identity_parent(requester).is_some_and(|p| p == target_access_key);
    }
    target_access_key == requester.access_key && requester.parent_user.is_empty()
}

/// Returns `true` when a derived credential (Console/STS session or service account) targets the
/// long-term IAM user it was minted from.
///
/// SECURITY: [`should_check_deny_only`] relaxes the admin policy check to deny-only for exactly
/// this target, so without this guard an AddUser call could rewrite the parent's stored secret key
/// and status, turning a short-lived session into permanent control of the account. The parent is
/// resolved the same way [`should_check_deny_only`] resolves it, since some stores persist the
/// parent only inside the session token.
fn add_user_targets_requester_parent(target_access_key: &str, requester: &Credentials) -> bool {
    if !requester.is_temp() && !requester.is_service_account() {
        return false;
    }

    temp_identity_parent(requester).is_some_and(|parent| parent == target_access_key)
}

fn should_reject_group_import_name(group_name: &str, group_lookup: &rustfs_iam::error::Error) -> bool {
    has_space_be(group_name) || !matches!(group_lookup, rustfs_iam::error::Error::NoSuchGroup(_))
}

fn should_restore_group_as_disabled(status: &str) -> bool {
    status.eq_ignore_ascii_case(rustfs_iam::sys::STATUS_DISABLED)
}

fn imported_service_account_status(status: &str) -> Option<String> {
    if status.eq_ignore_ascii_case(rustfs_policy::auth::ACCOUNT_OFF)
        || status.eq_ignore_ascii_case(rustfs_madmin::AccountStatus::Disabled.as_ref())
    {
        return Some(rustfs_policy::auth::ACCOUNT_OFF.to_string());
    }

    if status.eq_ignore_ascii_case(rustfs_policy::auth::ACCOUNT_ON)
        || status.eq_ignore_ascii_case(rustfs_madmin::AccountStatus::Enabled.as_ref())
    {
        return Some(rustfs_policy::auth::ACCOUNT_ON.to_string());
    }

    None
}

const SERVICE_ACCOUNT_PARENT_SCOPE_ERROR: &str = "service account parent is outside requester scope";
const SERVICE_ACCOUNT_ACCESS_KEY_MISMATCH_ERROR: &str = "service account access key does not match import entry";

fn imported_service_account_parent_allowed(root_access_key: &str, parent: &str, requester: &Credentials, owner: bool) -> bool {
    if parent.is_empty() {
        return false;
    }

    if owner {
        return true;
    }

    if parent == root_access_key {
        return false;
    }

    if requester.is_temp() || requester.is_service_account() {
        return temp_identity_parent(requester).is_some_and(|requester_parent| requester_parent == parent);
    }

    requester.parent_user.is_empty() && requester.access_key == parent
}

fn imported_service_account_parent_scope_failure(
    root_access_key: &str,
    access_key: &str,
    parent: &str,
    requester: &Credentials,
    owner: bool,
) -> Option<IAMErrEntity> {
    (!imported_service_account_parent_allowed(root_access_key, parent, requester, owner)).then(|| IAMErrEntity {
        name: access_key.to_string(),
        error: SERVICE_ACCOUNT_PARENT_SCOPE_ERROR.to_string(),
    })
}

fn retain_exportable_service_accounts(accounts: &mut HashMap<String, rustfs_policy::auth::UserIdentity>) {
    accounts.retain(|key, account| {
        key != SITE_REPLICATOR_SERVICE_ACCOUNT && account.credentials.access_key != SITE_REPLICATOR_SERVICE_ACCOUNT
    });
}

fn imported_service_account_reserved_failure(access_key: &str) -> Option<IAMErrEntity> {
    (access_key == SITE_REPLICATOR_SERVICE_ACCOUNT).then(|| IAMErrEntity {
        name: access_key.to_owned(),
        error: "service account name is reserved for site replication".to_owned(),
    })
}

fn imported_service_account_access_key_failure(entry_access_key: &str, payload_access_key: &str) -> Option<IAMErrEntity> {
    (entry_access_key != payload_access_key).then(|| IAMErrEntity {
        name: entry_access_key.to_string(),
        error: SERVICE_ACCOUNT_ACCESS_KEY_MISMATCH_ERROR.to_string(),
    })
}

pub struct AddUser {}

fn map_add_user_create_error(err: rustfs_iam::error::Error) -> S3Error {
    match err {
        rustfs_iam::error::Error::AccessKeyAlreadyExists => iam_error_to_s3_error(err),
        rustfs_iam::error::Error::IAMActionNotAllowed => S3Error::new(S3ErrorCode::AccessDenied),
        err => S3Error::with_message(S3ErrorCode::InternalError, format!("failed to create user: {err}")),
    }
}

/// The caller's current secret when the request rotates the caller's own key,
/// `None` when it creates or updates another user (which does not read it).
///
/// # Errors
///
/// `AccessDenied` for a self-rotation whose verified credential carries no
/// secret key.
fn self_rotation_secret(check_deny_only: bool, secret: Option<&str>) -> S3Result<Option<&str>> {
    if !check_deny_only {
        return Ok(None);
    }
    secret
        .map(Some)
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::AccessDenied, "the request credential carries no secret key"))
}

#[async_trait::async_trait]
impl Operation for AddUser {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = {
            if let Some(query) = req.uri().query() {
                let input: AddUserQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                AddUserQuery::default()
            }
        };

        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), input_cred.access_key()).await?;
        // The caller's current secret outlives the body read below. Only a
        // self-rotation reads it; creating another user does not.
        let input_secret = input_cred.secret_key().map(str::to_owned);

        let ak = query.access_key.as_deref().unwrap_or_default();

        if ak.is_empty() {
            return Err(s3_error!(InvalidArgument, "access key is empty"));
        }

        let body =
            read_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, req.uri().path(), &cred.secret_key).await?;

        // let body_bytes = decrypt_data(input_cred.secret_key().as_bytes(), &body)
        //     .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidArgument, format!("decrypt_data err {}", e)))?;

        let mut args: AddOrUpdateUserReq = serde_json::from_slice(&body)
            .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid JSON: {e}")))?;

        if args.secret_key.is_empty() {
            return Err(s3_error!(InvalidArgument, "secret key is required"));
        }

        if let Some(sys_cred) = current_action_credentials()
            && constant_time_eq(&sys_cred.access_key, ak)
        {
            return Err(s3_error!(InvalidArgument, "cannot create a user with the system access key"));
        }

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let had_existing_user = if let Some(user) = iam_store.get_user(ak).await {
            if user.credentials.is_temp() || user.credentials.is_service_account() {
                return Err(s3_error!(InvalidArgument, "cannot create a user with a service account access key"));
            }
            true
        } else {
            if has_space_be(ak) {
                return Err(s3_error!(InvalidArgument, "access key contains spaces"));
            }
            false
        };

        if from_utf8(ak.as_bytes()).is_err() {
            return Err(s3_error!(InvalidArgument, "access key is not valid UTF-8"));
        }

        if add_user_targets_requester_parent(ak, &cred) {
            return Err(s3_error!(
                InvalidArgument,
                "cannot change the credentials of the parent user of this session"
            ));
        }

        let check_deny_only = should_check_deny_only(ak, &cred);

        debug!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_USER,
            event = EVENT_ADMIN_USER_STATE,
            action = "add_user",
            query_access_key = %ak,
            signer_access_key = %cred.access_key,
            is_temp = cred.is_temp(),
            is_service_account = cred.is_service_account(),
            parent_user = %cred.parent_user,
            parent_identity_source = %parent_identity_source(&cred),
            jwt_parent_claim_present = cred.claims.as_ref().and_then(|c| c.get("parent")).is_some(),
            check_deny_only,
            is_owner = owner,
            state = "authorization_context",
            "admin user state"
        );

        if check_deny_only {
            SelfServiceMutation::Password.check(&req, &cred, owner).await?;
        } else {
            validate_admin_request(
                req.headers(),
                &cred,
                owner,
                false,
                vec![Action::AdminAction(AdminAction::CreateUserAdminAction)],
                req.envelope(),
            )
            .await?;
        }

        // `/admin/v3/add-user` manages user credentials and status only (matching
        // MinIO semantics); policy attachment requires `admin:AttachUserOrGroupPolicy`
        // via the dedicated policy-attachment endpoints. Fail closed rather than
        // silently ignoring a caller-supplied policy (rustfs/backlog#1246).
        if args.policy.as_deref().is_some_and(|policy| !policy.is_empty()) {
            return Err(s3_error!(
                InvalidArgument,
                "policy attachment is not supported by add-user; use policy attachment endpoints"
            ));
        }
        args.policy = None;

        let rotation_secret = self_rotation_secret(check_deny_only, input_secret.as_deref())?;
        let updated_at = if let Some(current_secret) = rotation_secret {
            let (updated_at, status, _) = iam_store
                .change_own_secret_key(ak, current_secret, &args.secret_key)
                .await
                .map_err(map_add_user_create_error)?;
            args.status = status;
            updated_at
        } else {
            crate::site_replication::recall_iam_deletions().await;
            if validate_admin_request(
                req.headers(),
                &cred,
                owner,
                false,
                vec![Action::AdminAction(AdminAction::EnableUserAdminAction)],
                req.envelope(),
            )
            .await
            .is_ok()
            {
                iam_store.create_user(ak, &args).await
            } else {
                iam_store.create_user_preserving_status(ak, &args).await
            }
            .map_err(map_add_user_create_error)?
        };
        let express_revocation = if had_existing_user {
            let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
            Some(crate::app::express_usecase::revoke_express_principal_cluster_wide(revocation_context.as_deref(), [ak]).await)
        } else {
            None
        };

        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "iam-user".to_string(),
            iam_user: Some(SRIAMUser {
                access_key: ak.to_string(),
                is_delete_req: false,
                user_req: Some(args.clone()),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            updated_at: Some(updated_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
        {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_USER,
                event = EVENT_ADMIN_USER_STATE,
                access_key = %ak,
                action = "create_user",
                result = "site_replication_hook_failed",
                error = ?err,
                "admin user state"
            );
        }
        if let Some(revocation) = express_revocation {
            revocation?;
        }

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

pub struct SetUserStatus {}
#[async_trait::async_trait]
impl Operation for SetUserStatus {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = {
            if let Some(query) = req.uri().query() {
                let input: AddUserQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                AddUserQuery::default()
            }
        };

        let ak = query.access_key.as_deref().unwrap_or_default();

        if ak.is_empty() {
            return Err(s3_error!(InvalidArgument, "access key is empty"));
        }

        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        if constant_time_eq(input_cred.access_key(), ak) {
            return Err(s3_error!(InvalidArgument, "cannot change the status of the current user"));
        }

        let status = AccountStatus::try_from(query.status.as_deref().unwrap_or_default())
            .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidArgument, e))?;

        let action = match status {
            AccountStatus::Enabled => Action::AdminAction(AdminAction::EnableUserAdminAction),
            AccountStatus::Disabled => Action::AdminAction(AdminAction::DisableUserAdminAction),
        };
        let cred = authorize_admin_envelope(req.envelope(), vec![action]).await?;

        if constant_time_eq(&cred.access_key, ak)
            || crate::admin::service::caller_identity::session_parent_identity(&cred)
                .is_some_and(|parent| constant_time_eq(parent, ak))
        {
            return Err(s3_error!(InvalidArgument, "cannot change the status of the current user"));
        }

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let updated_at = iam_store
            .set_user_status(ak, status.clone())
            .await
            .map_err(iam_error_to_s3_error)?;
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let revocation =
            crate::app::express_usecase::revoke_express_principal_cluster_wide(revocation_context.as_deref(), [ak]).await;

        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "iam-user".to_string(),
            iam_user: Some(SRIAMUser {
                access_key: ak.to_string(),
                is_delete_req: false,
                user_req: Some(AddOrUpdateUserReq {
                    secret_key: String::new(),
                    policy: None,
                    status: status.clone(),
                }),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            updated_at: Some(updated_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
        {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_USER,
                event = EVENT_ADMIN_USER_STATE,
                access_key = %ak,
                action = "set_user_status",
                result = "site_replication_hook_failed",
                error = ?err,
                "admin user state"
            );
        }
        revocation?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct BucketQuery {
    #[serde(rename = "bucket")]
    pub bucket: String,
}
pub struct ListUsers {}
#[async_trait::async_trait]
impl Operation for ListUsers {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        let cred = authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ListUsersAdminAction)]).await?;

        let query = {
            if let Some(query) = req.uri().query() {
                let input: BucketQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                BucketQuery::default()
            }
        };

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let users = {
            if !query.bucket.is_empty() {
                iam_store
                    .list_bucket_users(query.bucket.as_str())
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?
            } else {
                iam_store
                    .list_users()
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?
            }
        };

        let data = serde_json::to_vec(&users)
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to serialize response: {e}")))?;
        let (data, content_type) = encode_compatible_admin_payload(req.uri().path(), &cred.secret_key, data)?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, content_type.parse().expect("valid header value"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

pub struct RemoveUser {}
#[async_trait::async_trait]
impl Operation for RemoveUser {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        let actions = vec![Action::AdminAction(AdminAction::DeleteUserAdminAction)];
        let cred = authorize_admin_envelope(req.envelope(), actions).await?;

        let query = {
            if let Some(query) = req.uri().query() {
                let input: AddUserQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                AddUserQuery::default()
            }
        };

        let ak = query.access_key.as_deref().unwrap_or_default();

        if ak.is_empty() {
            return Err(s3_error!(InvalidArgument, "access key is empty"));
        }

        let sys_cred = current_action_credentials()
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "failed to load global credentials"))?;

        if ak == sys_cred.access_key || ak == cred.access_key || cred.parent_user == ak {
            return Err(s3_error!(InvalidArgument, "cannot remove the current user"));
        }

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let (is_temp, _) = iam_store.is_temp_user(ak).await.map_err(iam_error_to_s3_error)?;

        if is_temp {
            return Err(s3_error!(InvalidArgument, "cannot remove a temporary user"));
        }

        let (is_service_account, _) = iam_store.is_service_account(ak).await.map_err(iam_error_to_s3_error)?;
        if is_service_account {
            return Err(s3_error!(InvalidArgument, "cannot remove a service account"));
        }

        let deleted_at = iam_store.delete_user(ak, true).await.map_err(iam_error_to_s3_error)?;
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let revocation =
            crate::app::express_usecase::revoke_express_principal_cluster_wide(revocation_context.as_deref(), [ak]).await;

        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "iam-user".to_string(),
            iam_user: Some(SRIAMUser {
                access_key: ak.to_string(),
                is_delete_req: true,
                user_req: None,
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            updated_at: Some(deleted_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
        {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_USER,
                event = EVENT_ADMIN_USER_STATE,
                access_key = %ak,
                action = "delete_user",
                result = "site_replication_hook_failed",
                error = ?err,
                "admin user state"
            );
        }
        revocation?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

pub struct GetUserInfo {}
#[async_trait::async_trait]
impl Operation for GetUserInfo {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = {
            if let Some(query) = req.uri().query() {
                let input: AddUserQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                AddUserQuery::default()
            }
        };

        let ak = query.access_key.as_deref().unwrap_or_default();

        if ak.is_empty() {
            return Err(s3_error!(InvalidArgument, "access key is empty"));
        }

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), input_cred.access_key()).await?;

        let check_deny_only = should_check_deny_only(ak, &cred);

        debug!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_USER,
            event = EVENT_ADMIN_USER_STATE,
            action = "get_user_info",
            query_access_key = %ak,
            signer_access_key = %cred.access_key,
            is_temp = cred.is_temp(),
            is_service_account = cred.is_service_account(),
            parent_user = %cred.parent_user,
            parent_identity_source = %parent_identity_source(&cred),
            jwt_parent_claim_present = cred.claims.as_ref().and_then(|c| c.get("parent")).is_some(),
            check_deny_only,
            is_owner = owner,
            state = "authorization_context",
            "admin user state"
        );

        // For eligible self operations, only explicit Deny should block the request.
        validate_admin_request(
            req.headers(),
            &cred,
            owner,
            check_deny_only,
            vec![Action::AdminAction(AdminAction::GetUserAdminAction)],
            req.envelope(),
        )
        .await?;

        let info = iam_store.get_user_info(ak).await.map_err(iam_error_to_s3_error)?;

        let data = serde_json::to_vec(&info)
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to serialize response: {e}")))?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

const ALL_POLICIES_FILE: &str = "policies.json";
const ALL_USERS_FILE: &str = "users.json";
const ALL_GROUPS_FILE: &str = "groups.json";
const ALL_SVC_ACCTS_FILE: &str = "svcaccts.json";
const USER_POLICY_MAPPINGS_FILE: &str = "user_mappings.json";
const GROUP_POLICY_MAPPINGS_FILE: &str = "group_mappings.json";
const STS_USER_POLICY_MAPPINGS_FILE: &str = "stsuser_mappings.json";
const GROUP_POLICY_MAPPING_USER_TYPE: UserType = UserType::Reg;

const IAM_ASSETS_DIR: &str = "iam-assets";

pub(super) const IAM_EXPORT_FILES: &[&str] = &[
    ALL_POLICIES_FILE,
    ALL_USERS_FILE,
    ALL_GROUPS_FILE,
    ALL_SVC_ACCTS_FILE,
    USER_POLICY_MAPPINGS_FILE,
    GROUP_POLICY_MAPPINGS_FILE,
    STS_USER_POLICY_MAPPINGS_FILE,
];

pub struct ExportIam {}
#[async_trait::async_trait]
impl Operation for ExportIam {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ExportIAMAction)]).await?;

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InvalidRequest, "iam not init"));
        };

        let zip_bytes = build_iam_export_archive(&iam_store, IAM_EXPORT_FILES).await?;
        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/zip".parse().expect("valid header value"));
        header.insert(
            CONTENT_DISPOSITION,
            "attachment; filename=iam-assets.zip".parse().expect("valid header value"),
        );
        header.insert(CONTENT_LENGTH, zip_bytes.len().to_string().parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(zip_bytes), header))
    }
}

pub(super) async fn build_iam_export_archive(iam_store: &IamSys<ObjectStore>, files: &[&str]) -> S3Result<Vec<u8>> {
    let epoch = iam_store.activation_epoch();
    let mut zip_writer = ZipWriter::new(Cursor::new(Vec::new()));
    let options = SimpleFileOptions::default();

    for &file in files {
        let file_path = path_join_buf(&[IAM_ASSETS_DIR, file]);
        match file {
            ALL_POLICIES_FILE => {
                let policies: HashMap<String, rustfs_policy::policy::Policy> = iam_store
                    .list_policies("")
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                let policies = policies
                    .into_iter()
                    .map(|(name, policy)| policy.to_export_value().map(|document| (name, document)))
                    .collect::<Result<HashMap<_, _>, _>>()
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                let json_str = serde_json::to_vec(&policies)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .start_file(file_path, options)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .write_all(&json_str)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
            }
            ALL_USERS_FILE => {
                let mut users = HashMap::new();
                iam_store
                    .load_users(UserType::Reg, &mut users)
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

                #[cfg(test)]
                if let Ok(barrier) = tests::EXPORT_USERS_BARRIER.try_with(std::sync::Arc::clone) {
                    barrier.0.notify_one();
                    barrier.1.notified().await;
                }

                let users: HashMap<String, AddOrUpdateUserReq> = users
                    .into_iter()
                    .map(|(k, v)| {
                        (
                            k,
                            AddOrUpdateUserReq {
                                secret_key: v.credentials.secret_key,
                                status: {
                                    if v.credentials.status == "off" {
                                        AccountStatus::Disabled
                                    } else {
                                        AccountStatus::Enabled
                                    }
                                },
                                policy: None,
                            },
                        )
                    })
                    .collect::<HashMap<String, AddOrUpdateUserReq>>();

                let json_str =
                    serde_json::to_vec(&users).map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .start_file(file_path, options)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .write_all(&json_str)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
            }
            ALL_GROUPS_FILE => {
                let mut groups: HashMap<String, GroupInfo> = HashMap::new();
                iam_store
                    .load_groups(&mut groups)
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

                let json_str =
                    serde_json::to_vec(&groups).map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .start_file(file_path, options)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .write_all(&json_str)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
            }
            ALL_SVC_ACCTS_FILE => {
                let mut service_accounts = HashMap::new();
                iam_store
                    .load_users(UserType::Svc, &mut service_accounts)
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

                retain_exportable_service_accounts(&mut service_accounts);
                let mut svc_accts: HashMap<String, SRSvcAccCreate> = HashMap::new();
                for (k, acc) in service_accounts {
                    let claims = iam_store
                        .get_claims_for_svc_acc(&acc.credentials.access_key)
                        .await
                        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

                    let (sa, police) = iam_store
                        .get_service_account(&acc.credentials.access_key)
                        .await
                        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

                    let police_json = if let Some(police) = police {
                        police
                            .to_export_value()
                            .and_then(|document| serde_json::to_string(&document))
                            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?
                    } else {
                        "null".to_string()
                    };

                    let svc_acc_create_req = SRSvcAccCreate {
                        parent: acc.credentials.parent_user,
                        access_key: k.clone(),
                        secret_key: acc.credentials.secret_key,
                        groups: acc.credentials.groups.unwrap_or_default(),
                        claims,
                        session_policy: SRSessionPolicy::from_json(&police_json).unwrap_or_default(),
                        status: acc.credentials.status,
                        name: sa.name.unwrap_or_default(),
                        description: sa.description.unwrap_or_default(),
                        expiration: sa.expiration,
                        api_version: None,
                    };
                    svc_accts.insert(k.clone(), svc_acc_create_req);
                }

                let json_str = serde_json::to_vec(&svc_accts)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .start_file(file_path, options)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .write_all(&json_str)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
            }
            USER_POLICY_MAPPINGS_FILE => {
                let mut user_policy_mappings: HashMap<String, MappedPolicy> = HashMap::new();
                iam_store
                    .load_mapped_policies(UserType::Reg, false, &mut user_policy_mappings)
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

                let json_str = serde_json::to_vec(&user_policy_mappings)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .start_file(file_path, options)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .write_all(&json_str)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
            }
            GROUP_POLICY_MAPPINGS_FILE => {
                let mut group_policy_mappings = HashMap::new();
                iam_store
                    .load_mapped_policies(GROUP_POLICY_MAPPING_USER_TYPE, true, &mut group_policy_mappings)
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

                let json_str = serde_json::to_vec(&group_policy_mappings)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .start_file(file_path, options)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .write_all(&json_str)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
            }
            STS_USER_POLICY_MAPPINGS_FILE => {
                let mut sts_user_policy_mappings: HashMap<String, MappedPolicy> = HashMap::new();
                iam_store
                    .load_mapped_policies(UserType::Sts, false, &mut sts_user_policy_mappings)
                    .await
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                let json_str = serde_json::to_vec(&sts_user_policy_mappings)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .start_file(file_path, options)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                zip_writer
                    .write_all(&json_str)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
            }
            _ => continue,
        }
    }

    // An activation between the user and assignment scans would export
    // grants for an account missing from the same archive.
    if iam_store.activation_epoch() != epoch {
        return Err(s3_error!(ServiceUnavailable));
    }
    zip_writer
        .finish()
        .map(Cursor::into_inner)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))
}

/// Read one member of an IAM import archive, drawing from a shared expansion budget.
///
/// `MAX_IAM_IMPORT_SIZE` bounds the compressed upload only. Deflate ratios well above
/// 100:1 are easy to construct, so reading members with `read_to_end` lets a small
/// archive expand without bound. The budget is shared across every member so the
/// archive as a whole is capped, not each member independently.
fn read_import_member(file: &mut impl std::io::Read, budget: &mut u64) -> S3Result<Vec<u8>> {
    let mut file_content = Vec::new();
    // Read one byte past the budget: if it arrives, the member exceeded what is left.
    let read = file
        .take(budget.saturating_add(1))
        .read_to_end(&mut file_content)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("failed to read IAM import member: {e}")))?
        as u64;

    if read > *budget {
        return Err(s3_error!(
            EntityTooLarge,
            "IAM import archive expands beyond the {MAX_IAM_IMPORT_EXPANDED_SIZE} byte limit"
        ));
    }

    *budget -= read;
    Ok(file_content)
}

fn decode_iam_import_json<T>(file_content: &[u8], file_path: &str) -> S3Result<T>
where
    T: serde::de::DeserializeOwned,
{
    serde_json::from_slice(file_content)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid JSON in {file_path}: {e}")))
}

fn open_iam_import_archive(body: impl AsRef<[u8]>) -> S3Result<ZipArchive<Cursor<Vec<u8>>>> {
    ZipArchive::new(Cursor::new(body.as_ref().to_vec()))
        .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid IAM import archive: {e}")))
}

pub(super) mod iam_import_v5;

pub struct ImportIam {}
#[async_trait::async_trait]
impl Operation for ImportIam {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), input_cred.access_key()).await?;

        validate_admin_request(
            req.headers(),
            &cred,
            owner,
            false,
            vec![Action::AdminAction(AdminAction::ImportIAMAction)],
            req.envelope(),
        )
        .await?;

        let mut input = req.take_body();
        let body = match input.store_all_limited(MAX_IAM_IMPORT_SIZE).await {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_USER,
                    event = EVENT_ADMIN_USER_STATE,
                    action = "import_iam",
                    result = "body_read_failed",
                    error = ?e,
                    "admin user state"
                );
                return Err(s3_error!(InvalidRequest, "get body failed"));
            }
        };

        let mut zip_reader = open_iam_import_archive(body)?;

        // Shared across every member below, so the archive as a whole is bounded rather
        // than each member being allowed the full limit.
        let mut expansion_budget = MAX_IAM_IMPORT_EXPANDED_SIZE;

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InvalidRequest, "iam not init"));
        };

        crate::site_replication::recall_iam_deletions().await;

        let skipped = IAMEntities::default();
        let mut removed = IAMEntities::default();
        let mut added = IAMEntities::default();
        let mut failed = IAMErrEntities::default();

        {
            let file_path = path_join_buf(&[IAM_ASSETS_DIR, ALL_POLICIES_FILE]);
            let file_content = match zip_reader.by_name(file_path.as_str()) {
                Err(ZipError::FileNotFound) => None,
                Err(_) => return Err(s3_error!(InvalidRequest, "get file failed")),
                Ok(file) => {
                    let mut file = file;
                    Some(read_import_member(&mut file, &mut expansion_budget)?)
                }
            };

            if let Some(file_content) = file_content {
                let policies: HashMap<String, rustfs_policy::policy::Policy> = decode_iam_import_json(&file_content, &file_path)?;
                for name in policies.keys() {
                    crate::admin::handlers::policies::validate_policy_name(name)?;
                }
                for (name, policy) in policies {
                    if policy.is_empty() {
                        let res = iam_store.delete_policy(&name, true).await;
                        removed.policies.push(name.clone());
                        if let Err(e) = res {
                            return Err(s3_error!(InternalError, "delete policy failed, name: {name}, err: {e}"));
                        }
                        continue;
                    }

                    let res = iam_store.set_policy(&name, policy).await;
                    added.policies.push(name.clone());
                    if let Err(e) = res {
                        return Err(s3_error!(InternalError, "set policy failed, name: {name}, err: {e}"));
                    }
                }
            }
        }

        let Some(sys_cred) = current_action_credentials() else {
            return Err(s3_error!(InvalidRequest, "get sys cred failed"));
        };

        {
            let file_path = path_join_buf(&[IAM_ASSETS_DIR, ALL_USERS_FILE]);
            let file_content = match zip_reader.by_name(file_path.as_str()) {
                Err(ZipError::FileNotFound) => None,
                Err(_) => return Err(s3_error!(InvalidRequest, "get file failed")),
                Ok(file) => {
                    let mut file = file;
                    Some(read_import_member(&mut file, &mut expansion_budget)?)
                }
            };

            if let Some(file_content) = file_content {
                let users: HashMap<String, AddOrUpdateUserReq> = decode_iam_import_json(&file_content, &file_path)?;
                for (ak, req) in users {
                    if ak == sys_cred.access_key {
                        return Err(s3_error!(InvalidArgument, "can't create user with system access key"));
                    }

                    if let Some(u) = iam_store.get_user(&ak).await {
                        if u.credentials.is_temp() || u.credentials.is_service_account() {
                            return Err(s3_error!(InvalidArgument, "can't create user with system access key"));
                        }
                    } else if has_space_be(&ak) {
                        return Err(s3_error!(InvalidArgument, "has space be"));
                    }

                    if let Err(e) = iam_store.create_user(&ak, &req).await {
                        failed.users.push(IAMErrEntity {
                            name: ak.clone(),
                            error: e.to_string(),
                        });
                    } else {
                        added.users.push(ak.clone());
                    }
                }
                crate::admin::handlers::site_replication::attach_waiting_user_policies().await;
            }
        }

        {
            let file_path = path_join_buf(&[IAM_ASSETS_DIR, ALL_GROUPS_FILE]);
            let file_content = match zip_reader.by_name(file_path.as_str()) {
                Err(ZipError::FileNotFound) => None,
                Err(_) => return Err(s3_error!(InvalidRequest, "get file failed")),
                Ok(file) => {
                    let mut file = file;
                    Some(read_import_member(&mut file, &mut expansion_budget)?)
                }
            };

            if let Some(file_content) = file_content {
                let groups: HashMap<String, GroupInfo> = decode_iam_import_json(&file_content, &file_path)?;
                for (group_name, group_info) in groups {
                    if let Err(e) = iam_store.get_group_description(&group_name).await
                        && should_reject_group_import_name(&group_name, &e)
                    {
                        return Err(s3_error!(InvalidArgument, "group not found or has space be"));
                    }

                    let mut imported_at = match iam_store.add_users_to_group(&group_name, group_info.members.clone()).await {
                        Ok(imported_at) => imported_at,
                        Err(e) => {
                            failed.groups.push(IAMErrEntity {
                                name: group_name.clone(),
                                error: e.to_string(),
                            });
                            continue;
                        }
                    };
                    let disabled = should_restore_group_as_disabled(&group_info.status);
                    if disabled {
                        imported_at = iam_store.set_group_status(&group_name, false).await.map_err(|e| {
                            S3Error::with_message(
                                S3ErrorCode::InternalError,
                                format!("set group status failed, name: {group_name}, err: {e}"),
                            )
                        })?;
                    }
                    added.groups.push(group_name.clone());
                    // Now, and not at the end: a peer may delete the group while the import goes on.
                    let group = rustfs_madmin::GroupAddRemove {
                        status: if disabled {
                            rustfs_madmin::GroupStatus::Disabled
                        } else {
                            rustfs_madmin::GroupStatus::Enabled
                        },
                        group: group_name,
                        members: group_info.members,
                        is_remove: false,
                    };
                    if let Err(err) = crate::site_replication::record_imported_group(group, imported_at).await {
                        warn!(
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_USER,
                            event = EVENT_ADMIN_USER_STATE,
                            action = "import_iam",
                            result = "group_marks_not_recorded",
                            error = ?err,
                            "admin user state"
                        );
                    }
                }
            }
        }

        {
            let file_path = path_join_buf(&[IAM_ASSETS_DIR, ALL_SVC_ACCTS_FILE]);
            let file_content = match zip_reader.by_name(file_path.as_str()) {
                Err(ZipError::FileNotFound) => None,
                Err(_) => return Err(s3_error!(InvalidRequest, "get file failed")),
                Ok(file) => {
                    let mut file = file;
                    Some(read_import_member(&mut file, &mut expansion_budget)?)
                }
            };

            if let Some(file_content) = file_content {
                let svc_accts: HashMap<String, SRSvcAccCreate> = decode_iam_import_json(&file_content, &file_path)?;
                for (ak, req) in &svc_accts {
                    if skipped.service_accounts.contains(ak) {
                        continue;
                    }
                    if let Err(e) = rustfs_iam::sys::validate_strict_policy_claims(&req.claims) {
                        return Err(s3_error!(InvalidArgument, "invalid service account policy claim for {ak}: {e}"));
                    }
                }
                for (ak, mut req) in svc_accts {
                    if skipped.service_accounts.contains(&ak) {
                        continue;
                    }

                    let sp = if let Some(ps) = req.session_policy.as_str() {
                        let sp = rustfs_policy::policy::Policy::parse_config(ps.as_bytes())
                            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;
                        Some(sp)
                    } else {
                        None
                    };

                    if has_space_be(&ak) {
                        return Err(s3_error!(InvalidArgument, "has space be {ak}"));
                    }

                    if let Some(err) = imported_service_account_reserved_failure(&ak) {
                        failed.service_accounts.push(err);
                        continue;
                    }

                    if let Some(err) = imported_service_account_access_key_failure(&ak, &req.access_key) {
                        failed.service_accounts.push(err);
                        continue;
                    }

                    if let Some(err) =
                        imported_service_account_parent_scope_failure(&sys_cred.access_key, &ak, &req.parent, &cred, owner)
                    {
                        failed.service_accounts.push(err);
                        continue;
                    }

                    let mut update = true;

                    if let Err(e) = iam_store.get_service_account(&ak).await {
                        if !matches!(e, rustfs_iam::error::Error::NoSuchServiceAccount(_)) {
                            return Err(s3_error!(InvalidArgument, "failed to get service account {ak} {e}"));
                        }
                        update = false;
                    }

                    if update {
                        iam_store.delete_service_account(&ak, true).await.map_err(|e| {
                            S3Error::with_message(
                                S3ErrorCode::InternalError,
                                format!("failed to delete service account {ak} {e}"),
                            )
                        })?;
                    }

                    if !owner {
                        let _ = rustfs_iam::sys::remove_verified_federated_policy(&mut req.claims);
                    }
                    req.claims.remove(rustfs_policy::policy::variables::MFA_VERIFIED_CLAIM);
                    let opts = NewServiceAccountOpts {
                        session_policy: sp,
                        access_key: ak.clone(),
                        secret_key: req.secret_key,
                        name: Some(req.name),
                        description: Some(req.description),
                        expiration: req.expiration,
                        allow_site_replicator_account: false,
                        claims: Some(req.claims),
                        status: None,
                    };

                    let groups = if req.groups.is_empty() { None } else { Some(req.groups) };

                    if let Err(e) = iam_store.new_service_account(&req.parent, groups, opts).await {
                        failed.service_accounts.push(IAMErrEntity {
                            name: ak.clone(),
                            error: e.to_string(),
                        });
                    } else {
                        if let Some(status) = imported_service_account_status(&req.status)
                            && status == rustfs_policy::auth::ACCOUNT_OFF
                        {
                            iam_store
                                .update_service_account(
                                    &ak,
                                    UpdateServiceAccountOpts {
                                        session_policy: None,
                                        secret_key: None,
                                        name: None,
                                        description: None,
                                        expiration: None,
                                        status: Some(status),
                                        parent_user: None,
                                        allow_site_replicator_account: false,
                                    },
                                )
                                .await
                                .map_err(|e| {
                                    S3Error::with_message(
                                        S3ErrorCode::InternalError,
                                        format!("update service account status failed, name: {ak}, err: {e}"),
                                    )
                                })?;
                        }
                        added.service_accounts.push(ak.clone());
                    }
                }
            }
        }

        {
            let file_path = path_join_buf(&[IAM_ASSETS_DIR, USER_POLICY_MAPPINGS_FILE]);
            let file_content = match zip_reader.by_name(file_path.as_str()) {
                Err(ZipError::FileNotFound) => None,
                Err(_) => return Err(s3_error!(InvalidRequest, "get file failed")),
                Ok(file) => {
                    let mut file = file;
                    Some(read_import_member(&mut file, &mut expansion_budget)?)
                }
            };

            if let Some(file_content) = file_content {
                let user_policy_mappings: HashMap<String, MappedPolicy> = decode_iam_import_json(&file_content, &file_path)?;
                for (user_name, policies) in user_policy_mappings {
                    let has_temp = match iam_store.is_temp_user(&user_name).await {
                        Ok((has_temp, _)) => has_temp,
                        Err(e) => {
                            if !matches!(e, rustfs_iam::error::Error::NoSuchUser(_)) {
                                return Err(s3_error!(InternalError, "is temp user failed, name: {user_name}, err: {e}"));
                            }
                            false
                        }
                    };

                    if has_temp {
                        return Err(s3_error!(InvalidArgument, "can't set policy for temp user {user_name}"));
                    }

                    match iam_store.is_service_account(&user_name).await {
                        Ok((true, _)) => {
                            return Err(s3_error!(InvalidArgument, "can't set policy for service account {user_name}"));
                        }
                        Ok((false, _)) => {}
                        Err(e) => {
                            if !matches!(e, rustfs_iam::error::Error::NoSuchUser(_)) {
                                return Err(s3_error!(InternalError, "is service account failed, name: {user_name}, err: {e}"));
                            }
                        }
                    }

                    if let Err(e) = iam_store
                        .policy_db_set(&user_name, UserType::Reg, false, &policies.policies)
                        .await
                    {
                        failed.user_policies.push(IAMErrPolicyEntity {
                            name: user_name.clone(),
                            error: e.to_string(),
                            policies: policies.policies.split(',').map(|s| s.to_string()).collect(),
                        });
                    } else {
                        added.user_policies.push(HashMap::from([(
                            user_name.clone(),
                            policies.policies.split(',').map(|s| s.to_string()).collect(),
                        )]));
                    }
                }
            }
        }

        {
            let file_path = path_join_buf(&[IAM_ASSETS_DIR, GROUP_POLICY_MAPPINGS_FILE]);
            let file_content = match zip_reader.by_name(file_path.as_str()) {
                Err(ZipError::FileNotFound) => None,
                Err(_) => return Err(s3_error!(InvalidRequest, "get file failed")),
                Ok(file) => {
                    let mut file = file;
                    Some(read_import_member(&mut file, &mut expansion_budget)?)
                }
            };

            if let Some(file_content) = file_content {
                let group_policy_mappings: HashMap<String, MappedPolicy> = decode_iam_import_json(&file_content, &file_path)?;
                for (group_name, policies) in group_policy_mappings {
                    if skipped.groups.contains(&group_name) {
                        continue;
                    }

                    if let Err(e) = iam_store
                        .policy_db_set(&group_name, GROUP_POLICY_MAPPING_USER_TYPE, true, &policies.policies)
                        .await
                    {
                        failed.group_policies.push(IAMErrPolicyEntity {
                            name: group_name.clone(),
                            error: e.to_string(),
                            policies: policies.policies.split(',').map(|s| s.to_string()).collect(),
                        });
                    } else {
                        added.group_policies.push(HashMap::from([(
                            group_name.clone(),
                            policies.policies.split(',').map(|s| s.to_string()).collect(),
                        )]));
                    }
                }
            }
        }

        {
            let file_path = path_join_buf(&[IAM_ASSETS_DIR, STS_USER_POLICY_MAPPINGS_FILE]);
            let file_content = match zip_reader.by_name(file_path.as_str()) {
                Err(ZipError::FileNotFound) => None,
                Err(_) => return Err(s3_error!(InvalidRequest, "get file failed")),
                Ok(file) => {
                    let mut file = file;
                    Some(read_import_member(&mut file, &mut expansion_budget)?)
                }
            };

            if let Some(file_content) = file_content {
                let sts_user_policy_mappings: HashMap<String, MappedPolicy> = decode_iam_import_json(&file_content, &file_path)?;
                for (user_name, policies) in sts_user_policy_mappings {
                    if skipped.users.contains(&user_name) {
                        continue;
                    }

                    let has_temp = match iam_store.is_temp_user(&user_name).await {
                        Ok((has_temp, _)) => has_temp,
                        Err(e) => {
                            if !matches!(e, rustfs_iam::error::Error::NoSuchUser(_)) {
                                return Err(s3_error!(InternalError, "is temp user failed, name: {user_name}, err: {e}"));
                            }
                            false
                        }
                    };

                    if has_temp {
                        return Err(s3_error!(InvalidArgument, "can't set policy for temp user {user_name}"));
                    }

                    match iam_store.is_service_account(&user_name).await {
                        Ok((true, _)) => {
                            return Err(s3_error!(InvalidArgument, "can't set policy for service account {user_name}"));
                        }
                        Ok((false, _)) => {}
                        Err(e) => {
                            if !matches!(e, rustfs_iam::error::Error::NoSuchUser(_)) {
                                return Err(s3_error!(InternalError, "is service account failed, name: {user_name}, err: {e}"));
                            }
                        }
                    }

                    if let Err(e) = iam_store
                        .policy_db_set(&user_name, UserType::Sts, false, &policies.policies)
                        .await
                    {
                        failed.sts_policies.push(IAMErrPolicyEntity {
                            name: user_name.clone(),
                            error: e.to_string(),
                            policies: policies.policies.split(',').map(|s| s.to_string()).collect(),
                        });
                    } else {
                        added.sts_policies.push(HashMap::from([(
                            user_name.clone(),
                            policies.policies.split(',').map(|s| s.to_string()).collect(),
                        )]));
                    }
                }
            }
        }

        let ret = ImportIAMResult {
            skipped,
            removed,
            added,
            failed,
        };

        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let express_revocation =
            crate::app::express_usecase::revoke_express_iam_policy_cluster_wide(revocation_context.as_deref()).await;

        // The entities are already imported locally. A snapshot that cannot be
        // scheduled is a convergence delay the reconcile pass still closes, so
        // it must not turn a completed import into a failed request - the same
        // best-effort contract every other site-replication hook here follows.
        if let Err(err) =
            crate::site_replication::enqueue_site_replication_iam_snapshot("iam import scheduled a full snapshot").await
        {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_USER,
                event = EVENT_ADMIN_USER_STATE,
                action = "import_iam",
                result = "site_replication_snapshot_not_scheduled",
                error = ?err,
                "admin user state"
            );
        }
        express_revocation?;

        let body = serde_json::to_vec(&ret).map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), header))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ExportIam, GROUP_POLICY_MAPPING_USER_TYPE, HeaderMap, ImportIam, ListUsers, MAX_IAM_IMPORT_EXPANDED_SIZE,
        MAX_IAM_IMPORT_SIZE, MappedPolicy, Operation, Params, RemoveUser, SERVICE_ACCOUNT_ACCESS_KEY_MISMATCH_ERROR,
        SERVICE_ACCOUNT_PARENT_SCOPE_ERROR, SetUserStatus, add_user_targets_requester_parent,
        imported_service_account_access_key_failure, imported_service_account_parent_allowed,
        imported_service_account_parent_scope_failure, imported_service_account_status, map_add_user_create_error,
        read_import_member, should_check_deny_only, should_reject_group_import_name, should_restore_group_as_disabled,
    };
    use crate::admin::operation::AdminRequest;
    use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface};
    use http::{Extensions, Method, Uri};
    use rustfs_credentials::{Credentials, IAM_POLICY_CLAIM_NAME_SA};
    use rustfs_iam::error::Error as IamError;
    use rustfs_iam::store::UserType;
    use rustfs_iam::store::object::ObjectStore;
    use rustfs_iam::sys::{IamSys, NewServiceAccountOpts};
    use rustfs_madmin::user::SRSvcAccCreate;
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_s3_types::Body;
    use rustfs_s3_types::S3ErrorCode;
    use serde_json::Value;
    use std::collections::HashMap;
    use std::sync::Arc;

    tokio::task_local! {
        pub(super) static EXPORT_USERS_BARRIER: Arc<(tokio::sync::Notify, tokio::sync::Notify)>;
    }

    #[test]
    #[serial_test::serial]
    fn iam_export_rejects_an_initial_access_commit_between_user_and_group_scans() {
        use super::{ALL_GROUPS_FILE, ALL_USERS_FILE, USER_POLICY_MAPPINGS_FILE, build_iam_export_archive};
        use rustfs_iam::store::Store as _;
        crate::app::gating_test_env::run_large_stack_test("initial-access-export", || async {
            let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            ObjectStore::new(store.clone())
                .save_iam_config(
                    serde_json::json!({"version":1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(store).await.unwrap();
            iam.create_group("team", vec![]).await.unwrap();
            let files = [ALL_USERS_FILE, ALL_GROUPS_FILE, USER_POLICY_MAPPINGS_FILE];
            let barrier = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
            let export = EXPORT_USERS_BARRIER.scope(barrier.clone(), build_iam_export_archive(&iam, &files));
            tokio::pin!(export);
            tokio::select! {
                () = barrier.0.notified() => {},
                _ = &mut export => panic!("export finished before reading users"),
            }
            iam.prepare_user_with_access("exported-user", "fixture-secret".into(), &["team".into()], &["readonly".into()])
                .await
                .unwrap()
                .commit()
                .await
                .unwrap();
            barrier.1.notify_one();
            assert_eq!(export.await.unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
            assert!(build_iam_export_archive(&iam, &files).await.is_ok());
        });
    }

    #[test]
    fn self_rotation_without_a_secret_key_is_refused() {
        let err = super::self_rotation_secret(true, None).expect_err("self-rotation needs the current secret");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn creating_another_user_does_not_read_the_secret_key() {
        assert_eq!(super::self_rotation_secret(false, None).expect("create path proceeds"), None);
        assert_eq!(super::self_rotation_secret(false, Some("current")).expect("create path"), None);
    }

    #[test]
    fn self_rotation_uses_the_presented_secret_key() {
        assert_eq!(super::self_rotation_secret(true, Some("current")).expect("rotation"), Some("current"));
    }

    fn credential_less_request(method: Method, uri: &'static str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(method, Uri::from_static(uri))
            .headers(HeaderMap::new())
            .extensions(Extensions::new())
            .body(Body::empty())
            .build()
    }

    async fn assert_missing_credentials(operation: &dyn Operation, method: Method, uri: &'static str, message: &str) {
        let err = operation
            .call(credential_less_request(method, uri), Params::new())
            .await
            .expect_err("a user admin request without credentials must fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some(message));
    }

    fn source_block<'a>(production: &'a str, marker: &str) -> &'a str {
        let block = production
            .split_once(marker)
            .unwrap_or_else(|| panic!("{marker} should exist"))
            .1;
        let end = ["\npub struct ", "\nfn ", "\nconst ", "\n#[cfg(test)]"]
            .into_iter()
            .filter_map(|boundary| block.find(boundary))
            .min()
            .unwrap_or(block.len());
        &block[..end]
    }

    fn assert_shared_gate_wiring(block: &str, item: &str, actions: &[&str], binds_credentials: bool) {
        assert_eq!(
            block.matches("authorize_admin_envelope(").count(),
            1,
            "{item} must use exactly one shared gate"
        );
        assert_eq!(
            block.matches("Action::AdminAction(").count(),
            actions.len(),
            "{item} must preserve its exact action-vector length"
        );
        for action in actions {
            assert!(block.contains(&format!("AdminAction::{action}")), "{item} must authorize with {action}");
        }
        assert_eq!(
            block.contains("let cred = authorize_admin_envelope("),
            binds_credentials,
            "{item} credential binding must match its payload-processing contract"
        );
    }

    #[test]
    fn add_user_maps_duplicate_access_keys_to_s3_errors() {
        let err = map_add_user_create_error(IamError::AccessKeyAlreadyExists);

        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("access key is already in use"));
    }

    #[test]
    fn add_user_preserves_internal_error_fallback() {
        let err = map_add_user_create_error(IamError::IamSysNotInitialized);

        assert_eq!(err.code(), &S3ErrorCode::InternalError);
        assert_eq!(err.message(), Some("failed to create user: not initialized"));
    }

    #[test]
    fn add_user_operation_maps_create_errors() {
        let mapper_call = concat!("map_err(map_add_user_", "create_error)");
        assert!(include_str!("user.rs").contains(mapper_call));
    }

    #[test]
    fn remove_user_maps_iam_errors_to_s3_errors() {
        let production = include_str!("user.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        let body = source_block(production, "impl Operation for RemoveUser");

        for call in ["is_temp_user(ak)", "is_service_account(ak)", "delete_user(ak, true)"] {
            let start = body
                .find(call)
                .unwrap_or_else(|| panic!("RemoveUser should call {call} through the IAM store"));
            let tail = &body[start..];
            let end = tail.find("?;").unwrap_or(tail.len());
            assert!(
                tail[..end].contains("iam_error_to_s3_error"),
                "{call} must map through iam_error_to_s3_error so a missing user is 404 NoSuchResource, not 500 InternalError"
            );
        }
    }

    #[test]
    fn iam_export_excludes_site_replicator_credentials() {
        let mut accounts = HashMap::from([
            (
                "site-replicator-0".to_owned(),
                rustfs_policy::auth::UserIdentity::new(Credentials {
                    access_key: "site-replicator-0".to_owned(),
                    secret_key: "replicator-secret".to_owned(),
                    ..Default::default()
                }),
            ),
            (
                "ordinary-service".to_owned(),
                rustfs_policy::auth::UserIdentity::new(Credentials {
                    access_key: "ordinary-service".to_owned(),
                    secret_key: "ordinary-secret".to_owned(),
                    ..Default::default()
                }),
            ),
            (
                "mismatched-entry".to_owned(),
                rustfs_policy::auth::UserIdentity::new(Credentials {
                    access_key: "site-replicator-0".to_owned(),
                    secret_key: "aliased-replicator-secret".to_owned(),
                    ..Default::default()
                }),
            ),
        ]);
        super::retain_exportable_service_accounts(&mut accounts);
        assert_eq!(accounts.len(), 1);
        assert_eq!(accounts["ordinary-service"].credentials.secret_key, "ordinary-secret");
        let exported = serde_json::to_string(&accounts).expect("serialize selected export records");
        assert!(!exported.contains("replicator"));
    }

    #[test]
    fn iam_archives_preserve_the_reserved_site_replicator_identity() {
        let failure = super::imported_service_account_reserved_failure(rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT)
            .expect("the site replicator must never be replaced by an IAM import");
        assert_eq!(failure.name, "site-replicator-0");
        assert_eq!(failure.error, "service account name is reserved for site replication");
        assert!(super::imported_service_account_reserved_failure("ordinary-service-account").is_none());
        let source = include_str!("user.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source");
        let export = source_block(source, "async fn build_iam_export_archive");
        let guard = export
            .find("retain_exportable_service_accounts(&mut service_accounts)")
            .expect("export uses the canonical reserved identity");
        assert!(
            guard
                < export
                    .find("let svc_acc_create_req = SRSvcAccCreate")
                    .expect("exported credentials")
        );
        let import = source_block(source, "impl Operation for ImportIam");
        let guard = import
            .find("imported_service_account_reserved_failure(&ak)")
            .expect("import rejects the reserved identity");
        assert!(
            guard
                < import
                    .find(".delete_service_account(&ak")
                    .expect("replacement deletes the original account")
        );
    }

    #[test]
    fn malformed_iam_import_archive_is_invalid_request() {
        let error = match super::open_iam_import_archive(b"not a zip archive") {
            Err(error) => error,
            Ok(_) => panic!("a corrupt IAM import archive must be rejected"),
        };
        assert_eq!(*error.code(), S3ErrorCode::InvalidRequest);
        assert!(error.message().is_some_and(|message| message.contains("IAM import archive")));
    }

    #[test]
    fn malformed_iam_import_json_is_invalid_request() {
        let error = match super::decode_iam_import_json::<HashMap<String, serde_json::Value>>(b"{", "policies.json") {
            Err(error) => error,
            Ok(_) => panic!("malformed IAM import JSON must be rejected"),
        };
        assert_eq!(*error.code(), S3ErrorCode::InvalidRequest);
        assert!(error.message().is_some_and(|message| message.contains("policies.json")));
    }

    #[test]
    fn import_iam_enqueues_a_site_replication_snapshot() {
        let body = source_block(include_str!("user.rs"), "impl Operation for ImportIam");

        assert!(
            body.contains("enqueue_site_replication_iam_snapshot"),
            "a successful IAM import must schedule a full IAM snapshot for every remote site"
        );
    }

    #[test]
    fn test_should_check_deny_only_for_regular_self_request() {
        let cred = Credentials {
            access_key: "alice".to_string(),
            ..Default::default()
        };
        assert!(should_check_deny_only("alice", &cred));
    }

    #[test]
    fn test_should_not_check_deny_only_for_other_user_request() {
        let cred = Credentials {
            access_key: "bob".to_string(),
            ..Default::default()
        };
        assert!(!should_check_deny_only("alice", &cred));
    }

    #[test]
    fn test_should_not_check_deny_only_for_temp_without_parent() {
        // Session token present but no parent_user — not a well-formed self session for deny_only.
        let cred = Credentials {
            access_key: "alice".to_string(),
            session_token: "temp-token".to_string(),
            ..Default::default()
        };
        assert!(!should_check_deny_only("alice", &cred));
    }

    #[test]
    fn test_should_check_deny_only_for_temp_when_target_matches_parent_user() {
        // Console/AssumeRole: signing AK is a session key; IAM user is parent_user.
        let cred = Credentials {
            access_key: "VV0V3VYJK2PV6EG45X2Y".to_string(),
            session_token: "jwt-session-token".to_string(),
            parent_user: "1923".to_string(),
            ..Default::default()
        };
        assert!(should_check_deny_only("1923", &cred));
        assert!(!should_check_deny_only("1924", &cred));
        assert!(!should_check_deny_only("VV0V3VYJK2PV6EG45X2Y", &cred));
    }

    #[test]
    fn test_should_check_deny_only_for_temp_when_parent_only_in_jwt_claims() {
        // STS identity may omit `parentUser` on disk; `check_key_valid` still fills `claims["parent"]`.
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String("1923".to_string()));
        let cred = Credentials {
            access_key: "39KNO04Z34D6T4AGL6E6".to_string(),
            session_token: "jwt-session-token".to_string(),
            claims: Some(claims),
            ..Default::default()
        };
        assert!(should_check_deny_only("1923", &cred));
        assert!(!should_check_deny_only("1924", &cred));
    }

    #[test]
    fn test_should_not_check_deny_only_for_session_policy_restricted_temp_session() {
        for claim_key in [
            rustfs_iam::sys::SESSION_POLICY_NAME,
            rustfs_iam::sys::SESSION_POLICY_NAME_EXTRACTED,
        ] {
            let mut claims = HashMap::new();
            claims.insert("parent".to_string(), Value::String("1923".to_string()));
            claims.insert(claim_key.to_string(), Value::String("e30".to_string()));
            let cred = Credentials {
                access_key: "39KNO04Z34D6T4AGL6E6".to_string(),
                session_token: "jwt-session-token".to_string(),
                parent_user: "1923".to_string(),
                claims: Some(claims),
                ..Default::default()
            };
            assert!(
                !should_check_deny_only("1923", &cred),
                "a session carrying {claim_key} must not use the deny-only self lookup"
            );
        }
    }

    #[test]
    fn test_should_not_check_deny_only_for_service_account_credentials() {
        let mut claims = HashMap::new();
        claims.insert(IAM_POLICY_CLAIM_NAME_SA.to_string(), Value::String("policy".to_string()));
        let cred = Credentials {
            access_key: "alice".to_string(),
            parent_user: "parent-user".to_string(),
            claims: Some(claims),
            ..Default::default()
        };
        assert!(!should_check_deny_only("alice", &cred));
    }

    #[test]
    fn test_should_not_check_deny_only_when_parent_user_present() {
        let cred = Credentials {
            access_key: "alice".to_string(),
            parent_user: "parent-user".to_string(),
            ..Default::default()
        };
        assert!(!should_check_deny_only("alice", &cred));
    }

    #[test]
    fn test_add_user_rejects_sts_session_targeting_its_parent() {
        let cred = Credentials {
            access_key: "VV0V3VYJK2PV6EG45X2Y".to_string(),
            secret_key: "CS_TEST_SECRET_DO_NOT_LOG".to_string(),
            session_token: "jwt-session-token".to_string(),
            parent_user: "alice".to_string(),
            ..Default::default()
        };

        // The relaxed deny-only admin check is reachable for exactly this target, so a guard on the
        // write itself is what keeps the session from rewriting alice's long-term secret.
        assert!(should_check_deny_only("alice", &cred));
        assert!(add_user_targets_requester_parent("alice", &cred));
        assert!(!add_user_targets_requester_parent("bob", &cred));
    }

    #[test]
    fn test_add_user_rejects_sts_session_with_parent_only_in_jwt_claims() {
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String("alice".to_string()));
        let cred = Credentials {
            access_key: "39KNO04Z34D6T4AGL6E6".to_string(),
            secret_key: "CS_TEST_SECRET_DO_NOT_LOG".to_string(),
            session_token: "jwt-session-token".to_string(),
            claims: Some(claims),
            ..Default::default()
        };

        assert!(add_user_targets_requester_parent("alice", &cred));
    }

    #[test]
    fn test_add_user_rejects_service_account_targeting_its_parent() {
        let mut claims = HashMap::new();
        claims.insert(IAM_POLICY_CLAIM_NAME_SA.to_string(), Value::String("policy".to_string()));
        let cred = Credentials {
            access_key: "service-account".to_string(),
            parent_user: "alice".to_string(),
            claims: Some(claims),
            ..Default::default()
        };

        assert!(add_user_targets_requester_parent("alice", &cred));
        assert!(!add_user_targets_requester_parent("bob", &cred));
    }

    #[test]
    fn test_add_user_allows_long_term_credentials_to_manage_other_users() {
        let cred = Credentials {
            access_key: "admin".to_string(),
            secret_key: "CS_TEST_SECRET_DO_NOT_LOG".to_string(),
            ..Default::default()
        };

        assert!(!add_user_targets_requester_parent("alice", &cred));
        assert!(!add_user_targets_requester_parent("admin", &cred));
    }

    #[test]
    fn test_add_user_operation_guards_requester_parent_target() {
        let guard_call = concat!("add_user_targets_requester_", "parent(ak, &cred)");
        let source = include_str!("user.rs");
        let guard_at = source
            .find(guard_call)
            .expect("AddUser must reject requests that target the requester's parent user");
        let sink_at = source
            .find("iam_store.create_user(ak, &args)")
            .expect("AddUser create_user sink moved; re-anchor this guard test");
        assert!(guard_at < sink_at, "the parent-user guard must run before the create_user write");
    }

    #[test]
    fn test_group_import_allows_missing_group_without_spaces() {
        assert!(!should_reject_group_import_name(
            "new-group",
            &IamError::NoSuchGroup("new-group".to_string())
        ));
    }

    #[test]
    fn test_group_import_rejects_group_names_with_spaces() {
        assert!(should_reject_group_import_name(
            " bad-group",
            &IamError::NoSuchGroup(" bad-group".to_string())
        ));
    }

    #[test]
    fn test_group_import_restores_disabled_status_only_when_needed() {
        assert!(should_restore_group_as_disabled("disabled"));
        assert!(!should_restore_group_as_disabled("enabled"));
    }

    #[test]
    fn test_imported_service_account_status_maps_on_and_off() {
        assert_eq!(imported_service_account_status("off").as_deref(), Some("off"));
        assert_eq!(imported_service_account_status("on").as_deref(), Some("on"));
        assert_eq!(imported_service_account_status("disabled").as_deref(), Some("off"));
        assert_eq!(imported_service_account_status("enabled").as_deref(), Some("on"));
        assert!(imported_service_account_status("unknown").is_none());
    }

    #[test]
    fn test_import_service_account_parent_rejects_other_parent_for_non_owner() {
        let requester = Credentials {
            access_key: "delegated-importer".to_string(),
            ..Default::default()
        };

        assert!(!imported_service_account_parent_allowed(
            "root-access-key",
            "root-access-key",
            &requester,
            false
        ));
    }

    #[test]
    fn test_service_account_parent_scope_failure_records_import_error() {
        let requester = Credentials {
            access_key: "delegated-importer".to_string(),
            ..Default::default()
        };
        let err = imported_service_account_parent_scope_failure(
            "root-access-key",
            "svc-access-key",
            "root-access-key",
            &requester,
            false,
        )
        .expect("non-owner must not import a service account for another parent");

        assert_eq!(err.name, "svc-access-key");
        assert_eq!(err.error, SERVICE_ACCOUNT_PARENT_SCOPE_ERROR);
        assert!(
            imported_service_account_parent_scope_failure(
                "root-access-key",
                "svc-access-key",
                "delegated-importer",
                &requester,
                false
            )
            .is_none()
        );
    }

    #[test]
    fn test_service_account_import_rejects_payload_access_key_mismatch() {
        let payload = r#"{
            "svcalpha": {
                "parent": "useralpha",
                "accessKey": "svcbeta",
                "secretKey": "svcAlphaSecret123",
                "groups": [],
                "claims": {},
                "sessionPolicy": null,
                "status": "on",
                "name": "uploaderKey",
                "description": "alpha upload key",
                "expiration": "1970-01-01T00:00:00Z"
            }
        }"#;

        let svc_accts: HashMap<String, SRSvcAccCreate> = serde_json::from_str(payload).unwrap();
        let req = svc_accts.get("svcalpha").unwrap();
        let err = imported_service_account_access_key_failure("svcalpha", &req.access_key)
            .expect("mismatched service account access keys must be rejected");

        assert_eq!(err.name, "svcalpha");
        assert_eq!(err.error, SERVICE_ACCOUNT_ACCESS_KEY_MISMATCH_ERROR);
        assert!(imported_service_account_access_key_failure("svcalpha", "svcalpha").is_none());
    }

    #[test]
    fn credential_boundary_root_derived_non_owner_import_rejects_owner_service_account() {
        let root = "deployment-root";
        for temporary in [false, true] {
            let requester = Credentials {
                access_key: "restricted-account".to_string(),
                parent_user: root.to_string(),
                session_token: "session-token".to_string(),
                expiration: temporary.then(|| time::OffsetDateTime::now_utc() + time::Duration::hours(1)),
                claims: (!temporary).then(|| {
                    HashMap::from([(
                        rustfs_credentials::IAM_POLICY_CLAIM_NAME_SA.to_string(),
                        serde_json::json!("inherited-policy"),
                    )])
                }),
                ..Default::default()
            };
            assert_eq!(requester.is_service_account(), !temporary);
            assert!(requester.is_temp());
            let error = imported_service_account_parent_scope_failure(root, "backdoor", root, &requester, false)
                .expect("a restricted root-derived caller must not import an owner account");
            assert_eq!(error.name, "backdoor");
            assert_eq!(error.error, SERVICE_ACCOUNT_PARENT_SCOPE_ERROR);
            assert!(imported_service_account_parent_allowed(root, root, &requester, true));
        }
    }

    #[test]
    fn test_import_service_account_parent_allows_owner_restore() {
        let requester = Credentials {
            access_key: "root-access-key".to_string(),
            ..Default::default()
        };

        assert!(imported_service_account_parent_allowed(
            "root-access-key",
            "any-imported-parent",
            &requester,
            true
        ));
    }

    #[test]
    fn test_import_service_account_parent_allows_requester_self_parent() {
        let requester = Credentials {
            access_key: "delegated-importer".to_string(),
            ..Default::default()
        };

        assert!(imported_service_account_parent_allowed(
            "root-access-key",
            "delegated-importer",
            &requester,
            false
        ));
    }

    #[test]
    fn test_import_service_account_parent_allows_derived_requester_parent() {
        let requester = Credentials {
            access_key: "derived-access-key".to_string(),
            parent_user: "parent-user".to_string(),
            session_token: "session-token".to_string(),
            ..Default::default()
        };

        assert!(imported_service_account_parent_allowed(
            "root-access-key",
            "parent-user",
            &requester,
            false
        ));
        assert!(!imported_service_account_parent_allowed(
            "root-access-key",
            "other-parent",
            &requester,
            false
        ));
    }

    #[test]
    fn test_service_account_import_accepts_null_groups_and_epoch_expiration() {
        let payload = r#"{
            "svcalpha": {
                "parent": "useralpha",
                "accessKey": "svcalpha",
                "secretKey": "svcAlphaSecret123",
                "groups": null,
                "claims": {
                    "accessKey": "svcalpha",
                    "parent": "useralpha",
                    "sa-policy": "inherited-policy"
                },
                "sessionPolicy": null,
                "status": "on",
                "name": "uploaderKey",
                "description": "alpha upload key",
                "expiration": "1970-01-01T00:00:00Z"
            }
        }"#;

        let svc_accts: HashMap<String, SRSvcAccCreate> = serde_json::from_str(payload).unwrap();
        let svc = svc_accts.get("svcalpha").unwrap();

        assert!(svc.groups.is_empty());
        assert!(svc.expiration.is_none());
    }

    #[test]
    fn test_service_account_import_preserves_non_zero_expiration() {
        let payload = r#"{
            "svcalpha": {
                "parent": "useralpha",
                "accessKey": "svcalpha",
                "secretKey": "svcAlphaSecret123",
                "groups": [],
                "claims": {},
                "sessionPolicy": null,
                "status": "on",
                "name": "uploaderKey",
                "description": "alpha upload key",
                "expiration": "2030-01-02T03:04:05Z"
            }
        }"#;

        let svc_accts: HashMap<String, SRSvcAccCreate> = serde_json::from_str(payload).unwrap();
        let svc = svc_accts.get("svcalpha").unwrap();

        assert_eq!(svc.expiration.map(|expiration| expiration.unix_timestamp()), Some(1893553445));
    }

    #[test]
    fn test_group_policy_mappings_use_regular_user_type() {
        assert_eq!(GROUP_POLICY_MAPPING_USER_TYPE, rustfs_iam::store::UserType::Reg);
    }

    /// A single member must not be able to exhaust the archive's expansion budget:
    /// `MAX_IAM_IMPORT_SIZE` bounds the compressed upload only, so an unbounded
    /// `read_to_end` here would let a small archive expand without limit.
    #[test]
    fn import_member_read_is_bounded_by_the_expansion_budget() {
        let oversized = vec![b'a'; 1024];
        let mut budget: u64 = 512;

        let err = read_import_member(&mut oversized.as_slice(), &mut budget)
            .expect_err("a member larger than the remaining budget must be rejected");
        assert!(
            matches!(*err.code(), S3ErrorCode::EntityTooLarge),
            "expected EntityTooLarge, got {:?}",
            err.code()
        );
    }

    /// The budget is shared across members, so successive reads draw it down and the
    /// archive as a whole is capped rather than each member independently.
    #[test]
    fn import_member_budget_is_shared_across_members() {
        let member = vec![b'a'; 400];
        let mut budget: u64 = 1000;

        let first = read_import_member(&mut member.as_slice(), &mut budget).expect("first member fits");
        assert_eq!(first.len(), 400);
        assert_eq!(budget, 600, "budget must be drawn down by what was read");

        read_import_member(&mut member.as_slice(), &mut budget).expect("second member still fits");
        assert_eq!(budget, 200);

        read_import_member(&mut member.as_slice(), &mut budget)
            .expect_err("third member must be rejected once the shared budget is exhausted");
    }

    /// Guards the bound from being set so tight that ordinary imports break.
    #[test]
    fn import_expansion_budget_leaves_headroom_over_the_compressed_cap() {
        assert!(
            MAX_IAM_IMPORT_EXPANDED_SIZE >= MAX_IAM_IMPORT_SIZE as u64,
            "expanded budget must not be smaller than the compressed upload cap"
        );
    }

    /// The shared admin gate answers a credential-less request with `InvalidRequest "get cred failed"`.
    /// Each converted handler keeps a pre-check ahead of the gate so its own wire response survives
    /// the refactor unchanged.
    #[tokio::test]
    async fn user_handlers_keep_their_missing_credentials_response() {
        assert_missing_credentials(
            &SetUserStatus {},
            Method::PUT,
            "/rustfs/admin/v3/set-user-status?accessKey=alice",
            "authentication required",
        )
        .await;
        assert_missing_credentials(&ListUsers {}, Method::GET, "/rustfs/admin/v3/list-users", "authentication required").await;
        assert_missing_credentials(&RemoveUser {}, Method::DELETE, "/rustfs/admin/v3/remove-user", "authentication required")
            .await;
        assert_missing_credentials(&ExportIam {}, Method::GET, "/rustfs/admin/v3/export-iam", "get cred failed").await;
    }

    #[test]
    fn user_handlers_use_the_shared_admin_gate_with_their_actions() {
        let production = include_str!("user.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");

        for (handler, actions, binds_credentials) in [
            ("SetUserStatus", &["EnableUserAdminAction", "DisableUserAdminAction"][..], true),
            ("ListUsers", &["ListUsersAdminAction"][..], true),
            ("RemoveUser", &["DeleteUserAdminAction"][..], true),
            ("ExportIam", &["ExportIAMAction"][..], false),
        ] {
            let block = source_block(production, &format!("impl Operation for {handler}"));
            assert_shared_gate_wiring(block, handler, actions, binds_credentials);
        }

        // These handlers need context the shared primary gate does not return, so they retain the
        // explicit `check_key_valid` + `validate_admin_request` preamble. AddUser separately probes
        // EnableUser after CreateUser authorization to decide whether a requested status may apply.
        for (handler, marker, secondary_action) in [
            ("AddUser", "should_check_deny_only(ak, &cred)", Some("EnableUserAdminAction")),
            ("GetUserInfo", "should_check_deny_only(ak, &cred)", None),
            ("ImportIam", "if !owner {", None),
        ] {
            let block = source_block(production, &format!("impl Operation for {handler}"));
            assert!(
                block.contains(marker),
                "{handler} must keep the context that rules out the shared primary gate ({marker})"
            );
            assert!(
                !block.contains("authorize_admin_request("),
                "{handler} must not be routed through the shared primary gate"
            );
            assert!(
                block.contains("validate_admin_request("),
                "{handler} must keep its explicit validate_admin_request call"
            );
            if let Some(action) = secondary_action {
                assert_eq!(
                    block.matches("validate_admin_request(").count(),
                    2,
                    "{handler} must perform primary and secondary capability checks"
                );
                assert!(block.contains(&format!("AdminAction::{action}")), "{handler} must probe {action}");
                let primary = block
                    .find("AdminAction::CreateUserAdminAction")
                    .expect("explicit primary gate");
                let secondary = block
                    .find(&format!("AdminAction::{action}"))
                    .expect("secondary capability gate");
                assert!(
                    primary < secondary,
                    "{handler} must complete primary authorization before the secondary capability check"
                );
            }
            assert!(
                !block.contains("authorize_admin_envelope("),
                "{handler} must not use a secondary shared gate"
            );
        }
    }

    #[test]
    #[serial_test::serial]
    fn add_user_fails_closed_on_non_empty_policy_and_allows_empty_or_omitted() {
        crate::app::gating_test_env::run_large_stack_test("add-user-policy-fail-closed", || async {
            use super::AddUser;
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use http::StatusCode;
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;
            use std::sync::Arc;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            for (user, secret, policy_doc) in [
                (
                    "creator-only",
                    "creator-secret-1234",
                    Some(r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:CreateUser"]}]}"#),
                ),
                ("unprivileged", "unpriv-secret-1234", None),
            ] {
                iam.create_user(
                    user,
                    &AddOrUpdateUserReq {
                        secret_key: secret.to_owned(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .expect("seed user");
                if let Some(doc) = policy_doc {
                    iam.set_policy(user, Policy::parse_config(doc.as_bytes()).expect("parse policy"))
                        .await
                        .expect("save policy");
                    iam.policy_db_set(user, UserType::Reg, false, user)
                        .await
                        .expect("attach policy");
                }
            }
            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(Arc::clone(&iam))), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(Credentials {
                access_key: "add-user-test-root".to_owned(),
                secret_key: "add-user-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            // 1. Unauthorized caller sending policy still gets AccessDenied.
            let unauth_req = TestRequest::new(Method::PUT, "/rustfs/admin/v3/add-user?accessKey=victim-unauth")
                .credentials("unprivileged", "unpriv-secret-1234", None)
                .body(
                    serde_json::to_vec(&serde_json::json!({
                        "secretKey": "new-secret-123456",
                        "policy": "consoleAdmin",
                        "status": "enabled"
                    }))
                    .expect("serialize payload"),
                )
                .build();
            let err = AddUser {}
                .call(unauth_req, Params::new())
                .await
                .expect_err("unprivileged caller must be denied");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            assert!(iam.get_user("victim-unauth").await.is_none());

            // 2. Authorized creator (and root) sending non-empty policy must fail closed with InvalidArgument.
            for (caller, secret, target) in [
                ("creator-only", "creator-secret-1234", "victim-creator"),
                ("add-user-test-root", "add-user-root-secret", "victim-root"),
            ] {
                let req = TestRequest::new(Method::PUT, format!("/rustfs/admin/v3/add-user?accessKey={target}").as_str())
                    .credentials(caller, secret, None)
                    .body(
                        serde_json::to_vec(&serde_json::json!({
                            "secretKey": "new-secret-123456",
                            "policy": "readwrite",
                            "status": "enabled"
                        }))
                        .expect("serialize payload"),
                    )
                    .build();
                let err = AddUser {}
                    .call(req, Params::new())
                    .await
                    .expect_err("non-empty policy in add-user must fail closed");
                assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "caller={caller}");
                assert!(iam.get_user(target).await.is_none(), "rejected add-user must not create `{target}`");
            }

            // 3. Self-rotation with a non-empty policy must also fail closed without changing secret.
            let self_req = TestRequest::new(Method::PUT, "/rustfs/admin/v3/add-user?accessKey=unprivileged")
                .credentials("unprivileged", "unpriv-secret-1234", None)
                .body(
                    serde_json::to_vec(&serde_json::json!({
                        "secretKey": "rotated-secret-123456",
                        "policy": "consoleAdmin",
                        "status": "enabled"
                    }))
                    .expect("serialize payload"),
                )
                .build();
            let err = AddUser {}
                .call(self_req, Params::new())
                .await
                .expect_err("self-rotation with policy must fail closed");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
            assert_eq!(
                iam.get_user("unprivileged")
                    .await
                    .expect("user still exists")
                    .credentials
                    .secret_key,
                "unpriv-secret-1234"
            );

            // 4. Omitted or empty policy continues creating and updating users normally.
            for (target, body) in [
                (
                    "valid-omitted",
                    serde_json::json!({"secretKey": "valid-secret-123456", "status": "enabled"}),
                ),
                (
                    "valid-empty",
                    serde_json::json!({"secretKey": "valid-secret-123456", "policy": "", "status": "enabled"}),
                ),
            ] {
                let req = TestRequest::new(Method::PUT, format!("/rustfs/admin/v3/add-user?accessKey={target}").as_str())
                    .credentials("creator-only", "creator-secret-1234", None)
                    .body(serde_json::to_vec(&body).expect("serialize payload"))
                    .build();
                let resp = AddUser {}
                    .call(req, Params::new())
                    .await
                    .expect("add-user without policy should succeed");
                assert_eq!(resp.into_parts().0, StatusCode::OK);
                assert!(iam.get_user(target).await.is_some(), "`{target}` must be created");
            }

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    struct ImportIamReadyIam(Arc<IamSys<ObjectStore>>);

    impl IamInterface for ImportIamReadyIam {
        fn handle(&self) -> Arc<IamSys<ObjectStore>> {
            Arc::clone(&self.0)
        }

        fn is_ready(&self) -> bool {
            true
        }
    }

    struct ImportIamTestKms;

    impl KmsInterface for ImportIamTestKms {
        fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
            Arc::new(rustfs_kms::KmsServiceManager::new())
        }
    }

    struct ImportIamServiceAccountFixture {
        _directory: tempfile::TempDir,
        _paths: Vec<Vec<std::path::PathBuf>>,
        context: Arc<AppContext>,
        iam: Arc<IamSys<ObjectStore>>,
    }

    async fn import_iam_service_account_fixture(
        root_access_key: &str,
        root_secret_key: &str,
        parent_user: &str,
        service_account_access_key: &str,
        service_account_secret_key: &str,
    ) -> ImportIamServiceAccountFixture {
        use rustfs_iam::store::Store as _;

        let (directory, paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("initialize IAM");
        let context = Arc::new(AppContext::new(
            store,
            Arc::new(ImportIamReadyIam(Arc::clone(&iam))),
            Arc::new(ImportIamTestKms),
        ));
        assert!(context.publish_action_credentials(Credentials {
            access_key: root_access_key.to_owned(),
            secret_key: root_secret_key.to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        iam.create_user(
            parent_user,
            &AddOrUpdateUserReq {
                secret_key: "parent-user-secret".to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create service-account parent user");
        iam.new_service_account(
            parent_user,
            None,
            NewServiceAccountOpts {
                access_key: service_account_access_key.to_owned(),
                secret_key: service_account_secret_key.to_owned(),
                ..Default::default()
            },
        )
        .await
        .expect("create service account");

        ImportIamServiceAccountFixture {
            _directory: directory,
            _paths: paths,
            context,
            iam,
        }
    }

    fn build_iam_import_archive(entries: &[(&str, Vec<u8>)]) -> Vec<u8> {
        use std::io::Write as _;

        let mut writer = zip::ZipWriter::new(std::io::Cursor::new(Vec::new()));
        let options = zip::write::SimpleFileOptions::default();
        for (path, content) in entries {
            writer.start_file(*path, options).expect("start IAM import archive member");
            writer.write_all(content).expect("write IAM import archive member");
        }
        writer.finish().expect("finish IAM import archive").into_inner()
    }

    async fn call_import_iam_with_mapping(
        fixture: &ImportIamServiceAccountFixture,
        mapping_file: &str,
        service_account_key: &str,
        root_access_key: &str,
        root_secret_key: &str,
    ) -> rustfs_s3_types::S3Error {
        use crate::admin::operation::test_support::TestRequest;

        let mappings = HashMap::from([(service_account_key.to_owned(), MappedPolicy::new("readwrite"))]);
        let archive =
            build_iam_import_archive(&[(mapping_file, serde_json::to_vec(&mappings).expect("serialize IAM policy mappings"))]);
        let request = TestRequest::new(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-iam"))
            .credentials(root_access_key, root_secret_key, None)
            .body(archive)
            .build();
        crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
            ImportIam {}.call(request, Params::new()).await
        })
        .await
        .expect_err("service accounts must not receive imported policy mappings")
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn import_iam_rejects_service_account_in_user_policy_mappings() {
        const SERVICE_ACCOUNT_KEY: &str = "svc-account-import";
        let fixture = import_iam_service_account_fixture(
            "import-iam-root",
            "import-iam-root-secret",
            "svc-parent",
            SERVICE_ACCOUNT_KEY,
            "svc-account-import-secret",
        )
        .await;
        let error = call_import_iam_with_mapping(
            &fixture,
            "iam-assets/user_mappings.json",
            SERVICE_ACCOUNT_KEY,
            "import-iam-root",
            "import-iam-root-secret",
        )
        .await;
        assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(error.status_code(), Some(http::StatusCode::BAD_REQUEST));
        assert_eq!(error.message(), Some("can't set policy for service account svc-account-import"));
        assert!(
            fixture
                .iam
                .get_mapped_policy_record(SERVICE_ACCOUNT_KEY, UserType::Reg, false)
                .await
                .is_none(),
            "rejected user policy mapping must not be stored"
        );
    }

    /// A peer attached a policy to a user whom this site did not have. The import makes the user without the hook of an
    /// ordinary change, and no change of a peer follows.
    #[test]
    #[serial_test::serial]
    fn import_iam_attaches_the_policy_that_waits_for_an_imported_user() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::site_replication::{
            EarlyUserPolicy, SiteReplicationState, load_site_replication_state, save_site_replication_state,
        };

        crate::app::gating_test_env::run_large_stack_test("import-waiting-policy", || async {
            let fixture = import_iam_service_account_fixture(
                "waiting-import-root",
                "waiting-import-root-secret",
                "waiting-import-parent",
                "waiting-import-svc",
                "waiting-import-svc-secret",
            )
            .await;
            let user = "waiting-import-user";
            let attached_at = time::OffsetDateTime::now_utc() - time::Duration::hours(1);
            let peer = |name: &str| rustfs_madmin::PeerInfo {
                endpoint: format!("https://{name}.example:9000"),
                name: name.to_owned(),
                deployment_id: name.to_owned(),
                ..Default::default()
            };
            let waiting = EarlyUserPolicy {
                policy: "readonly".to_owned(),
                attached_at,
            };
            let seed = SiteReplicationState {
                peers: ["site-a", "site-b"].map(|name| (name.to_owned(), peer(name))).into(),
                early_user_policies: [(user.to_owned(), waiting)].into(),
                ..Default::default()
            };
            let imported = AddOrUpdateUserReq {
                secret_key: "waiting-import-secret".to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            };
            let users = serde_json::to_vec(&HashMap::from([(user.to_owned(), imported)])).expect("serialize users");
            let request = TestRequest::new(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-iam"))
                .credentials("waiting-import-root", "waiting-import-root-secret", None)
                .body(build_iam_import_archive(&[("iam-assets/users.json", users)]))
                .build();
            crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
                save_site_replication_state(&seed).await.expect("seed state");
                ImportIam {}.call(request, Params::new()).await.expect("import");
                let state = load_site_replication_state().await.expect("state");
                assert!(state.early_user_policies.is_empty(), "nothing waits any more");
            })
            .await;
            let mapping = fixture.iam.get_mapped_policy_record(user, UserType::Reg, false).await;
            let mapping = mapping.expect("attached policy");
            assert_eq!((mapping.policies.as_str(), mapping.update_at), ("readonly", attached_at));
        });
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ghsa_v9wq_import_iam_rejects_traversal_policy_names() {
        use crate::admin::operation::test_support::TestRequest;

        let fixture = import_iam_service_account_fixture(
            "v9wq-import-root",
            "v9wq-import-root-secret",
            "v9wq-import-parent",
            "v9wq-import-svc",
            "v9wq-import-svc-secret",
        )
        .await;
        let readwrite_before = fixture.iam.get_policy_doc("readwrite").await.expect("built-in readwrite");
        let attacker_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{"Effect": "Allow", "Action": ["s3:GetObject"], "Resource": ["arn:aws:s3:::*"]}]
        });

        for bad_name in [
            "../policies/readwrite",
            "./readwrite",
            "readwrite/",
            r"..\policies\readwrite",
            "policy,name",
            "policy name",
        ] {
            let policies_json = serde_json::to_vec(&serde_json::json!({
                "valid-companion-policy": attacker_policy,
                bad_name: attacker_policy,
            }))
            .expect("serialize policies.json");
            let archive = build_iam_import_archive(&[("iam-assets/policies.json", policies_json)]);
            let request = TestRequest::new(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-iam"))
                .credentials("v9wq-import-root", "v9wq-import-root-secret", None)
                .body(archive)
                .build();
            let error = crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
                ImportIam {}.call(request, Params::new()).await
            })
            .await
            .expect_err("IAM import must reject traversal or invalid policy names");
            assert_eq!(error.code(), &S3ErrorCode::InvalidArgument, "{bad_name:?}");
            assert!(
                matches!(
                    fixture.iam.get_policy_doc("valid-companion-policy").await,
                    Err(rustfs_iam::error::Error::NoSuchPolicy)
                ),
                "rejected IAM import archive must not partially persist companion policies ({bad_name:?})"
            );
        }

        let valid_archive = build_iam_import_archive(&[(
            "iam-assets/policies.json",
            serde_json::to_vec(&serde_json::json!({ "valid-companion-policy": attacker_policy })).expect("valid json"),
        )]);
        let valid_req = TestRequest::new(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-iam"))
            .credentials("v9wq-import-root", "v9wq-import-root-secret", None)
            .body(valid_archive)
            .build();
        crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
            ImportIam {}.call(valid_req, Params::new()).await
        })
        .await
        .expect("valid policy archive with the same body must succeed");

        let reloaded = fixture.iam.list_policy_docs("").await.expect("reload policies");
        assert!(reloaded.contains_key("valid-companion-policy"));
        assert_eq!(
            serde_json::to_value(&reloaded.get("readwrite").expect("readwrite").policy).expect("reloaded"),
            serde_json::to_value(&readwrite_before.policy).expect("before")
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn import_iam_rejects_service_account_in_sts_user_policy_mappings() {
        const SERVICE_ACCOUNT_KEY: &str = "svc-account-import";
        let fixture = import_iam_service_account_fixture(
            "import-iam-root",
            "import-iam-root-secret",
            "svc-parent",
            SERVICE_ACCOUNT_KEY,
            "svc-account-import-secret",
        )
        .await;
        let error = call_import_iam_with_mapping(
            &fixture,
            "iam-assets/stsuser_mappings.json",
            SERVICE_ACCOUNT_KEY,
            "import-iam-root",
            "import-iam-root-secret",
        )
        .await;
        assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(error.status_code(), Some(http::StatusCode::BAD_REQUEST));
        assert_eq!(error.message(), Some("can't set policy for service account svc-account-import"));
        assert!(
            fixture
                .iam
                .get_mapped_policy_record(SERVICE_ACCOUNT_KEY, UserType::Sts, false)
                .await
                .is_none(),
            "rejected STS user policy mapping must not be stored"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn import_iam_v3_rejects_null_if_exists_in_service_account_claims() {
        use crate::admin::operation::test_support::TestRequest;
        use rustfs_credentials::EMBEDDED_POLICY_TYPE;
        use rustfs_iam::sys::{FEDERATED_POLICY_BOUNDARY_CLAIM, SESSION_POLICY_NAME, SESSION_POLICY_NAME_EXTRACTED};

        let fixture = import_iam_service_account_fixture(
            "import-claims-root",
            "import-claims-root-secret",
            "import-claims-parent",
            "existing-svc-account",
            "existing-svc-secret",
        )
        .await;

        let legacy_raw = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"NullIfExists":{"aws:UserAgent":"false"}}}]}"#;
        let legacy_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(legacy_raw.as_bytes());
        let valid_raw = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"Null":{"aws:UserAgent":"false"}}}]}"#;
        let valid_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(valid_raw.as_bytes());

        for (label, target_ak, claims) in [
            (
                "sessionPolicy",
                "smuggled-sa-session",
                serde_json::json!({ SESSION_POLICY_NAME: legacy_b64 }),
            ),
            (
                "sessionPolicy-extracted",
                "smuggled-sa-extracted",
                serde_json::json!({ SESSION_POLICY_NAME_EXTRACTED: legacy_raw }),
            ),
            (
                "federated-boundary",
                "existing-svc-account",
                serde_json::json!({ FEDERATED_POLICY_BOUNDARY_CLAIM: legacy_b64 }),
            ),
        ] {
            let payload = serde_json::to_vec(&serde_json::json!({
                target_ak: {
                    "parent": "import-claims-parent",
                    "accessKey": target_ak,
                    "secretKey": "smuggledSecretKey123",
                    "groups": [],
                    "claims": claims,
                    "sessionPolicy": null,
                    "status": "on",
                    "name": "smuggled",
                    "description": "smuggled",
                    "expiration": "1970-01-01T00:00:00Z"
                }
            }))
            .expect("serialize svcaccts.json");
            let archive = build_iam_import_archive(&[("iam-assets/svcaccts.json", payload)]);
            let request = TestRequest::new(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-iam"))
                .credentials("import-claims-root", "import-claims-root-secret", None)
                .body(archive)
                .build();
            let err = crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
                ImportIam {}.call(request, Params::new()).await
            })
            .await
            .expect_err("ImportIam v3 must reject NullIfExists in service-account claims");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{label}");
        }

        assert!(fixture.iam.get_service_account("smuggled-sa-session").await.is_err());
        assert!(fixture.iam.get_service_account("smuggled-sa-extracted").await.is_err());
        assert!(
            fixture.iam.get_service_account("existing-svc-account").await.is_ok(),
            "rejected archive must not delete an existing service account"
        );

        // Valid non-NullIfExists policy claims remain importable and keep their embedded restriction.
        let valid_payload = serde_json::to_vec(&serde_json::json!({
            "valid-claim-sa": {
                "parent": "import-claims-parent",
                "accessKey": "valid-claim-sa",
                "secretKey": "validClaimSecret123",
                "groups": [],
                "claims": {
                    SESSION_POLICY_NAME: valid_b64,
                    FEDERATED_POLICY_BOUNDARY_CLAIM: valid_b64,
                },
                "sessionPolicy": null,
                "status": "on",
                "name": "valid",
                "description": "valid",
                "expiration": "1970-01-01T00:00:00Z"
            }
        }))
        .expect("serialize valid svcaccts.json");
        let valid_archive = build_iam_import_archive(&[("iam-assets/svcaccts.json", valid_payload)]);
        let valid_req = TestRequest::new(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-iam"))
            .credentials("import-claims-root", "import-claims-root-secret", None)
            .body(valid_archive)
            .build();
        crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
            ImportIam {}.call(valid_req, Params::new()).await
        })
        .await
        .expect("valid non-NullIfExists policy claims must import cleanly");

        let (_, imported_policy) = fixture
            .iam
            .get_service_account("valid-claim-sa")
            .await
            .expect("valid-claim-sa created");
        assert!(imported_policy.is_some(), "embedded restriction from claims must be preserved");
        let stored_claims = fixture
            .iam
            .get_claims_for_svc_acc("valid-claim-sa")
            .await
            .expect("valid-claim-sa claims");
        assert_eq!(
            stored_claims.get(IAM_POLICY_CLAIM_NAME_SA).and_then(Value::as_str),
            Some(EMBEDDED_POLICY_TYPE)
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn set_user_status_enforces_disable_action_maps_not_found_and_blocks_parent_self_disable() {
        use crate::admin::operation::test_support::TestRequest;

        let fixture = import_iam_service_account_fixture(
            "status-root",
            "status-root-secret",
            "admin-parent",
            "admin-parent-sa",
            "admin-parent-sa-secret",
        )
        .await;

        fixture
            .iam
            .create_user(
                "victim",
                &AddOrUpdateUserReq {
                    secret_key: "victim-secret-key".to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create victim user");

        // Policy grants admin:* EXCEPT explicit Deny on admin:DisableUser.
        let deny_disable_policy: rustfs_policy::policy::Policy = serde_json::from_str(
            r#"{
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Allow", "Action": ["admin:*"], "Resource": ["arn:aws:s3:::*"]},
                    {"Effect": "Deny", "Action": ["admin:DisableUser"], "Resource": ["arn:aws:s3:::*"]}
                ]
            }"#,
        )
        .expect("parse policy");
        fixture
            .iam
            .set_policy("deny-disable-user", deny_disable_policy)
            .await
            .expect("store policy");
        fixture
            .iam
            .policy_db_set("admin-parent", UserType::Reg, false, "deny-disable-user")
            .await
            .expect("attach deny-disable policy");

        // 1. Disabling victim with explicit Deny admin:DisableUser must fail with AccessDenied.
        let disable_req = TestRequest::new(
            Method::PUT,
            Uri::from_static("/rustfs/admin/v3/set-user-status?accessKey=victim&status=disabled"),
        )
        .credentials("admin-parent", "parent-user-secret", None)
        .body(Body::empty())
        .build();
        let disable_err = crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
            SetUserStatus {}.call(disable_req, Params::new()).await
        })
        .await
        .expect_err("explicit Deny admin:DisableUser must block status=disabled");
        assert_eq!(disable_err.code(), &S3ErrorCode::AccessDenied);

        // 2. Grant full admin:* to admin-parent so its service account can authorize admin:DisableUser,
        //    then assert the service account CANNOT disable its own parent IAM user.
        let allow_all_policy: rustfs_policy::policy::Policy = serde_json::from_str(
            r#"{
                "Version": "2012-10-17",
                "Statement": [
                    {"Effect": "Allow", "Action": ["admin:*"], "Resource": ["arn:aws:s3:::*"]}
                ]
            }"#,
        )
        .expect("parse allow-all policy");
        fixture
            .iam
            .set_policy("allow-all-admin", allow_all_policy)
            .await
            .expect("store allow-all policy");
        fixture
            .iam
            .policy_db_set("admin-parent", UserType::Reg, false, "allow-all-admin")
            .await
            .expect("attach allow-all policy");

        let sa_self_disable_req = TestRequest::new(
            Method::PUT,
            Uri::from_static("/rustfs/admin/v3/set-user-status?accessKey=admin-parent&status=disabled"),
        )
        .credentials("admin-parent-sa", "admin-parent-sa-secret", None)
        .body(Body::empty())
        .build();
        let sa_err = crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
            SetUserStatus {}.call(sa_self_disable_req, Params::new()).await
        })
        .await
        .expect_err("service account must not disable its own parent IAM user");
        assert_eq!(sa_err.code(), &S3ErrorCode::InvalidArgument);

        // 3. Targeting a nonexistent user must map via iam_error_to_s3_error (not 500 InternalError).
        let missing_req = TestRequest::new(
            Method::PUT,
            Uri::from_static("/rustfs/admin/v3/set-user-status?accessKey=no-such-user&status=disabled"),
        )
        .credentials("status-root", "status-root-secret", None)
        .body(Body::empty())
        .build();
        let missing_err = crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
            SetUserStatus {}.call(missing_req, Params::new()).await
        })
        .await
        .expect_err("nonexistent user must return mapped IAM error");
        assert_ne!(
            missing_err.code(),
            &S3ErrorCode::InternalError,
            "NoSuchUser must be mapped via iam_error_to_s3_error instead of 500 InternalError"
        );
    }

    #[test]
    #[serial_test::serial]
    fn restricted_sts_session_cannot_read_parent_user_info() {
        crate::app::gating_test_env::run_large_stack_test("get-user-info-restricted-sts", || async {
            use crate::admin::operation::test_support::TestRequest;
            use http::StatusCode;
            use rustfs_iam::sys::SESSION_POLICY_NAME;
            use rustfs_policy::auth::get_new_credentials_with_metadata;
            use rustfs_policy::policy::Policy;
            use time::OffsetDateTime;

            let root_cred = rustfs_credentials::get_global_action_cred().unwrap_or_else(|| {
                let _ = rustfs_credentials::init_global_action_credentials(
                    Some("root-getuser-sts".to_owned()),
                    Some("root-secret-getuser-sts".to_owned()),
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
            let user_name = format!("alice-getuser-{suffix}");
            let policy_name = format!("getuser-parent-{suffix}");
            let secret = "alice-getuser-secret-0123456789";
            let bucket_policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket-a/*"]}]}"#;
            iam.set_policy(&policy_name, Policy::parse_config(bucket_policy.as_bytes()).expect("parent policy"))
                .await
                .expect("save parent policy");
            iam.create_user(
                &user_name,
                &AddOrUpdateUserReq {
                    secret_key: secret.to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create parent user");
            iam.policy_db_set(&user_name, UserType::Reg, false, &policy_name)
                .await
                .expect("attach parent policy");
            let parent_cred = iam.get_user(&user_name).await.expect("parent exists").credentials;
            let session_exp = OffsetDateTime::now_utc() + time::Duration::minutes(15);
            let base_claims = HashMap::from([
                ("parent".to_owned(), serde_json::json!(user_name)),
                ("exp".to_owned(), serde_json::json!(session_exp.unix_timestamp())),
            ]);

            let mut unrestricted =
                get_new_credentials_with_metadata(&base_claims, &active_root.secret_key).expect("mint unrestricted sts");
            unrestricted.parent_user = user_name.clone();
            iam.set_temp_user_from_parent(&unrestricted, &parent_cred)
                .await
                .expect("persist unrestricted sts");

            let session_policy_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(bucket_policy.as_bytes());
            let mut restricted_claims = base_claims;
            restricted_claims.insert(SESSION_POLICY_NAME.to_owned(), serde_json::json!(session_policy_b64));
            let mut restricted =
                get_new_credentials_with_metadata(&restricted_claims, &active_root.secret_key).expect("mint restricted sts");
            restricted.parent_user = user_name.clone();
            iam.set_temp_user_from_parent(&restricted, &parent_cred)
                .await
                .expect("persist restricted sts");

            let user_info_uri = format!("/rustfs/admin/v3/user-info?accessKey={user_name}");
            let unrestricted_req = TestRequest::new(Method::GET, user_info_uri.as_str())
                .header("x-amz-security-token", &unrestricted.session_token)
                .credentials(&unrestricted.access_key, &unrestricted.secret_key, Some(&unrestricted.session_token))
                .build();
            let resp = super::GetUserInfo {}
                .call(unrestricted_req, Params::new())
                .await
                .expect("unrestricted self session keeps reading its parent info");
            assert_eq!(resp.into_parts().0, StatusCode::OK);

            let restricted_req = TestRequest::new(Method::GET, user_info_uri.as_str())
                .header("x-amz-security-token", &restricted.session_token)
                .credentials(&restricted.access_key, &restricted.secret_key, Some(&restricted.session_token))
                .build();
            let err = super::GetUserInfo {}
                .call(restricted_req, Params::new())
                .await
                .expect_err("bucket-restricted STS session must not read its parent user info");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        });
    }
}
