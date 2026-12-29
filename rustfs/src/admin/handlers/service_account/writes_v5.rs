// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Single-node service-account changes. Only Issue has a secret in its
//! response. Rotation and issuance never accept a replay identifier.

mod input;
#[cfg(test)]
mod tests;

use super::{
    Action, AdminAction, AdminRequest, AdminResponse, Args, HashMap, Method, OffsetDateTime, Operation, Params, S3Error,
    S3ErrorCode, S3Result, SVC_TARGET_USER, StatusCode, StoredCredentials, add_service_account_parent_within_scope,
    get_condition_values_with_client_info, non_admin_may_access_owned_service_account,
    session_bounded_caller_escapes_through_update, set_service_account_duration_condition,
    update_service_account_parent_within_scope,
};
use crate::admin::handlers::{
    admin_v5::{
        can_write_local_settings, etag_mismatch, json_headers, read_json_body_with_validated_query, read_limited_json_body,
        valid_etag,
    },
    bucket_settings_v5::{authenticate_settings_request, present_request_id},
    groups_v5::{batch, standalone_write},
    iam_directory_v5::{DirectoryRequest, confirm_iam_change, service_action_id},
    mutation_receipt_v5::{Admission, Request},
    pagination_v5::parse_query,
    service_accounts_v5::{Summary, service_etag},
};
use crate::admin::runtime_sources::AppContext;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::app::express_usecase::revoke_express_principal_cluster_wide;
use input::{Body, Change, Input, Parsed, Rotate, Update};
use rustfs_iam::{
    error::Error as IamError,
    store::object::ObjectStore,
    sys::{IamSys, ServiceAccountSummary, with_scoped_root_credentials},
};
use rustfs_policy::auth::is_secret_key_valid;
use rustfs_s3_types::s3_error;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use zeroize::Zeroizing;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::admin::handlers) enum ServiceAccountWriteV5Handler {
    Create,
    Issue,
    Update,
    RotateSecret,
    Delete,
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}
fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}
fn denied() -> S3Error {
    s3_error!(AccessDenied)
}

fn write_error(error: IamError) -> S3Error {
    match error {
        IamError::UserRevisionMismatch => etag_mismatch(),
        IamError::IAMActionNotAllowed => denied(),
        IamError::NoSuchServiceAccount(_) | IamError::NoSuchUser(_) => s3_error!(NoSuchResource),
        IamError::InvalidArgument
        | IamError::InvalidAccessKeyLength
        | IamError::InvalidSecretKeyLength
        | IamError::PolicyTooLarge => invalid(),
        IamError::AccessKeyAlreadyExists => {
            let mut error = S3Error::new(S3ErrorCode::Custom("ServiceAccountAlreadyExists".into()));
            error.set_status_code(StatusCode::CONFLICT);
            error
        }
        _ => unavailable(),
    }
}

const MAX_BYTES: usize = 64 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateQuery {
    update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteQuery {
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

async fn create_request(req: &mut AdminRequest) -> S3Result<Parsed> {
    let query: CreateQuery = parse_query(req.uri().query())?;
    let body = read_json_body_with_validated_query(req, MAX_BYTES).await?;
    Ok(Parsed {
        request_id: query.request_id,
        body: Body::Create(body, false),
    })
}

async fn issue_request(req: &mut AdminRequest) -> S3Result<Parsed> {
    Ok(Parsed {
        request_id: None,
        body: Body::Create(read_limited_json_body(req, MAX_BYTES).await?, true),
    })
}

async fn update_request(req: &mut AdminRequest) -> S3Result<Parsed> {
    let query: UpdateQuery = parse_query(req.uri().query())?;
    let id = service_action_id(req.uri().path(), "")?;
    let body: Update = read_json_body_with_validated_query(req, MAX_BYTES).await?;
    body.validate(&id, &query.update_mask)?;
    Ok(Parsed {
        request_id: query.request_id,
        body: Body::Update(body),
    })
}

async fn rotation_request(req: &mut AdminRequest) -> S3Result<Parsed> {
    let id = service_action_id(req.uri().path(), ":rotateSecret")?;
    let body: Rotate = read_limited_json_body(req, 16 * 1024).await?;
    if !valid_etag(&body.etag) || !is_secret_key_valid(&body.new_secret_key) {
        return Err(invalid());
    }
    Ok(Parsed {
        request_id: None,
        body: Body::Rotate(id, body),
    })
}

fn delete_request(req: &AdminRequest) -> S3Result<Parsed> {
    let query: DeleteQuery = parse_query(req.uri().query())?;
    let id = service_action_id(req.uri().path(), "")?;
    if req.method() != Method::DELETE || !req.body_is_known_empty() || !valid_etag(&query.etag) {
        return Err(invalid());
    }
    Ok(Parsed {
        request_id: query.request_id,
        body: Body::Delete(id, query.etag),
    })
}

// The exact target and duration are also needed when re-authorizing a completed
// request after the account has been deleted or replaced. Never save secrets,
// session tokens, policy contents or the response to an issuance.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    parent: String,
    #[serde(with = "time::serde::rfc3339::option")]
    expiration: Option<OffsetDateTime>,
    account: Option<Account>,
}

#[derive(Serialize, Deserialize)]
struct Account {
    #[serde(flatten)]
    summary: Summary,
    etag: String,
}

impl Receipt {
    fn response(&self, issued: Option<&str>) -> S3Result<AdminResponse> {
        match (&self.account, issued) {
            (Some(account), Some(secret)) => {
                #[derive(Serialize)]
                #[serde(rename_all = "camelCase")]
                struct IssuedAccount<'a> {
                    service_account: &'a Account,
                    secret_key: &'a str,
                }
                let (status, mut headers, body) = owned_json_response(
                    StatusCode::OK,
                    &IssuedAccount {
                        service_account: account,
                        secret_key: secret,
                    },
                )?
                .into_parts();
                json_headers(&mut headers);
                Ok(AdminResponse::with_headers(status, body, headers))
            }
            (Some(account), None) => owned_json_response(StatusCode::OK, account),
            (None, None) => owned_json_response(StatusCode::OK, &json!({})),
            (None, Some(_)) => Err(unavailable()),
        }
    }
}

struct Authority {
    action: AdminAction,
    iam: Arc<IamSys<ObjectStore>>,
    caller: StoredCredentials,
    root: StoredCredentials,
    owner: bool,
    self_service: bool,
    conditions: HashMap<String, Vec<String>>,
}

impl Authority {
    async fn authorize(&self, input: &Input, parent: Option<&str>, expiration: Option<OffsetDateTime>) -> S3Result<()> {
        let cred = &self.caller;
        // Only direct root may short-circuit OPA via `Args::is_owner`.
        // Unrestricted derived root credentials keep `self.owner` for the
        // root-parent scope checks and retain builtin access when OPA is disabled.
        let policy_owner = self.owner && cred.session_token.is_empty() && !cred.is_service_account();
        let mut conditions = self.conditions.clone();
        match &input.change {
            Change::Create { parent, opts, .. } => {
                set_service_account_duration_condition(&mut conditions, opts.expiration, OffsetDateTime::now_utc());
                conditions.retain(|key, _| !key.eq_ignore_ascii_case(SVC_TARGET_USER));
                conditions.insert(SVC_TARGET_USER.into(), vec![parent.clone()]);
                if parent != &cred.access_key && parent != &cred.parent_user {
                    return self
                        .iam
                        .authorize_delegated_account(parent, cred, &conditions, policy_owner)
                        .await
                        .map_err(write_error);
                }
                if !add_service_account_parent_within_scope(&self.root.access_key, parent, &cred.access_key, parent, self.owner) {
                    return Err(denied());
                }
            }
            Change::Update(update) => {
                let effective = update.new_expiration.or(expiration).filter(|end| end.unix_timestamp() != 0);
                set_service_account_duration_condition(&mut conditions, effective, OffsetDateTime::now_utc());
                if !self.owner && session_bounded_caller_escapes_through_update(cred, &input.id, update) {
                    return Err(denied());
                }
            }
            Change::Delete => {}
        };
        let mut args = Args {
            account: &cred.access_key,
            groups: &cred.groups,
            action: Action::AdminAction(self.action),
            bucket: "",
            conditions: &conditions,
            is_owner: policy_owner,
            object: "",
            claims: cred.claims_or_empty(),
            deny_only: false,
        };
        let prepared = self.iam.prepare_auth(&args).await;
        if !self.iam.eval_prepared(&prepared, &args).await {
            if !matches!(input.change, Change::Delete) || !self.self_service {
                return Err(denied());
            }
            args.deny_only = true;
            if !non_admin_may_access_owned_service_account(cred, parent, self.iam.eval_prepared(&prepared, &args).await) {
                return Err(denied());
            }
        }
        if matches!(input.change, Change::Update(_))
            && let Some(parent) = parent
            && !update_service_account_parent_within_scope(&self.root.access_key, cred, parent, self.owner)
        {
            return Err(denied());
        }
        Ok(())
    }

    async fn replay(&self, input: &Input, value: Value) -> S3Result<AdminResponse> {
        let receipt: Receipt = serde_json::from_value(value).map_err(|_| unavailable())?;
        self.authorize(input, Some(&receipt.parent), receipt.expiration).await?;
        receipt.response(None)
    }

    async fn execute(&self, app: &AppContext, store: Arc<ECStore>, input: Input, request: Request) -> S3Result<AdminResponse> {
        let create_parent = match &input.change {
            Change::Create { parent, .. } => Some(parent.as_str()),
            _ => None,
        };
        let locked = self
            .iam
            .lock_service_account(&input.id, &self.caller, create_parent)
            .await
            .map_err(write_error)?;
        // A same-ID request queued behind the first must replay even if the
        // old etag is now stale or its target has since been removed.
        if let Some(value) = request.lookup(&store).await? {
            return self.replay(&input, value).await;
        }
        let snapshot = if create_parent.is_some() {
            None
        } else {
            locked.current(&self.root).map_err(write_error)?
        };
        let parent = snapshot.as_ref().map(|account| account.parent_user.as_str());
        self.authorize(&input, parent, snapshot.as_ref().and_then(|account| account.expiration))
            .await?;
        let condition = |generation| {
            input
                .etag
                .as_ref()
                .is_some_and(|tag| service_etag(store.id, &input.id, generation) == *tag)
        };
        let (edit, issued) = match &input.change {
            Change::Create { opts, issue, .. } => {
                let secret = issue.then(|| Zeroizing::new(opts.secret_key.clone()));
                (locked.create(opts.clone()).await.map_err(write_error)?, secret)
            }
            Change::Update(update) => (locked.change(Some(input::options(update)?), condition).map_err(write_error)?, None),
            Change::Delete => (locked.change(None, condition).map_err(write_error)?, None),
        };
        let permit = match request.begin(&store).await? {
            Admission::Replay(value) => return self.replay(&input, value).await,
            Admission::Fresh(value) => value,
        };
        let mut changed = false;
        let committed = confirm_iam_change(
            edit.commit_tracked(&mut changed).await.map_err(write_error),
            changed && create_parent.is_none(),
            revoke_express_principal_cluster_wide(Some(app), [input.id.as_str()]),
        )
        .await?;
        let receipt = match committed {
            Some((mut summary, generation)) => {
                let etag = service_etag(store.id, &summary.access_key, generation);
                let expiration = summary.expiration;
                let parent = summary.parent_user.clone();
                // An update grant need not imply ListServiceAccounts. Optional
                // labels are returned only if supplied by this operation.
                input.project(&mut summary);
                Receipt {
                    parent,
                    expiration,
                    account: Some(Account {
                        summary: summary.try_into()?,
                        etag,
                    }),
                }
            }
            None => Receipt {
                parent: parent.ok_or_else(unavailable)?.to_owned(),
                expiration: None,
                account: None,
            },
        };
        if input.request_id.is_some() {
            permit
                .finish(&serde_json::to_value(&receipt).map_err(|_| unavailable())?)
                .await?;
        }
        receipt.response(issued.as_deref().map(String::as_str))
    }
}

#[async_trait::async_trait]
impl Operation for ServiceAccountWriteV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let (method, action, parsed) = match self {
            Self::Create => (
                "CreateServiceAccount",
                AdminAction::CreateServiceAccountAdminAction,
                create_request(&mut req).await?,
            ),
            Self::Issue => (
                "IssueServiceAccount",
                AdminAction::CreateServiceAccountAdminAction,
                issue_request(&mut req).await?,
            ),
            Self::Update => (
                "UpdateServiceAccount",
                AdminAction::UpdateServiceAccountAdminAction,
                update_request(&mut req).await?,
            ),
            Self::RotateSecret => (
                "RotateServiceAccountSecret",
                AdminAction::UpdateServiceAccountAdminAction,
                rotation_request(&mut req).await?,
            ),
            Self::Delete => (
                "DeleteServiceAccount",
                AdminAction::RemoveServiceAccountAdminAction,
                delete_request(&req)?,
            ),
        };
        if !can_write_local_settings(&store) {
            return Err(unavailable());
        }
        let guards = standalone_write(store.clone()).await?;
        let current = authenticate_settings_request(&mut req).await?;
        if !Arc::ptr_eq(&store, &current) || !can_write_local_settings(&store) {
            return Err(unavailable());
        }
        let directory = DirectoryRequest::resolve(&req).await?;
        let context = directory.shared_context()?;
        if directory.disabled(method) || (!matches!(parsed.body, Body::Create(..)) && directory.disabled("GetServiceAccount")) {
            return Err(unavailable());
        }
        let root = context.action_credentials().get().ok_or_else(unavailable)?;
        let caller = directory.caller().credentials.clone();
        // Keep the legacy root-parent branch for an unrestricted session. A
        // session boundary must always pass the full policy evaluation.
        let owner = directory.caller().is_owner && !super::claims_have_policy_boundary(caller.claims_or_empty());
        let input = parsed.resolve(&root, &caller)?;
        let actor = if input.request_id.is_some() {
            Some(batch::owner(&req).await?)
        } else {
            None
        };
        let request = Request::for_owner(&req, method, input.request_id.as_deref(), &input.binding, || actor.ok_or_else(denied))?;
        let conditions = get_condition_values_with_client_info(
            req.headers(),
            &caller,
            None,
            None,
            req.policy_source_addr(),
            req.client_info(),
        );
        let authority = Authority {
            action,
            iam: context.iam().handle(),
            caller,
            owner,
            conditions,
            root: root.clone(),
            self_service: directory.service_account_self_target().is_some(),
        };
        tokio::spawn(async move {
            let _guards = guards;
            with_scoped_root_credentials(Some(root), authority.execute(&context, store, input, request)).await
        })
        .await
        .map_err(|_| unavailable())?
    }
}
