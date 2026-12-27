// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Administrative reset targets another local user. The caller's own MFA
//! stays on the proof-checked account path.

use super::{DirectoryRequest, mutations::write_error};
use crate::admin::handlers::account_audit::{
    AccountAuditContext, AccountAuditFailure, AccountAuditOperation, AccountAuditRecord, emit as emit_audit,
};
use crate::admin::handlers::admin_v5::{can_write_local_settings, read_limited_json_body, valid_etag};
use crate::admin::handlers::bucket_settings_v5::authenticate_settings_request;
use crate::admin::handlers::groups_v5::standalone_write;
use crate::admin::handlers::iam_directory_v5::user_action_id;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::service::caller_identity::CallerIdentity;
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_iam::mfa::store::EnrollmentRevision;
use rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub(in crate::admin::handlers) struct ResetUserMfaV5Handler;

pub(super) fn etag(deployment: Uuid, id: &str, user: [u8; 16], mfa: EnrollmentRevision) -> String {
    let mut digest = Sha256::new();
    digest.update(b"users/mfa/");
    digest.update(deployment.as_bytes());
    digest.update(user);
    match mfa {
        EnrollmentRevision::Absent => digest.update([0]),
        EnrollmentRevision::Stored(revision) => {
            digest.update([1]);
            digest.update(revision);
        }
    }
    digest.update(id.as_bytes());
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ResetRequest {
    etag: String,
    reason: String,
}

impl ResetRequest {
    fn checked(self) -> S3Result<String> {
        if !valid_etag(&self.etag)
            || self.reason.trim().is_empty()
            || self.reason.len() > 512
            || self.reason.chars().any(char::is_control)
        {
            return Err(s3_error!(InvalidArgument));
        }
        // The free-form reason is neither a log field nor a response field.
        Ok(self.etag)
    }
}

#[async_trait::async_trait]
impl Operation for ResetUserMfaV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(InvalidRequest));
        }
        let store = authenticate_settings_request(&mut req).await?;
        let id = user_action_id(req.uri().path(), ":resetMfa")?;
        let audit = AccountAuditContext::from_envelope(req.envelope());
        let caller = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;
        let actor = caller.access_key;
        let kind = caller.identity_type;
        let operation = AccountAuditOperation::AdminResetUserMfa;
        let denied = |_: &rustfs_s3_types::S3Error| {
            emit_audit(
                &audit,
                AccountAuditRecord::failure(operation, &id, kind, AccountAuditFailure::AccessDenied)
                    .with_session_access_key(Some(&actor)),
            );
        };
        let action = AdminAction::EnableUserAdminAction;
        DirectoryRequest::resolve(&req)
            .await?
            .require(action, None)
            .await
            .inspect_err(denied)?;
        let expected = read_limited_json_body::<ResetRequest>(&mut req, 16 * 1024).await?.checked()?;
        if !can_write_local_settings(&store) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let guards = standalone_write(store.clone()).await?;
        let current = authenticate_settings_request(&mut req).await?;
        if !Arc::ptr_eq(&store, &current) || !can_write_local_settings(&store) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let directory = DirectoryRequest::resolve(&req).await?;
        directory.require(action, None).await.inspect_err(denied)?;
        if directory.disabled("GetUserMfa") || directory.disabled("ResetUserMfa") {
            return Err(s3_error!(ServiceUnavailable));
        }
        let context = directory.context()?;
        let root = context
            .action_credentials()
            .get()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if id == root.access_key || id == SITE_REPLICATOR_SERVICE_ACCOUNT || directory.is_current_user(&id) {
            return Err(s3_error!(AccessDenied)).inspect_err(denied);
        }
        let iam = context.iam().handle();
        tokio::spawn(async move {
            let _guards = guards;
            let result = iam
                .reset_user_mfa_if_revision(&id, |user, mfa| etag(store.id, &id, user, mfa) == expected)
                .await;
            let record = match &result {
                Ok(()) => AccountAuditRecord::success(operation, &id, kind),
                Err(_) => AccountAuditRecord::failure(operation, &id, kind, AccountAuditFailure::Internal),
            };
            emit_audit(&audit, record.with_session_access_key(Some(&actor)));
            result.map_err(write_error)?;
            owned_json_response(StatusCode::OK, &serde_json::json!({}))
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
    }
}

#[cfg(test)]
mod tests;
