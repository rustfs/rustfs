// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Signed console login. The caller proves possession by signing the management
//! request. Neither a long-term secret nor a target endpoint is a JSON field.

use super::admin_v5::read_json_body;
use super::sts::{ASSUME_ROLE_VERSION, AssumeRoleRequest, issue_parent_session};
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_madmin::account::ERR_MFA_REQUIRED;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::json;

pub(super) struct CreateConsoleSession;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Login {
    duration_seconds: u32,
    #[serde(default)]
    challenge: String,
    #[serde(default)]
    code: String,
}

#[async_trait::async_trait]
impl Operation for CreateConsoleSession {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let login: Login = read_json_body(&mut req).await?;
        let caller = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        if caller.session_token().is_some_and(|token| !token.is_empty()) {
            // An existing temporary identity can only use its remaining lifetime.
            // Never exchange it for a fresh session or echo the submitted token.
            let (active, _) = authenticate_envelope_credentials_with_context(caller, req.envelope()).await?;
            if !active.is_temp()
                || !caller.secret_key_matches(&active.secret_key)
                || !login.code.is_empty()
                || !login.challenge.is_empty()
            {
                return Err(s3_error!(AccessDenied));
            }
            return owned_json_response(
                StatusCode::OK,
                &json!({
                    "state": "CURRENT",
                    "expiresAt": active.expiration.ok_or_else(|| s3_error!(AccessDenied))?.unix_timestamp(),
                }),
            );
        }
        let input = AssumeRoleRequest {
            version: ASSUME_ROLE_VERSION.into(),
            duration_seconds: usize::try_from(login.duration_seconds).map_err(|_| s3_error!(InvalidRequest))?,
            serial_number: login.challenge,
            token_code: login.code,
            ..Default::default()
        };
        let session = match issue_parent_session(&req, input).await {
            Ok(session) => session,
            Err(err)
                if err.code() == &S3ErrorCode::AccessDenied && err.message().is_some_and(|m| m.starts_with(ERR_MFA_REQUIRED)) =>
            {
                return owned_json_response(StatusCode::OK, &json!({"state":"MFA_REQUIRED"}));
            }
            Err(err) => return Err(err),
        };
        owned_json_response(
            StatusCode::OK,
            &json!({
                "state": "AUTHENTICATED",
                "accessKeyId": session.access_key,
                "secretAccessKey": session.secret_key,
                "sessionToken": session.session_token,
                "expiresAt": session.expiration.ok_or_else(|| s3_error!(InternalError))?.unix_timestamp(),
            }),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use proptest::prelude::*;

    proptest! {
        #[test]
        fn console_login_requires_a_bounded_integer_and_disallows_duplicate_fields(seconds in any::<i64>()) {
            let value=json!({"durationSeconds":seconds});
            prop_assert_eq!(serde_json::from_value::<Login>(value).is_ok(), u32::try_from(seconds).is_ok());
            let duplicate=format!(r#"{{"durationSeconds":900,"durationSeconds":{seconds}}}"#);
            prop_assert!(serde_json::from_str::<Login>(&duplicate).is_err());
        }
    }

    #[test]
    fn login_has_no_credential_or_endpoint_override() {
        let input: Login = serde_json::from_str(r#"{"durationSeconds":900,"challenge":"example","code":"123456"}"#).unwrap();
        assert_eq!(input.duration_seconds, 900);
        assert_eq!(input.code, "123456");
        for field in ["accessKey", "secretKey", "endpoint", "action", "policy", "sessionToken"] {
            assert!(serde_json::from_value::<Login>(json!({"durationSeconds":900,field:"x"})).is_err());
        }
        assert!(serde_json::from_str::<Login>(r#"{"durationSeconds":1,"durationSeconds":2}"#).is_err());
    }
}
