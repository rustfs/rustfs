// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Only the registered route chooses a wire format. Both versions share the
//! caller checks, second-factor verification, mutations and audit records.

use crate::admin::operation::AdminResponse;
use crate::admin::storage_api::s3::S3Result;
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use rustfs_madmin::account::{
    ChangePasswordRequest, MfaCodeRequest, MfaDisableRequest, MfaEnrollResponse, RecoveryCodesResponse,
};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

pub(super) const LIMIT: usize = 16 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ChangePassword {
    current_secret_key: String,
    new_secret_key: String,
}

impl From<ChangePassword> for ChangePasswordRequest {
    fn from(body: ChangePassword) -> Self {
        Self {
            current_secret_key: body.current_secret_key,
            new_secret_key: body.new_secret_key,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FirstEnrollment {}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct FactorProof {
    current_secret_key: String,
    code: String,
}

impl From<FactorProof> for MfaDisableRequest {
    fn from(body: FactorProof) -> Self {
        Self {
            current_secret_key: body.current_secret_key,
            code: body.code,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Code {
    code: String,
}

impl From<Code> for MfaCodeRequest {
    fn from(body: Code) -> Self {
        Self { code: body.code }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Enrollment {
    secret_base32: String,
    otpauth_uri: String,
    qr_svg: String,
    qr_utf8: String,
    algorithm: String,
    digits: u8,
    period_seconds: u32,
    #[serde(with = "time::serde::rfc3339")]
    expire_time: OffsetDateTime,
}

pub(super) fn enrollment(value: MfaEnrollResponse) -> S3Result<AdminResponse> {
    owned_json_response(
        StatusCode::OK,
        &Enrollment {
            secret_base32: value.secret_base32,
            otpauth_uri: value.otpauth_uri,
            qr_svg: value.qr_svg,
            qr_utf8: value.qr_utf8,
            algorithm: value.algorithm,
            digits: value.digits,
            period_seconds: value.period_seconds,
            expire_time: value.expires_at,
        },
    )
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct RecoveryCodes {
    recovery_codes: Vec<String>,
    #[serde(with = "time::serde::rfc3339")]
    generate_time: OffsetDateTime,
}

pub(super) fn recovery(value: RecoveryCodesResponse) -> S3Result<AdminResponse> {
    owned_json_response(
        StatusCode::OK,
        &RecoveryCodes {
            recovery_codes: value.recovery_codes,
            generate_time: value.generated_at,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::handlers::admin_v5::read_limited_json_body;
    use crate::admin::operation::{AdminRequest, test_support::TestRequest};
    use http::Method;
    use proptest::prelude::*;

    fn request(body: &str, query: &str) -> AdminRequest {
        let path = format!("/rustfs/admin/v5/account/mfa:activate{query}");
        TestRequest::new(Method::POST, &path)
            .header("content-type", "application/json")
            .body(body.to_owned())
            .build()
    }

    #[tokio::test]
    async fn account_proofs_use_only_the_signed_named_fields_within_the_wire_limit() {
        let mut input = String::from(r#"{"code":"123456"}"#);
        input.push_str(&" ".repeat(LIMIT - input.len()));
        assert!(read_limited_json_body::<Code>(&mut request(&input, ""), LIMIT).await.is_ok());
        input.push(' ');
        assert!(read_limited_json_body::<Code>(&mut request(&input, ""), LIMIT).await.is_err());
        assert!(
            read_limited_json_body::<Code>(&mut request(r#"{"code":"123456"}"#, "?requestId=unused"), LIMIT)
                .await
                .is_err()
        );
        for invalid in [
            r#"["123456"]"#,
            r#"{"code":null}"#,
            r#"{"code":"a","code":"b"}"#,
            r#"{"code":"a","extra":true}"#,
        ] {
            assert!(
                read_limited_json_body::<Code>(&mut request(invalid, ""), LIMIT)
                    .await
                    .is_err()
            );
        }
        let both = r#"{"code":"123456","currentSecretKey":"fixture"}"#;
        assert!(
            read_limited_json_body::<FactorProof>(&mut request(both, ""), LIMIT)
                .await
                .is_ok()
        );
        assert!(
            read_limited_json_body::<FirstEnrollment>(&mut request(both, ""), LIMIT)
                .await
                .is_err()
        );
        assert!(
            read_limited_json_body::<FactorProof>(&mut request("{}", ""), LIMIT)
                .await
                .is_err()
        );
        assert!(
            read_limited_json_body::<FirstEnrollment>(&mut request("{}", ""), LIMIT)
                .await
                .is_ok()
        );
        assert!(
            read_limited_json_body::<ChangePassword>(
                &mut request(r#"{"current_secret_key":"a","new_secret_key":"b"}"#, ""),
                LIMIT
            )
            .await
            .is_err()
        );
    }

    proptest! {
        #[test]
        fn account_proof_shapes_do_not_accept_extra_fields(name in "[a-zA-Z_]{1,24}", raw in prop::collection::vec(any::<u8>(),0..128)) {
            let extra = serde_json::json!({(name.clone()):raw});
            prop_assert!(serde_json::from_value::<FirstEnrollment>(extra.clone()).is_err());
            prop_assert!(serde_json::from_value::<ChangePassword>(extra.clone()).is_err());
            prop_assert!(serde_json::from_value::<FactorProof>(extra.clone()).is_err());
            prop_assert!(serde_json::from_value::<Code>(extra).is_err());
            let duplicate = format!(r#"{{"code":"123456","{name}":"123456"}}"#);
            prop_assert!(serde_json::from_str::<Code>(&duplicate).is_err());
        }
    }
}
