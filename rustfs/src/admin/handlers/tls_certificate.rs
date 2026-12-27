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

use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::{
    auth::{AdminResourceScope, authorize_admin_envelope, authorize_admin_envelope_with_context_and_scope},
    router::{AdminOperation, S3Router},
    runtime_sources::{app_context_from_envelope, current_app_context},
    storage_api::s3::{S3Error, S3ErrorCode, S3Result},
    utils::owned_json_response,
};
use crate::server::{
    ADMIN_PREFIX,
    tls_publish::{self, PublishError, PublishRequest},
};
use futures::future::BoxFuture;
use http::{HeaderMap, HeaderValue, StatusCode};
use hyper::Method;
use matchit::Params;
use rustfs_policy::policy::{action::Action, action::AdminAction};
use rustfs_s3_types::{Body, s3_error};
use serde_json::{Value, json};
use std::sync::Arc;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

pub(in crate::admin) mod publish_v5;

pub fn register_tls_certificate_routes(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    router.insert(
        Method::GET,
        &format!("{ADMIN_PREFIX}/v3/tls/certificate-state"),
        AdminOperation(&CertificateStateHandler),
    )?;
    router.insert(
        Method::POST,
        &format!("{ADMIN_PREFIX}/v3/tls/certificate"),
        AdminOperation(&PublishCertificateHandler),
    )?;
    Ok(())
}

pub struct CertificateStateHandler;
pub(super) struct GetTlsCertificateV5Handler;
pub struct PublishCertificateHandler;

fn require_native_tls(req: &AdminRequest) -> S3Result<()> {
    if !req.envelope().native_tls_transport().is_some_and(|native_tls| native_tls) {
        return Err(S3Error::with_message(
            S3ErrorCode::AccessDenied,
            "certificate management requires TLS on the RustFS listener",
        ));
    }
    Ok(())
}

fn authorize_certificate_request(req: &AdminRequest, action: AdminAction) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        if req.credentials().is_none() {
            return Err(S3Error::with_message(
                S3ErrorCode::AccessDenied,
                "certificate management requires credentials",
            ));
        }
        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)]).await?;
        require_native_tls(req)
    })
}

fn tls_path() -> S3Result<String> {
    crate::server::tls_material::active_server_tls_path()
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidRequest, "certificate publication is not configured"))
}

fn publication_error(error: PublishError) -> S3Error {
    let (code, status) = match error {
        PublishError::Conflict => (S3ErrorCode::InvalidRequest, StatusCode::CONFLICT),
        PublishError::Disabled => (S3ErrorCode::InvalidRequest, StatusCode::SERVICE_UNAVAILABLE),
        PublishError::Invalid => (S3ErrorCode::InvalidRequest, StatusCode::BAD_REQUEST),
        PublishError::Storage | PublishError::Busy => (S3ErrorCode::InternalError, StatusCode::SERVICE_UNAVAILABLE),
    };
    let mut result = S3Error::with_message(code, error.to_string());
    result.set_status_code(status);
    result
}

fn json_response(value: &impl serde::Serialize) -> S3Result<AdminResponse> {
    let bytes = serde_json::to_vec(value)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "certificate status serialization failed"))?;
    let mut headers = HeaderMap::new();
    headers.insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(http::header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(bytes), headers))
}

#[async_trait::async_trait]
impl Operation for CertificateStateHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize_certificate_request(&req, AdminAction::TLSCertificateStatusAdminAction).await?;
        json_response(&tls_publish::certificate_state(tls_path()?).await.map_err(publication_error)?)
    }
}

#[async_trait::async_trait]
impl Operation for GetTlsCertificateV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if !req.body_is_known_empty() || req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument));
        }
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::TLSCertificateStatusAdminAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        require_native_tls(&req)?;
        // The active TLS publication belongs to this process, not to an
        // independently installed request context.
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let active = || current_app_context().is_some_and(|current| Arc::ptr_eq(&current, &app));
        if req.envelope().server_context().is_none() || !active() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let path = tls_path().map_err(|_| s3_error!(ServiceUnavailable))?;
        let state = tls_publish::certificate_state(path)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        if !active() {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(StatusCode::OK, &certificate_view(&state)?)
    }
}

fn certificate_view(state: &tls_publish::CertificateState) -> S3Result<Value> {
    // An issued generation may still be waiting for the listener to reload it.
    if state.observed_certificate_fingerprint.as_deref() != Some(state.certificate_fingerprint.as_str()) {
        return Err(s3_error!(ServiceUnavailable));
    }
    let expires = OffsetDateTime::from_unix_timestamp(state.not_after_unix)
        .map_err(|_| s3_error!(ServiceUnavailable))?
        .format(&Rfc3339)
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    Ok(json!({
        "name": "tlsCertificate",
        "fingerprint": state.certificate_fingerprint,
        "expireTime": expires,
        "revision": state.target_revision,
    }))
}

#[async_trait::async_trait]
impl Operation for PublishCertificateHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize_certificate_request(&req, AdminAction::TLSCertificatePublishAdminAction).await?;
        let body = req.take_body().store_all_limited(128 * 1024).await.map_err(|_| {
            S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                "certificate publication body exceeds the limit or is unreadable",
            )
        })?;
        let request: PublishRequest = serde_json::from_slice(&body)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidRequest, "invalid certificate publication JSON"))?;
        json_response(&tls_publish::publish(tls_path()?, request).await.map_err(publication_error)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use crate::shared_types::NativeTlsTransport;

    fn request_builder(method: Method) -> TestRequest {
        TestRequest::new(method, "/rustfs/admin/v3/tls/certificate")
    }

    fn request(method: Method) -> AdminRequest {
        request_builder(method).build()
    }

    #[tokio::test]
    async fn certificate_handlers_reject_missing_credentials() {
        assert_eq!(
            CertificateStateHandler
                .call(request(Method::GET), Params::new())
                .await
                .expect_err("unauthenticated GET")
                .code(),
            &S3ErrorCode::AccessDenied
        );
        assert_eq!(
            PublishCertificateHandler
                .call(request(Method::POST), Params::new())
                .await
                .expect_err("unauthenticated POST")
                .code(),
            &S3ErrorCode::AccessDenied
        );
    }

    #[test]
    fn v5_certificate_state_reports_only_the_observed_leaf_and_matching_revision() {
        let fingerprint = "ce".repeat(32);
        let mut state = tls_publish::CertificateState {
            schema_version: tls_publish::SCHEMA,
            resource_id: tls_publish::RESOURCE,
            target_revision: "revision-a".to_string(),
            certificate_fingerprint: fingerprint.clone(),
            not_after_unix: 1_735_689_600,
            last_issuance_id: Some(uuid::Uuid::new_v4()),
            observed_certificate_fingerprint: Some(fingerprint.clone()),
        };
        assert_eq!(
            certificate_view(&state).unwrap(),
            json!({"name":"tlsCertificate","fingerprint":fingerprint,"expireTime":"2025-01-01T00:00:00Z","revision":"revision-a"})
        );
        for observed in [None, Some("ab".repeat(32))] {
            state.observed_certificate_fingerprint = observed;
            assert_eq!(certificate_view(&state).unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
        }
        state.observed_certificate_fingerprint = Some(fingerprint);
        state.not_after_unix = i64::MAX;
        assert!(certificate_view(&state).is_err());
    }

    #[test]
    fn forwarded_protocol_never_authorizes_private_key_upload() {
        let forwarded = || request_builder(Method::POST).header("x-forwarded-proto", "https");
        assert!(require_native_tls(&forwarded().build()).is_err());
        assert!(require_native_tls(&forwarded().extension(NativeTlsTransport(false)).build()).is_err());
        assert!(require_native_tls(&forwarded().extension(NativeTlsTransport(true)).build()).is_ok());
    }

    #[test]
    fn unknown_json_fields_are_rejected_without_echoing_material() {
        let error = serde_json::from_str::<PublishRequest>(
            r#"{"schema_version":"x","resource_id":"x","expected_target_revision":"x","issuance_id":"00000000-0000-0000-0000-000000000001","certificate_pem":"cert","private_key_pem":"secret","extra":true}"#,
        );
        assert!(error.is_err());
    }
}
