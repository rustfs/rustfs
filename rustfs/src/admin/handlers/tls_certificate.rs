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
    auth::authorize_admin_envelope,
    router::{AdminOperation, S3Router},
    storage_api::s3::{S3Error, S3ErrorCode, S3Result},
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
use rustfs_s3_types::Body;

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
