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

use crate::admin::auth::authorize_admin_envelope;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::server::ADMIN_PREFIX;
use crate::update::current_version_check_snapshot;
use http::header::{CONTENT_TYPE, HeaderValue};
use http::{HeaderMap, StatusCode};
use hyper::Method;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Result, s3_error};
use serde::Serialize;

pub fn register_version_check_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/version-check").as_str(),
        AdminOperation(&GetVersionCheckHandler {}),
    )?;

    Ok(())
}

async fn authorize_version_check_request(req: &AdminRequest) -> S3Result<()> {
    if req.credentials().is_none() {
        return Err(s3_error!(InvalidRequest, "authentication required"));
    }

    authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ServerInfoAdminAction)]).await?;
    Ok(())
}

fn build_json_response<T: Serialize>(status: StatusCode, body: &T, request_id: Option<&HeaderValue>) -> S3Result<AdminResponse> {
    let data = serde_json::to_vec(body).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;
    let mut header = HeaderMap::new();
    header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Some(value) = request_id {
        header.insert("x-request-id", value.clone());
    }
    Ok(AdminResponse::with_headers(status, Body::from(data), header))
}

pub struct GetVersionCheckHandler {}

#[async_trait::async_trait]
impl Operation for GetVersionCheckHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize_version_check_request(&req).await?;
        let snapshot = current_version_check_snapshot();
        build_json_response(StatusCode::OK, &snapshot, req.headers().get("x-request-id"))
    }
}

#[cfg(test)]
mod tests {
    use super::{GetVersionCheckHandler, authorize_version_check_request, build_json_response};
    use crate::admin::operation::Operation;
    use crate::update::VersionCheckSnapshot;
    use http::{HeaderMap, HeaderValue, StatusCode};
    use matchit::Params;
    use rustfs_s3_types::{Body, S3ErrorCode};

    #[tokio::test]
    async fn version_check_rejects_requests_without_credentials() {
        let req = crate::admin::operation::test_support::TestRequest::new(http::Method::GET, "/rustfs/admin/v3/version-check")
            .headers(HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::from(String::new()))
            .build();

        let err = authorize_version_check_request(&req)
            .await
            .expect_err("a request without credentials must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("authentication required"));

        let handler_err = GetVersionCheckHandler {}
            .call(req, Params::default())
            .await
            .expect_err("handler must reject unauthenticated requests");
        assert_eq!(handler_err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(handler_err.message(), Some("authentication required"));
    }

    #[tokio::test]
    async fn version_check_response_serializes_snapshot_and_preserves_request_id() {
        let snapshot = VersionCheckSnapshot {
            current_version: "1.0.6".to_string(),
            latest_version: Some("1.0.7".to_string()),
            update_available: true,
        };
        let req_id = HeaderValue::from_static("req-version-check-1");

        let response = build_json_response(StatusCode::OK, &snapshot, Some(&req_id)).expect("response should build");
        let (status, headers, mut body) = response.into_parts();

        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        assert_eq!(headers.get("x-request-id").and_then(|v| v.to_str().ok()), Some("req-version-check-1"));

        let bytes = body.store_all_limited(4096).await.expect("body reads");
        let decoded: VersionCheckSnapshot = serde_json::from_slice(&bytes).expect("valid JSON");
        assert_eq!(decoded, snapshot);
    }

    #[test]
    fn version_check_handler_requires_server_info_authorization_contract() {
        let src = include_str!("version_check.rs");
        assert!(
            src.contains(
                "authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ServerInfoAdminAction)]).await?;"
            ),
            "version check GET should require ServerInfoAdminAction"
        );
    }
}
