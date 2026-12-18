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
use futures::future::BoxFuture;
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

fn authorize_version_check_request(req: &AdminRequest) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ServerInfoAdminAction)]).await?;
        Ok(())
    })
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
    #[serial_test::serial]
    fn version_check_handler_enforces_server_info_authorization() {
        crate::app::gating_test_env::run_large_stack_test("version-check-authz", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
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
            struct RestoreAppContext(Option<Arc<AppContext>>);
            impl Drop for RestoreAppContext {
                fn drop(&mut self) {
                    if let Some(previous) = self.0.take() {
                        publish_test_app_context(previous);
                    }
                }
            }

            let _restore = RestoreAppContext(crate::runtime_sources::current_app_context());
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let secret = "version-check-secret-1234";

            for (user, policy_name, document) in [
                (
                    "version-check-non-admin",
                    "s3-only",
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::example"]}]}"#.as_slice(),
                ),
                (
                    "version-check-other-admin",
                    "list-users-only",
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:ListUsers"]}]}"#.as_slice(),
                ),
                (
                    "version-check-server-info",
                    "server-info-only",
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:ServerInfo"]}]}"#.as_slice(),
                ),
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
                .expect("create test user");
                iam.set_policy(policy_name, Policy::parse_config(document).expect("parse policy"))
                    .await
                    .expect("save policy");
                iam.policy_db_set(user, UserType::Reg, false, policy_name)
                    .await
                    .expect("attach policy");
            }

            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "version-check-root".to_owned(),
                secret_key: "version-check-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            for denied_user in ["version-check-non-admin", "version-check-other-admin"] {
                let req = TestRequest::new(http::Method::GET, "/rustfs/admin/v3/version-check")
                    .credentials(denied_user, secret, None)
                    .body(Body::from(String::new()))
                    .build();
                let err = GetVersionCheckHandler {}
                    .call(req, Params::default())
                    .await
                    .expect_err("caller without admin:ServerInfo must be denied");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            }

            let allowed_req = TestRequest::new(http::Method::GET, "/rustfs/admin/v3/version-check")
                .credentials("version-check-server-info", secret, None)
                .header("x-request-id", "req-version-check-authz")
                .body(Body::from(String::new()))
                .build();
            let response = GetVersionCheckHandler {}
                .call(allowed_req, Params::default())
                .await
                .expect("caller with admin:ServerInfo must succeed");
            let (status, headers, mut body) = response.into_parts();
            assert_eq!(status, StatusCode::OK);
            assert_eq!(
                headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                Some("application/json")
            );
            assert_eq!(headers.get("x-request-id").and_then(|v| v.to_str().ok()), Some("req-version-check-authz"));
            let bytes = body.store_all_limited(4096).await.expect("body reads");
            let decoded: VersionCheckSnapshot = serde_json::from_slice(&bytes).expect("valid JSON");
            assert!(!decoded.current_version.is_empty());
        });
    }
}
