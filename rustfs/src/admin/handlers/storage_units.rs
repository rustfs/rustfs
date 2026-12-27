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

//! Deployment-wide Console storage-unit preference, stored in the shared server config.

mod update_v5;

pub(super) use update_v5::can_update_storage_units;
pub struct UpdateStorageUnitsV5Handler;

use super::supervise_admin_mutation;
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context, authorize_admin_envelope_with_context_and_scope,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{app_context_from_envelope, current_app_context};
use crate::admin::storage_api::config::{
    read_admin_server_config_snapshot, read_optional_admin_server_config, save_admin_server_config_snapshot,
};
use crate::admin::storage_api::runtime::ECStore;
use crate::app::RequestEnvelope;
use crate::error::ApiError;
use crate::runtime_sources::{AppContext, ServerContextSlot};
use crate::storage::StorageError;
use http::header::{CACHE_CONTROL, CONTENT_TYPE};
use http::{HeaderMap, StatusCode};
use hyper::Method;
use matchit::Params;
use rustfs_config::server_config::Config;
use rustfs_config::{CONSOLE_STORAGE_UNITS_MODE, CONSOLE_STORAGE_UNITS_SUB_SYS, DEFAULT_DELIMITER};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const ROUTE: &str = "/rustfs/admin/v3/storage-units";
const SUBSYSTEM: &str = CONSOLE_STORAGE_UNITS_SUB_SYS;
const KEY: &str = CONSOLE_STORAGE_UNITS_MODE;
const MAX_BODY_SIZE: usize = 1024;

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum StorageUnitMode {
    Binary,
    Decimal,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateRequest {
    mode: StorageUnitMode,
}

#[derive(Debug, Serialize)]
struct StorageUnitsResponse {
    mode: StorageUnitMode,
    can_update: bool,
}

pub fn register_storage_units_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(Method::GET, ROUTE, AdminOperation(&GetStorageUnitsHandler {}))?;
    r.insert(Method::PUT, ROUTE, AdminOperation(&UpdateStorageUnitsHandler {}))?;
    Ok(())
}

fn mode_from_config(config: &Config) -> S3Result<StorageUnitMode> {
    let stored = config
        .0
        .get(SUBSYSTEM)
        .and_then(|targets| targets.get(DEFAULT_DELIMITER))
        .and_then(|kvs| kvs.lookup(KEY));
    match stored.as_deref() {
        None => Ok(StorageUnitMode::Binary),
        Some("binary") => Ok(StorageUnitMode::Binary),
        Some("decimal") => Ok(StorageUnitMode::Decimal),
        Some(_) => Err(s3_error!(InternalError, "invalid persisted storage unit mode")),
    }
}

impl StorageUnitMode {
    fn persisted(self) -> &'static str {
        match self {
            Self::Binary => "binary",
            Self::Decimal => "decimal",
        }
    }

    fn v5(self) -> &'static str {
        match self {
            Self::Binary => "BINARY",
            Self::Decimal => "DECIMAL",
        }
    }
}

fn set_mode(config: &mut Config, mode: StorageUnitMode) {
    let value = mode.persisted();
    config
        .0
        .entry(SUBSYSTEM.to_owned())
        .or_default()
        .entry(DEFAULT_DELIMITER.to_owned())
        .or_default()
        .insert(KEY.to_owned(), value.to_owned());
}

fn response(mode: StorageUnitMode, can_update: bool, request_id: Option<&http::HeaderValue>) -> S3Result<AdminResponse> {
    json_response(&StorageUnitsResponse { mode, can_update }, request_id)
}

fn json_response(payload: &impl Serialize, request_id: Option<&http::HeaderValue>) -> S3Result<AdminResponse> {
    let body = serde_json::to_vec(payload).map_err(|_| s3_error!(InternalError, "failed to serialize storage units response"))?;
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        "application/json"
            .parse()
            .map_err(|_| s3_error!(InternalError, "invalid response header"))?,
    );
    headers.insert(
        CACHE_CONTROL,
        "private, no-store"
            .parse()
            .map_err(|_| s3_error!(InternalError, "invalid response header"))?,
    );
    if let Some(id) = request_id {
        headers.insert("x-request-id", id.clone());
    }
    Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), headers))
}

pub struct GetStorageUnitsHandler {}

fn storage_config_error(error: StorageError) -> S3Error {
    ApiError::from(error).into()
}

async fn read_preference(req: &AdminRequest) -> S3Result<(StorageUnitsResponse, Option<String>)> {
    let credentials = req
        .credentials()
        .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;
    let (caller, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
    let can_update = match authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        &caller,
        is_owner,
        vec![Action::AdminAction(AdminAction::ConfigUpdateAdminAction)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await
    {
        Ok(_) => true,
        Err(error) if error.code() == &S3ErrorCode::AccessDenied => false,
        Err(error) => return Err(error),
    };
    let context =
        app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(InternalError, "storage layer not initialized"))?;
    let config = read_optional_admin_server_config(context.object_store())
        .await
        .map_err(storage_config_error)?;
    let (mode, etag) = match config {
        Some(read) => (mode_from_config(&read.config)?, read.generation.map(update_v5::etag)),
        None => (StorageUnitMode::Binary, Some(update_v5::UNCONFIGURED.to_owned())),
    };
    Ok((StorageUnitsResponse { mode, can_update }, etag))
}

#[async_trait::async_trait]
impl Operation for GetStorageUnitsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (preference, _) = read_preference(&req).await?;
        json_response(&preference, req.headers().get("x-request-id"))
    }
}

pub struct GetStorageUnitsV5Handler;

#[async_trait::async_trait]
impl Operation for GetStorageUnitsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument, "storageUnits takes no query parameters"));
        }
        let (StorageUnitsResponse { mode, can_update }, etag) = read_preference(&req).await?;
        let etag = etag.ok_or_else(|| s3_error!(ServiceUnavailable, "configuration generation unavailable"))?;
        json_response(
            &serde_json::json!({"name": "storageUnits", "mode": mode.v5(), "canUpdate": can_update, "etag": etag}),
            req.headers().get("x-request-id"),
        )
    }
}

pub struct UpdateStorageUnitsHandler {}

#[async_trait::async_trait]
impl Operation for UpdateStorageUnitsHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let update = AuthorizedStorageUnitsUpdate::authorize(req.envelope()).await?;
        let body = req.take_body();
        update.apply(body, req.headers().get("x-request-id")).await
    }
}

/// The configuration permission for one PUT, bound to its serving store.
/// There is no constructor without the scoped authorization check.
pub(crate) struct AuthorizedStorageUnitsUpdate {
    caller: [u8; 32],
    context: Arc<AppContext>,
    slot: Option<Arc<ServerContextSlot>>,
}

impl AuthorizedStorageUnitsUpdate {
    pub(crate) async fn authorize(envelope: &RequestEnvelope) -> S3Result<Self> {
        let context = app_context_from_envelope(envelope);
        let credential = authorize_admin_envelope_with_context_and_scope(
            envelope,
            vec![Action::AdminAction(AdminAction::ConfigUpdateAdminAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        let update = Self {
            caller: super::operation_claims_v5::credential_digest(&credential),
            context: context.ok_or_else(|| s3_error!(ServiceUnavailable, "storage layer not initialized"))?,
            slot: envelope.server_context().cloned(),
        };
        update.active_store()?;
        Ok(update)
    }

    fn active_store(&self) -> S3Result<Arc<ECStore>> {
        let active = match &self.slot {
            Some(slot) => slot.installed_app_context(),
            None => current_app_context(),
        };
        match active {
            Some(active) if Arc::ptr_eq(&active, &self.context) => Ok(active.object_store()),
            _ => Err(s3_error!(ServiceUnavailable, "storage context changed during update; retry the request")),
        }
    }

    pub(crate) async fn apply(self, mut body: Body, request_id: Option<&http::HeaderValue>) -> S3Result<AdminResponse> {
        let body = body
            .store_all_limited(MAX_BODY_SIZE)
            .await
            .map_err(|_| s3_error!(InvalidRequest, "storage units request body is too large or unreadable"))?;
        let update: UpdateRequest =
            serde_json::from_slice(&body).map_err(|_| s3_error!(InvalidRequest, "expected JSON with mode binary or decimal"))?;
        let mode = update.mode;
        supervise_admin_mutation("storage units update", async move {
            crate::pool_reload::wait_or_fence_s3_write_during_cutover(self.slot.as_ref())
                .await
                .map_err(|_| s3_error!(ServiceUnavailable, "storage topology update is in progress; retry the request"))?;
            let store = self.active_store()?;
            let snapshot = read_admin_server_config_snapshot(store.clone())
                .await
                .map_err(storage_config_error)?;
            let mut config = snapshot.config.clone();
            set_mode(&mut config, mode);
            self.active_store()?;
            save_admin_server_config_snapshot(store, &config, &snapshot)
                .await
                .map_err(storage_config_error)?;
            Ok(())
        })
        .await?;
        response(mode, true, request_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absent_mode_defaults_to_binary_and_updates_preserve_other_config() {
        let mut config = Config::default();
        config
            .0
            .entry("other".to_owned())
            .or_default()
            .insert("x".to_owned(), Default::default());
        assert_eq!(mode_from_config(&config).expect("absent preference defaults"), StorageUnitMode::Binary);
        set_mode(&mut config, StorageUnitMode::Decimal);
        assert_eq!(mode_from_config(&config).expect("updated preference reads"), StorageUnitMode::Decimal);
        assert!(config.0.get("other").and_then(|targets| targets.get("x")).is_some());
    }

    #[test]
    fn malformed_persisted_mode_fails_closed() {
        let mut config = Config::default();
        set_mode(&mut config, StorageUnitMode::Binary);
        config
            .0
            .get_mut(SUBSYSTEM)
            .expect("preference subsystem exists")
            .get_mut(DEFAULT_DELIMITER)
            .expect("default target exists")
            .insert(KEY.to_owned(), "bogus".to_owned());
        assert!(mode_from_config(&config).is_err());
    }

    #[test]
    fn update_request_rejects_missing_unknown_and_invalid_modes() {
        for invalid in [
            r#"{}"#,
            r#"{"mode":"bogus"}"#,
            r#"{"mode":"Binary"}"#,
            r#"{"mode":"binary","extra":1}"#,
        ] {
            assert!(serde_json::from_str::<UpdateRequest>(invalid).is_err(), "accepted {invalid}");
        }
        for valid in [r#"{"mode":"binary"}"#, r#"{"mode":"decimal"}"#] {
            assert!(serde_json::from_str::<UpdateRequest>(valid).is_ok(), "rejected {valid}");
        }
    }

    #[test]
    fn storage_config_failures_preserve_api_classification() {
        for (error, expected) in [
            (StorageError::StorageFull, S3ErrorCode::ServiceUnavailable),
            (StorageError::ErasureReadQuorum, S3ErrorCode::ServiceUnavailable),
            (StorageError::ErasureWriteQuorum, S3ErrorCode::ServiceUnavailable),
            (
                StorageError::Lock(rustfs_lock::LockError::Timeout {
                    resource: "config transaction".to_owned(),
                    timeout: std::time::Duration::from_millis(10),
                }),
                S3ErrorCode::ServiceUnavailable,
            ),
            (
                StorageError::Lock(rustfs_lock::LockError::Internal {
                    message: "server config transaction lock was lost".to_owned(),
                }),
                S3ErrorCode::ServiceUnavailable,
            ),
            (StorageError::PreconditionFailed, S3ErrorCode::PreconditionFailed),
            (StorageError::other("config decode failed"), S3ErrorCode::InternalError),
        ] {
            assert_eq!(storage_config_error(error).code(), &expected);
        }
    }

    #[tokio::test]
    async fn unauthenticated_read_and_write_are_rejected() {
        for (method, expected) in [
            (Method::GET, S3ErrorCode::AccessDenied),
            (Method::PUT, S3ErrorCode::InvalidRequest),
        ] {
            let req = crate::admin::operation::test_support::TestRequest::new(method.clone(), ROUTE)
                .body(Body::from(r#"{"mode":"decimal"}"#))
                .build();
            let error = match method {
                Method::GET => GetStorageUnitsHandler {}.call(req, Params::new()).await,
                _ => UpdateStorageUnitsHandler {}.call(req, Params::new()).await,
            }
            .expect_err("missing credentials must not reach storage");
            assert_eq!(error.code(), &expected);
        }
    }

    #[test]
    #[serial_test::serial]
    fn storage_units_honor_scoped_status_tokens_and_config_permission() {
        crate::app::gating_test_env::run_large_stack_test("storage-units-auth", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, ServerContextSlot};
            use rustfs_credentials::Credentials;
            use rustfs_iam::store::{Store as _, UserType, object::ObjectStore};
            use rustfs_iam::sys::{IamSys, with_scoped_root_credentials};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::{auth::get_new_credentials_with_metadata, policy::Policy};
            use std::sync::{
                Arc,
                atomic::{AtomicBool, AtomicUsize, Ordering},
            };

            struct TestIam {
                iam: Arc<IamSys<ObjectStore>>,
                ready: AtomicBool,
                handle_uses: AtomicUsize,
            }
            impl IamInterface for TestIam {
                fn handle(&self) -> Arc<IamSys<ObjectStore>> {
                    self.handle_uses.fetch_add(1, Ordering::Relaxed);
                    Arc::clone(&self.iam)
                }
                fn is_ready(&self) -> bool {
                    self.ready.load(Ordering::Relaxed)
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store))
                .await
                .expect("build serving IAM");
            let iam_handle = Arc::new(TestIam {
                iam: Arc::clone(&iam),
                ready: AtomicBool::new(true),
                handle_uses: AtomicUsize::new(0),
            });
            let context = Arc::new(AppContext::new(store.clone(), iam_handle.clone(), Arc::new(TestKms)));
            let root = Credentials {
                access_key: "storage-test-serving-root".to_owned(),
                secret_key: "storage-test-serving-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            };
            assert!(context.publish_action_credentials(root.clone()));
            let slot = ServerContextSlot::new();
            assert!(slot.install(context));
            let peer_slot = ServerContextSlot::new();
            let peer = Arc::new(AppContext::new(store, iam_handle.clone(), Arc::new(TestKms)));
            assert!(peer.publish_action_credentials(root.clone()));
            assert!(peer_slot.install(peer));

            const DISABLED: &str = "storage-test-disabled";
            const VIEWER: &str = "storage-test-viewer";
            const EDITOR: &str = "storage-test-editor";
            const USER_SECRET: &str = "storage-test-user-secret";
            for (key, status) in [
                (DISABLED, AccountStatus::Disabled),
                (VIEWER, AccountStatus::Enabled),
                (EDITOR, AccountStatus::Enabled),
            ] {
                iam.create_user(
                    key,
                    &AddOrUpdateUserReq {
                        secret_key: USER_SECRET.to_owned(),
                        policy: None,
                        status,
                    },
                )
                .await
                .expect("create scoped IAM user");
            }
            iam.set_policy(
                "storage-test-config-update",
                Policy::parse_config(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:ConfigUpdate"}]}"#,
                )
                .expect("parse config policy"),
            )
            .await
            .expect("write policy");
            iam.policy_db_set(EDITOR, UserType::Reg, false, "storage-test-config-update")
                .await
                .expect("attach config policy");

            let mut sts = get_new_credentials_with_metadata(
                &std::collections::HashMap::from([
                    ("parent".to_owned(), serde_json::json!(VIEWER)),
                    (
                        "exp".to_owned(),
                        serde_json::json!((time::OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp()),
                    ),
                ]),
                &root.secret_key,
            )
            .expect("create synthetic STS session");
            sts.parent_user = VIEWER.to_owned();
            let parent = iam.get_user(VIEWER).await.expect("read the STS parent");
            iam.set_temp_user_from_parent(&sts, &parent.credentials)
                .await
                .expect("issue a session bound to the parent's IAM generation");

            let get = |key: &str, secret: &str, token: Option<&str>| {
                TestRequest::new(Method::GET, ROUTE)
                    .extension(slot.clone())
                    .credentials(key, secret, token)
                    .build()
            };
            let v5 = |key: &str, secret: &str, token: Option<&str>| {
                TestRequest::new(Method::GET, "/rustfs/admin/v5/storageUnits")
                    .extension(slot.clone())
                    .credentials(key, secret, token)
                    .build()
            };
            let put = |key: &str, secret: &str, token: Option<&str>, body: &'static str| {
                TestRequest::new(Method::PUT, ROUTE)
                    .extension(slot.clone())
                    .credentials(key, secret, token)
                    .body(body)
                    .build()
            };
            let colliding_root = |key: &str| Credentials {
                access_key: key.to_owned(),
                secret_key: "storage-test-other-instance-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            };
            // Model entry from another instance's IAM root scope without changing process globals.
            for (key, secret, token, expected) in [
                (DISABLED, USER_SECRET, None, S3ErrorCode::InvalidAccessKeyId),
                (&sts.access_key, &sts.secret_key, None, S3ErrorCode::InvalidRequest),
                (
                    &sts.access_key,
                    &sts.secret_key,
                    Some("invalid-test-session-token"),
                    S3ErrorCode::InvalidRequest,
                ),
            ] {
                let request = get(key, secret, token);
                // Assert the credential check on its own: a second authorization check
                // inside GET must not mask a loss of scope in initial authentication.
                let error = with_scoped_root_credentials(
                    Some(colliding_root(key)),
                    authenticate_envelope_credentials_with_context(
                        request.credentials().expect("credentials"),
                        request.envelope(),
                    ),
                )
                .await
                .expect_err("the serving instance must validate the credential");
                assert_eq!(error.code(), &expected);
                let error = with_scoped_root_credentials(
                    Some(colliding_root(key)),
                    GetStorageUnitsHandler {}.call(request, Params::new()),
                )
                .await
                .expect_err("GET must reject invalid credentials before returning a setting");
                assert_eq!(error.code(), &expected);
                let error = with_scoped_root_credentials(
                    Some(colliding_root(key)),
                    GetStorageUnitsV5Handler.call(v5(key, secret, token), Params::new()),
                )
                .await
                .expect_err("v5 GET must reject invalid credentials");
                assert_eq!(error.code(), &expected);
                let error = with_scoped_root_credentials(
                    Some(colliding_root(key)),
                    UpdateStorageUnitsHandler {}.call(put(key, secret, token, r#"{"mode":"decimal"}"#), Params::new()),
                )
                .await
                .expect_err("PUT must reject invalid credentials before trying to update a setting");
                assert_eq!(error.code(), &expected);
            }

            let mut original_etag = None;
            for (key, secret, token, can_update) in [
                (VIEWER, USER_SECRET, None, false),
                (EDITOR, USER_SECRET, None, true),
                (&sts.access_key, &sts.secret_key, Some(sts.session_token.as_str()), false),
            ] {
                let previous_handle_uses = iam_handle.handle_uses.load(Ordering::Relaxed);
                let response = with_scoped_root_credentials(
                    Some(colliding_root(key)),
                    GetStorageUnitsHandler {}.call(get(key, secret, token), Params::new()),
                )
                .await
                .expect("enabled callers may read the storage units");
                assert_eq!(
                    iam_handle.handle_uses.load(Ordering::Relaxed) - previous_handle_uses,
                    2,
                    "resolve a non-root caller once, then evaluate policy once"
                );
                let (status, _, mut body) = response.into_parts();
                assert_eq!(status, StatusCode::OK);
                let payload: serde_json::Value =
                    serde_json::from_slice(&body.store_all_limited(1024).await.expect("read storage response"))
                        .expect("valid JSON");
                assert_eq!(payload["can_update"], can_update);
                assert_eq!(payload["mode"], "binary");

                let (status, headers, mut body) = with_scoped_root_credentials(
                    Some(colliding_root(key)),
                    GetStorageUnitsV5Handler.call(v5(key, secret, token), Params::new()),
                )
                .await
                .expect("v5 uses the same serving instance and permissions")
                .into_parts();
                assert_eq!(status, StatusCode::OK);
                assert_eq!(headers[CACHE_CONTROL], "private, no-store");
                let payload: serde_json::Value = serde_json::from_slice(&body.store_all_limited(1024).await.unwrap()).unwrap();
                let etag = original_etag.get_or_insert_with(|| payload["etag"].as_str().unwrap().to_owned());
                assert!(etag.starts_with('"') && etag.ends_with('"'));
                assert_eq!(
                    payload,
                    serde_json::json!({"name":"storageUnits", "mode":"BINARY", "canUpdate":can_update, "etag":etag})
                );
            }

            for (key, expected) in [(VIEWER, S3ErrorCode::AccessDenied), (EDITOR, S3ErrorCode::InvalidRequest)] {
                let error = UpdateStorageUnitsHandler {}
                    .call(put(key, USER_SECRET, None, "not JSON"), Params::new())
                    .await
                    .expect_err("invalid write");
                assert_eq!(error.code(), &expected, "configuration authorization runs before parsing");
            }

            let updated = UpdateStorageUnitsHandler {}
                .call(put(EDITOR, USER_SECRET, None, r#"{"mode":"decimal"}"#), Params::new())
                .await
                .expect("an authorized editor can persist the preference");
            assert_eq!(updated.into_parts().0, StatusCode::OK);
            let peer_request = TestRequest::new(Method::GET, ROUTE)
                .extension(peer_slot)
                .credentials(VIEWER, USER_SECRET, None)
                .build();
            let (status, _, mut body) = GetStorageUnitsHandler {}
                .call(peer_request, Params::new())
                .await
                .expect("another serving context reads the shared configuration")
                .into_parts();
            assert_eq!(status, StatusCode::OK);
            let payload: serde_json::Value = serde_json::from_slice(&body.store_all_limited(1024).await.unwrap()).unwrap();
            assert_eq!(payload, serde_json::json!({ "mode": "decimal", "can_update": false }));

            let (_, _, mut body) = GetStorageUnitsV5Handler
                .call(v5(VIEWER, USER_SECRET, None), Params::new())
                .await
                .expect("read the legacy update through v5")
                .into_parts();
            let payload: serde_json::Value = serde_json::from_slice(&body.store_all_limited(1024).await.unwrap()).unwrap();
            assert_eq!(payload["mode"], "DECIMAL");
            assert_ne!(payload["etag"].as_str(), original_etag.as_deref());
            assert_eq!(payload["canUpdate"], false);

            // A v5 mutation must observe the generation produced by the v3
            // writer. Two callers replaying one authorization share a commit.
            let current = payload["etag"].as_str().unwrap();
            let patch = |key: &str, mode: &str, etag: &str, id: uuid::Uuid| {
                let uri = format!("/rustfs/admin/v5/storageUnits?updateMask=mode&requestId={id}");
                TestRequest::new(Method::PATCH, uri.as_str())
                    .extension(slot.clone())
                    .credentials(key, USER_SECRET, None)
                    .header("content-type", "application/json")
                    .body(serde_json::to_vec(&serde_json::json!({"name":"storageUnits","mode":mode,"etag":etag})).unwrap())
                    .build()
            };
            let id = uuid::Uuid::new_v4();
            let apply = |key: &str, mode: &str, expected: &str| {
                UpdateStorageUnitsV5Handler.call(patch(key, mode, expected, id), Params::new())
            };
            let denied = apply(VIEWER, "BINARY", current).await.unwrap_err();
            assert_eq!(denied.code(), &S3ErrorCode::AccessDenied);
            let stale = apply(EDITOR, "BINARY", original_etag.as_deref().unwrap()).await.unwrap_err();
            assert_eq!(stale.code().as_str(), "EtagMismatch");
            let (first, second) = tokio::join!(apply(EDITOR, "BINARY", current), apply(EDITOR, "BINARY", current));
            let mut committed = None;
            for response in [first, second] {
                let (status, headers, mut body) = response.expect("commit or replay").into_parts();
                assert_eq!(status, StatusCode::OK);
                assert_eq!(headers[CACHE_CONTROL], "private, no-store");
                let row: serde_json::Value = serde_json::from_slice(&body.store_all_limited(1024).await.unwrap()).unwrap();
                assert_eq!(row["mode"], "BINARY");
                assert_eq!(row["canUpdate"], true);
                assert_ne!(row["etag"], current);
                assert_eq!(&*committed.get_or_insert_with(|| row.clone()), &row);
            }
            let reused = apply(EDITOR, "DECIMAL", current).await.unwrap_err();
            assert_eq!(reused.code().as_str(), "RequestIdReused");
            let (_, _, mut body) = GetStorageUnitsV5Handler
                .call(v5(EDITOR, USER_SECRET, None), Params::new())
                .await
                .unwrap()
                .into_parts();
            let after: serde_json::Value = serde_json::from_slice(&body.store_all_limited(1024).await.unwrap()).unwrap();
            assert_eq!(Some(&after), committed.as_ref());
            let unchanged = patch(EDITOR, "BINARY", after["etag"].as_str().unwrap(), uuid::Uuid::new_v4());
            let (_, _, mut body) = UpdateStorageUnitsV5Handler
                .call(unchanged, Params::new())
                .await
                .unwrap()
                .into_parts();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body.store_all_limited(1024).await.unwrap()).unwrap(),
                after
            );
            UpdateStorageUnitsHandler {}
                .call(put(EDITOR, USER_SECRET, None, r#"{"mode":"decimal"}"#), Params::new())
                .await
                .unwrap();
            let (_, _, mut body) = apply(EDITOR, "BINARY", current).await.unwrap().into_parts();
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&body.store_all_limited(1024).await.unwrap()).unwrap(),
                after
            );
            let (_, _, mut body) = GetStorageUnitsV5Handler
                .call(v5(EDITOR, USER_SECRET, None), Params::new())
                .await
                .unwrap()
                .into_parts();
            let latest: serde_json::Value = serde_json::from_slice(&body.store_all_limited(1024).await.unwrap()).unwrap();
            assert_eq!(latest["mode"], "DECIMAL");
            assert_ne!(latest["etag"], current);
            assert_ne!(latest["etag"], after["etag"]);
            iam.policy_db_set(EDITOR, UserType::Reg, false, "readonly").await.unwrap();
            assert_eq!(apply(EDITOR, "BINARY", current).await.unwrap_err().code(), &S3ErrorCode::AccessDenied);

            // The root credential can authenticate while IAM policy evaluation is unready.
            iam_handle.ready.store(false, Ordering::Relaxed);
            let error = GetStorageUnitsHandler {}
                .call(get(&root.access_key, &root.secret_key, None), Params::new())
                .await
                .expect_err("an IAM failure must not become a successful read-only response");
            assert_eq!(error.code(), &S3ErrorCode::InternalError);

            let error = UpdateStorageUnitsHandler {}
                .call(put(&root.access_key, &root.secret_key, None, r#"{"mode":"decimal"}"#), Params::new())
                .await
                .expect_err("an IAM failure must not become a configuration denial");
            assert_eq!(error.code(), &S3ErrorCode::InternalError);
        });
    }

    #[tokio::test]
    async fn wire_response_contains_only_mode_and_write_capability_and_is_not_cacheable() {
        let response = response(StorageUnitMode::Decimal, false, None).expect("serialize preference response");
        let (status, headers, mut body) = response.into_parts();
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            headers.get(CACHE_CONTROL).and_then(|value| value.to_str().ok()),
            Some("private, no-store")
        );
        let data = body.store_all_limited(1024).await.expect("read response body");
        let value: serde_json::Value = serde_json::from_slice(&data).expect("parse response body");
        assert_eq!(value, serde_json::json!({ "mode": "decimal", "can_update": false }));
    }
}
