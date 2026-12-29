// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Administrator-directed integrity inspection and bounded, recoverable jobs.
//! These routes do not change the MinIO batch-job compatibility endpoints.

use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials, authorize_admin_envelope, authorize_admin_envelope_with_scope,
    validate_admin_request_with_bucket_object,
};
use crate::admin::handlers::recovery_identity;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::integrity as service;
use crate::admin::storage_api::s3::{S3Error, S3ErrorCode, S3Result, error as admin_s3_error};
use crate::admin::utils::{extract_query_params, owned_json_response, read_compatible_admin_body};
use crate::server::ADMIN_PREFIX;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use serde::Deserialize;
use uuid::Uuid;

#[derive(Clone, Copy)]
enum Route {
    Readiness,
    Inventory,
    Create,
    Status,
    Control,
}

struct Handler(Route);

fn permission(route: Route) -> AdminAction {
    match route {
        Route::Readiness => AdminAction::ServerInfoAdminAction,
        Route::Inventory => AdminAction::InspectDataAction,
        Route::Status => AdminAction::DescribeBatchJobAction,
        Route::Create | Route::Control => AdminAction::StartBatchJobAction,
    }
}

pub fn register_integrity_routes(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    for (method, path, handler) in [
        (Method::GET, "/v3/integrity/readiness", &Handler(Route::Readiness)),
        (Method::GET, "/v3/integrity/{bucket}/inventory", &Handler(Route::Inventory)),
        (Method::POST, "/v3/integrity/{bucket}/jobs", &Handler(Route::Create)),
        (Method::GET, "/v3/integrity/{bucket}/jobs/{job_id}", &Handler(Route::Status)),
        (Method::POST, "/v3/integrity/{bucket}/jobs/{job_id}/control", &Handler(Route::Control)),
    ] {
        router.insert(method, &format!("{ADMIN_PREFIX}{path}"), AdminOperation(handler))?;
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ControlRequest {
    operation: Control,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Control {
    Pause,
    Resume,
    Cancel,
}

pub(super) fn map_error(error: service::IntegrityError) -> S3Error {
    match error {
        service::IntegrityError::Invalid(message) => admin_s3_error(S3ErrorCode::InvalidArgument, message),
        service::IntegrityError::Conflict => admin_s3_error(S3ErrorCode::PreconditionFailed, "integrity job or target changed"),
        service::IntegrityError::Busy => {
            admin_s3_error(S3ErrorCode::SlowDown, "an integrity worker is already active; retry resume later")
        }
        service::IntegrityError::NotFound => admin_s3_error(S3ErrorCode::NoSuchKey, "integrity job not found"),
        service::IntegrityError::NotActivated => admin_s3_error(
            S3ErrorCode::InvalidRequest,
            "protected writes must be explicitly activated before migration",
        ),
        service::IntegrityError::UnsupportedBucket => admin_s3_error(
            S3ErrorCode::InvalidRequest,
            "migration requires a plain unversioned bucket without configured automation or retention",
        ),
        _ => admin_s3_error(
            S3ErrorCode::InternalError,
            "integrity operation failed; inspect the durable job before retrying",
        ),
    }
}

#[async_trait::async_trait]
impl Operation for Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if matches!(self.0, Route::Readiness) {
            authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(permission(self.0))]).await?;
            return owned_json_response(StatusCode::OK, &service::readiness());
        }
        let bucket = params
            .get("bucket")
            .ok_or_else(|| admin_s3_error(S3ErrorCode::InvalidArgument, "bucket is required"))?;
        let is_inventory = matches!(self.0, Route::Inventory);
        let query = if is_inventory {
            extract_query_params(req.uri())
        } else {
            Default::default()
        };
        let prefix = query.get("prefix").map_or("", String::as_str);
        let invalid_prefix = crate::storage::ecstore_bucket::utils::has_bad_path_component(prefix);
        let scope = if is_inventory && !invalid_prefix {
            AdminResourceScope::bucket_object(bucket, prefix)
        } else {
            AdminResourceScope::bucket(bucket)
        };
        let credentials =
            authorize_admin_envelope_with_scope(req.envelope(), vec![Action::AdminAction(permission(self.0))], scope).await?;
        let store = object_store_from_envelope(req.envelope())
            .ok_or_else(|| admin_s3_error(S3ErrorCode::InternalError, "object store is not initialized"))?;
        let deployment = store.id;
        if matches!(self.0, Route::Create | Route::Status | Route::Control) {
            recovery_identity::check(req.headers(), req.uri().query(), deployment)?;
        }
        match self.0 {
            Route::Inventory => {
                if query
                    .keys()
                    .any(|key| !["prefix", "key-marker", "version-marker", "limit"].contains(&key.as_str()))
                {
                    return Err(admin_s3_error(S3ErrorCode::InvalidArgument, "unknown inventory parameter"));
                }
                if invalid_prefix {
                    return Err(admin_s3_error(S3ErrorCode::InvalidArgument, "invalid inventory page"));
                }
                let limit = query
                    .get("limit")
                    .map_or(Ok(100), |v| v.parse::<i32>())
                    .map_err(|_| admin_s3_error(S3ErrorCode::InvalidArgument, "invalid limit"))?;
                let page = service::inventory(
                    store,
                    bucket,
                    prefix,
                    query.get("key-marker").cloned(),
                    query.get("version-marker").cloned(),
                    limit,
                )
                .await
                .map_err(map_error)?;
                if !page.items.is_empty() {
                    let input_cred = req
                        .credentials()
                        .ok_or_else(|| admin_s3_error(S3ErrorCode::InvalidRequest, "get cred failed"))?;
                    let (cred, owner) = authenticate_envelope_credentials(input_cred).await?;
                    for item in &page.items {
                        validate_admin_request_with_bucket_object(
                            req.headers(),
                            &cred,
                            owner,
                            true,
                            vec![Action::AdminAction(AdminAction::InspectDataAction)],
                            req.envelope(),
                            AdminResourceScope::bucket_object(bucket, &item.key),
                        )
                        .await?;
                    }
                }
                owned_json_response(StatusCode::OK, &page)
            }
            Route::Create => {
                let body =
                    read_compatible_admin_body(req.take_body(), 128 * 1024, req.uri().path(), &credentials.secret_key).await?;
                let request: service::JobRequest = serde_json::from_slice(&body)
                    .map_err(|_| admin_s3_error(S3ErrorCode::InvalidArgument, "invalid integrity job request"))?;
                let job = service::create_job(store, bucket, request).await.map_err(map_error)?;
                owned_json_response(StatusCode::CREATED, &job).map(|response| recovery_identity::attach(response, deployment))
            }
            Route::Status | Route::Control => {
                let id = params
                    .get("job_id")
                    .and_then(|s| Uuid::parse_str(s).ok())
                    .filter(|id| !id.is_nil())
                    .ok_or_else(|| admin_s3_error(S3ErrorCode::InvalidArgument, "invalid job id"))?;
                let job = if matches!(self.0, Route::Status) {
                    service::get_job(store, bucket, id).await.map_err(map_error)?
                } else {
                    let body =
                        read_compatible_admin_body(req.take_body(), 1024, req.uri().path(), &credentials.secret_key).await?;
                    let request: ControlRequest = serde_json::from_slice(&body)
                        .map_err(|_| admin_s3_error(S3ErrorCode::InvalidArgument, "expected pause, resume or cancel"))?;
                    match request.operation {
                        Control::Resume => service::resume_job(store, bucket, id).await,
                        Control::Pause => service::control_job(store, bucket, id, false).await,
                        Control::Cancel => service::control_job(store, bucket, id, true).await,
                    }
                    .map_err(map_error)?
                };
                owned_json_response(StatusCode::OK, &job).map(|response| recovery_identity::attach(response, deployment))
            }
            Route::Readiness => owned_json_response(StatusCode::OK, &service::readiness()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn integrity_read_permissions_cannot_start_or_resume_payload_writes() {
        assert_eq!(permission(Route::Create), AdminAction::StartBatchJobAction);
        assert_eq!(permission(Route::Control), AdminAction::StartBatchJobAction);
        assert_eq!(permission(Route::Inventory), AdminAction::InspectDataAction);
        assert_eq!(permission(Route::Status), AdminAction::DescribeBatchJobAction);
    }
    #[test]
    fn control_rejects_unknown_fields_and_operations() {
        assert!(serde_json::from_str::<ControlRequest>(r#"{"operation":"resume","force":true}"#).is_err());
        assert!(serde_json::from_str::<ControlRequest>(r#"{"operation":"overwrite"}"#).is_err());
    }

    #[test]
    fn ghsa_6277_integrity_handlers_scope_actions_to_the_request_bucket() {
        let production = include_str!("integrity.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        assert!(production.contains("authorize_admin_envelope_with_scope("));
        assert!(production.contains("AdminResourceScope::bucket_object(bucket, prefix)"));
        assert!(production.contains("AdminResourceScope::bucket(bucket)"));
    }

    #[test]
    fn ghsa_cq6h_integrity_handlers_scope_actions_to_the_request_bucket() {
        let production = include_str!("integrity.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        assert!(production.contains("authorize_admin_envelope_with_scope("));
        assert!(production.contains("AdminResourceScope::bucket(bucket)"));
    }
}

#[cfg(test)]
#[tokio::test]
async fn integrity_routes_reject_unauthenticated_requests_before_storage_access() {
    let mut router = matchit::Router::new();
    router.insert("/{bucket}", ()).expect("test route");
    for route in [
        Route::Readiness,
        Route::Inventory,
        Route::Create,
        Route::Status,
        Route::Control,
    ] {
        let req =
            crate::admin::operation::test_support::TestRequest::new(Method::POST, "/rustfs/admin/v3/integrity/example/jobs")
                .headers(http::HeaderMap::new())
                .extensions(http::Extensions::new())
                .body(rustfs_s3_types::Body::from(String::new()))
                .build();
        let error = Handler(route)
            .call(req, router.at("/example").expect("params").params)
            .await
            .expect_err("credentials required");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some("get cred failed"));
    }
}

#[cfg(all(test, not(feature = "license")))]
mod ghsa_6277_tests {
    use super::*;
    use crate::admin::runtime_sources::AppContext;
    use crate::runtime_sources::with_test_global_app_context;
    use rustfs_iam::store::{Store as _, UserType, object::IAM_CONFIG_PREFIX};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use std::sync::Arc;

    #[tokio::test]
    #[serial_test::serial]
    async fn ghsa_6277_integrity_inventory_denies_restricted_bucket() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("INTEGRITYROOT".to_string()),
            Some("integrityRootSecret123".to_string()),
        );
        let temp = tempfile::tempdir().expect("integrity inventory test root");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp.path())
            .disk_count(1)
            .build()
            .await;
        env.make_bucket("restricted", false).await;
        env.make_bucket("shared", false).await;
        env.put_object_bytes("shared", "public/ok.bin", b"public".to_vec()).await;
        env.put_object_bytes("shared", "secret/blocked.bin", b"secret".to_vec()).await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");
        let user = "integrity-inventory-deny";
        let secret = "integrityInventoryDeny123";
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"],"Resource":["*"]},{"Effect":"Deny","Action":["admin:InspectData"],"Resource":["arn:aws:s3:::restricted/*","arn:aws:s3:::shared/secret/*"]}]}"#,
        )
        .expect("integrity deny policy parses");
        iam.set_policy(user, policy).await.expect("store deny policy");
        iam.create_user(
            user,
            &AddOrUpdateUserReq {
                secret_key: secret.to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create deny user");
        iam.policy_db_set(user, UserType::Reg, false, user)
            .await
            .expect("attach deny policy");
        let context = Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));

        async fn call_inventory(
            router: &matchit::Router<()>,
            user: &str,
            secret: &str,
            uri: &str,
            bucket_path: &str,
        ) -> S3Result<AdminResponse> {
            let request = crate::admin::operation::test_support::TestRequest::new(
                Method::GET,
                uri.parse::<http::Uri>().expect("valid integrity inventory uri"),
            )
            .headers(http::HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(rustfs_s3_types::Body::from(String::new()))
            .credentials(user, secret, None)
            .build();
            let matched = router.at(bucket_path).expect("params");
            if uri.starts_with("/rustfs/admin/v5/") {
                return crate::admin::handlers::integrity_v5::GetBucketIntegrityInventoryV5Handler
                    .call(request, matched.params)
                    .await;
            }
            Handler(Route::Inventory).call(request, matched.params).await
        }

        with_test_global_app_context(context, async {
            let mut router = matchit::Router::new();
            router.insert("/{bucket}", ()).expect("test route");

            for (uri, bucket_path) in [
                ("/rustfs/admin/v3/integrity/restricted/inventory", "/restricted"),
                (
                    "/rustfs/admin/v3/integrity/restricted/inventory?prefix=..%2Fshared%2Fpublic%2F",
                    "/restricted",
                ),
                ("/rustfs/admin/v3/integrity/shared/inventory?prefix=secret%2F", "/shared"),
                ("/rustfs/admin/v3/integrity/shared/inventory?prefix=sec", "/shared"),
                ("/rustfs/admin/v3/integrity/shared/inventory", "/shared"),
                ("/rustfs/admin/v5/buckets/restricted/integrityInventory", "/restricted"),
                ("/rustfs/admin/v5/buckets/shared/integrityInventory?prefix=secret%2F", "/shared"),
                ("/rustfs/admin/v5/buckets/shared/integrityInventory?prefix=sec", "/shared"),
                ("/rustfs/admin/v5/buckets/shared/integrityInventory", "/shared"),
            ] {
                let error = call_inventory(&router, user, secret, uri, bucket_path)
                    .await
                    .expect_err("restricted bucket or prefix inventory must be denied");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied, "{uri}");
            }

            for uri in [
                "/rustfs/admin/v3/integrity/shared/inventory?prefix=public%2F",
                "/rustfs/admin/v5/buckets/shared/integrityInventory?prefix=public%2F",
            ] {
                let response = call_inventory(&router, user, secret, uri, "/shared")
                    .await
                    .expect("allowed prefix inventory must succeed");
                assert_eq!(response.into_parts().0, StatusCode::OK);
            }
        })
        .await;
    }
}
