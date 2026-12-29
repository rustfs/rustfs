// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{AppContext, ServerContextSlot, app_context_from_envelope, current_region};
use crate::admin::storage_api::bucket::{
    metadata_sys::{
        HourlyLifecycleConfiguration, HourlyLifecycleUpdate, MAX_HOURLY_LIFECYCLE_CONFIG_BYTES, replace_hourly_lifecycle_config,
    },
    utils::check_valid_bucket_name_strict,
};
use crate::admin::storage_api::runtime::ECStore;
use crate::app::bucket_usecase::publish_hourly_lifecycle_update;
use crate::auth::{AuthType, get_request_auth_type_with_query, reject_unsigned_headers_matching};
use crate::error::ApiError;
use crate::storage::authorization::{
    authorize_bucket_config_mutation, authorize_bucket_request, bucket_config_mutation_incarnation,
};
use crate::storage::req_info::ReqInfo;
use futures::future::{BoxFuture, join_all};
use http::header::{CACHE_CONTROL, CONTENT_TYPE, ETAG, IF_MATCH};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::crypto::is_sha256_checksum;
use uuid::Uuid;

const CONTENT_SHA256: &str = "x-amz-content-sha256";
pub(crate) const HOURLY_LIFECYCLE_PATH: &str = "/rustfs/admin/v4/buckets/{bucket}/lifecycle/hourly";

pub(crate) fn register(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    router.insert(Method::GET, HOURLY_LIFECYCLE_PATH, AdminOperation(&GetHourlyLifecycle))?;
    router.insert(Method::PUT, HOURLY_LIFECYCLE_PATH, AdminOperation(&PutHourlyLifecycle))
}

struct GetHourlyLifecycle;

#[async_trait::async_trait]
impl Operation for GetHourlyLifecycle {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params
            .get("bucket")
            .ok_or_else(|| s3_error!(InvalidRequest, "bucket is required"))?;
        let incarnation = authorize(&mut req, bucket, S3Action::GetBucketLifecycleAction).await?;
        let context =
            app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(InternalError, "object store is unavailable"))?;
        let store = context.object_store();
        let metadata = store.instance_bucket_metadata_sys().await.map_err(ApiError::from)?;
        config_response(
            &metadata
                .read_hourly_lifecycle_config(bucket, incarnation)
                .await
                .map_err(ApiError::from)?,
        )
    }
}

struct PutHourlyLifecycle;

#[async_trait::async_trait]
impl Operation for PutHourlyLifecycle {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params
            .get("bucket")
            .ok_or_else(|| s3_error!(InvalidRequest, "bucket is required"))?;
        let incarnation = authorize(&mut req, bucket, S3Action::PutBucketLifecycleAction).await?;
        let context =
            app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(InternalError, "object store is unavailable"))?;
        let store = context.object_store();
        let revision = conditional_update_revision(req.headers(), req.uri().query())?;
        let request_context = req.request_context().cloned();
        let body = req
            .take_body()
            .store_all_limited(MAX_HOURLY_LIFECYCLE_CONFIG_BYTES)
            .await
            .map_err(|_| s3_error!(InvalidRequest, "invalid or oversized hourly lifecycle configuration"))?;
        let update = parse_update(&body)?;
        let topology_generation = store.topology_generation();
        let server = req
            .envelope()
            .server_context()
            .ok_or_else(|| s3_error!(InternalError, "server context is unavailable"))?;
        require_hourly_lifecycle_support(&context, &store, server).await?;
        let config = replace_hourly_lifecycle_config(&store, bucket, incarnation, revision, topology_generation, update)
            .await
            .map_err(ApiError::from)?;
        publish_hourly_lifecycle_update(bucket.to_owned(), store, context, request_context, &config).await;
        config_response(&config)
    }
}

fn authorize<'a>(req: &'a mut AdminRequest, bucket: &'a str, action: S3Action) -> BoxFuture<'a, S3Result<Uuid>> {
    Box::pin(async move {
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        crate::admin::runtime_sources::license_check(req.envelope()).map_err(|err| match err.kind() {
            std::io::ErrorKind::PermissionDenied => s3_error!(AccessDenied, "{err}"),
            _ => s3_error!(InternalError, "License validation failed"),
        })?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        let server = req
            .envelope()
            .server_context()
            .cloned()
            .ok_or_else(|| s3_error!(InternalError, "server context is unavailable"))?;
        let action = Action::S3Action(action);
        // Capturing an incarnation may upgrade legacy bucket metadata. Authorize
        // first, then repeat the decision with the bucket incarnation bound.
        authorize_bucket_request(req.envelope_mut(), bucket, action).await?;
        authorize_bucket_config_mutation(&server, req.envelope_mut(), bucket, action).await?;
        bucket_config_mutation_incarnation(req.envelope(), bucket)?
            .ok_or_else(|| s3_error!(InternalError, "bucket incarnation is unavailable"))
    })
}

fn conditional_update_revision(headers: &HeaderMap, query: Option<&str>) -> S3Result<Uuid> {
    if !matches!(
        get_request_auth_type_with_query(headers, query),
        AuthType::Signed | AuthType::SignedV4a | AuthType::Presigned | AuthType::PresignedV4a
    ) {
        return Err(s3_error!(AccessDenied, "hourly lifecycle updates require SigV4"));
    }
    let revision = parse_if_match(headers)?;
    let mut digests = headers.get_all(CONTENT_SHA256).iter();
    let has_exact_digest = digests
        .next()
        .and_then(|value| value.to_str().ok())
        .is_some_and(is_sha256_checksum);
    if !has_exact_digest || digests.next().is_some() {
        return Err(s3_error!(InvalidRequest, "hourly lifecycle updates require one payload SHA-256 digest"));
    }

    // The gateway validates the buffered bytes against the declared digest.
    // Header SigV4 binds the digest in the canonical payload field. RustFS
    // presigning uses UNSIGNED-PAYLOAD there, so it must cover the digest header.
    reject_unsigned_headers_matching(headers, query, |name| name == IF_MATCH.as_str() || name == CONTENT_SHA256)?;
    Ok(revision)
}

fn parse_if_match(headers: &HeaderMap) -> S3Result<Uuid> {
    let mut values = headers.get_all(IF_MATCH).iter();
    let revision = values
        .next()
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix('"'))
        .and_then(|value| value.strip_suffix('"'))
        .and_then(|value| Uuid::parse_str(value).ok())
        .filter(|value| !value.is_nil())
        .filter(|_| values.next().is_none())
        .ok_or_else(|| s3_error!(InvalidRequest, "If-Match must contain one hourly lifecycle revision"))?;
    Ok(revision)
}

fn parse_update(data: &[u8]) -> S3Result<HourlyLifecycleUpdate> {
    let update: HourlyLifecycleUpdate =
        serde_json::from_slice(data).map_err(|_| s3_error!(InvalidRequest, "invalid hourly lifecycle configuration"))?;
    update.validate().map_err(|err| s3_error!(InvalidArgument, "{}", err))?;
    Ok(update)
}

fn config_response(config: &HourlyLifecycleConfiguration) -> S3Result<AdminResponse> {
    let json = serde_json::to_vec(config).map_err(|_| s3_error!(InternalError, "failed to serialize hourly lifecycle rules"))?;
    let etag = HeaderValue::from_str(&format!("\"{}\"", config.revision))
        .map_err(|_| s3_error!(InternalError, "invalid hourly lifecycle revision"))?;
    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(ETAG, etag);
    Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(json), headers))
}

fn fleet_unavailable() -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::Custom("HourlyLifecycleUnavailable".into()),
        "All nodes in this site must support hourly lifecycle rules",
    );
    error.set_status_code(StatusCode::CONFLICT);
    error
}

pub(super) fn require_hourly_lifecycle_support<'a>(
    context: &'a AppContext,
    store: &'a ECStore,
    server: &'a ServerContextSlot,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let endpoints = store.instance_endpoints().ok_or_else(fleet_unavailable)?;
        let remote_nodes: Vec<_> = endpoints.get_nodes().into_iter().filter(|node| !node.is_local).collect();
        if remote_nodes.is_empty() {
            return Ok(());
        }
        let fingerprint = server.heal_topology_fingerprint().get().ok_or_else(fleet_unavailable)?;
        let notification = context.notification_system().handle().ok_or_else(fleet_unavailable)?;
        let clients = remote_nodes
            .iter()
            .map(|node| {
                notification
                    .peer_client_for_grid_host(&node.grid_host)
                    .ok_or_else(fleet_unavailable)
            })
            .collect::<S3Result<Vec<_>>>()?;
        let probes = clients.into_iter().map(|peer| {
            let fingerprint = fingerprint.clone();
            async move { peer.probe_hourly_lifecycle(fingerprint).await }
        });
        if join_all(probes).await.into_iter().any(|probe| probe.is_err()) {
            return Err(fleet_unavailable());
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use proptest::prelude::*;

    #[tokio::test]
    async fn hourly_lifecycle_requires_authentication_for_reads_and_writes() {
        for method in [Method::GET, Method::PUT] {
            let request = TestRequest::new(method.clone(), "/rustfs/admin/v4/buckets/cache/lifecycle/hourly").build();
            let mut params = matchit::Router::new();
            params.insert(HOURLY_LIFECYCLE_PATH, ()).expect("route");
            let matched = params
                .at("/rustfs/admin/v4/buckets/cache/lifecycle/hourly")
                .expect("bucket path");
            let result = match method {
                Method::GET => GetHourlyLifecycle.call(request, matched.params).await,
                _ => PutHourlyLifecycle.call(request, matched.params).await,
            };
            let error = result.expect_err("unsigned request");
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
        }
    }

    #[test]
    fn hourly_lifecycle_if_match_requires_a_single_strong_revision() {
        let revision = Uuid::new_v4();
        let valid = HeaderValue::from_str(&format!("\"{revision}\"")).expect("revision header");
        let mut headers = HeaderMap::new();
        assert!(parse_if_match(&headers).is_err());
        headers.insert(IF_MATCH, valid.clone());
        assert_eq!(parse_if_match(&headers).expect("valid etag"), revision);
        headers.append(IF_MATCH, valid);
        assert!(parse_if_match(&headers).is_err());
        headers.insert(IF_MATCH, HeaderValue::from_static("*"));
        assert!(parse_if_match(&headers).is_err());
    }

    #[test]
    fn hourly_lifecycle_blocks_unsigned_preconditions_and_sigv2() {
        let revision = Uuid::new_v4();
        let mut headers =
            HeaderMap::from_iter([(IF_MATCH, HeaderValue::from_str(&format!("\"{revision}\"")).expect("revision header"))]);
        let auth = |signed_headers| {
            HeaderValue::from_str(&format!(
                "AWS4-HMAC-SHA256 Credential=access/20260101/us-east-1/s3/aws4_request, SignedHeaders={signed_headers}, Signature={}",
                "a".repeat(64)
            ))
            .expect("test authorization")
        };
        headers.insert(http::header::AUTHORIZATION, HeaderValue::from_static("AWS access:signature"));
        assert_eq!(
            conditional_update_revision(&headers, None).expect_err("SigV2").code(),
            &S3ErrorCode::AccessDenied
        );
        let digest = HeaderValue::from_str(&"a".repeat(64)).expect("exact digest");
        headers.insert(CONTENT_SHA256, digest.clone());
        headers.insert(http::header::AUTHORIZATION, auth("host;x-amz-date"));
        assert_eq!(
            conditional_update_revision(&headers, None)
                .expect_err("unsigned precondition")
                .code(),
            &S3ErrorCode::AccessDenied
        );
        headers.insert(http::header::AUTHORIZATION, auth("host;if-match;x-amz-date"));
        assert_eq!(conditional_update_revision(&headers, None).expect("signed precondition"), revision);
        headers.insert(CONTENT_SHA256, HeaderValue::from_static("UNSIGNED-PAYLOAD"));
        assert_eq!(
            conditional_update_revision(&headers, None)
                .expect_err("unsigned payload")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
        headers.insert(CONTENT_SHA256, digest.clone());
        headers.append(CONTENT_SHA256, digest.clone());
        assert_eq!(
            conditional_update_revision(&headers, None)
                .expect_err("duplicate digest")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
        headers.insert(CONTENT_SHA256, digest);
        headers.remove(http::header::AUTHORIZATION);
        let query = |signed_headers| {
            format!(
                "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=access%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-SignedHeaders={signed_headers}&X-Amz-Signature={}",
                "a".repeat(64)
            )
        };
        assert_eq!(
            conditional_update_revision(&headers, Some(&query("host%3Bif-match")))
                .expect_err("presign cannot leave the digest header exposed")
                .code(),
            &S3ErrorCode::AccessDenied
        );
        assert_eq!(
            conditional_update_revision(&headers, Some(&query("host%3Bif-match%3Bx-amz-content-sha256")))
                .expect("presign bound to both headers"),
            revision
        );
    }

    #[test]
    fn hourly_lifecycle_body_accepts_cache_prefix_rule() {
        let update =
            parse_update(br#"{"version":1,"rules":[{"id":"cache","status":"Enabled","hours":6,"filter":{"prefix":"cache/"}}]}"#)
                .expect("valid hourly lifecycle document");
        assert_eq!(update.rules.len(), 1);
        assert_eq!(update.rules[0].hours, 6);
    }

    proptest! {
        #[test]
        fn hourly_lifecycle_body_rejects_fields_outside_the_contract(field in "[a-z]{2,12}") {
            prop_assume!(field != "version" && field != "rules");
            let json = format!(r#"{{"version":1,"rules":[],"{field}":null}}"#);
            prop_assert!(parse_update(json.as_bytes()).is_err());
        }

        #[test]
        fn hourly_lifecycle_decoder_handles_malformed_and_boundary_input(data in proptest::collection::vec(any::<u8>(), 0..256)) {
            if let Ok(update) = parse_update(&data) {
                prop_assert!(update.validate().is_ok());
            }
        }
    }
}
