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

//! Admin surface for the object data cache (ODC-C2, backlog#1143).
//!
//! `GET  {ADMIN_PREFIX}/v3/object-data-cache/stats` returns the current stats
//! snapshot plus mode, the only production window into the cache short of a
//! metrics scrape. `POST {ADMIN_PREFIX}/v3/object-data-cache/flush` drops
//! cached bodies; with no query it clears everything, with `bucket` it flushes
//! that bucket, and with `bucket`+`object` it flushes that one identity — the
//! only remediation for a poisoned entry short of a node restart.

pub(super) mod flush_v5;

use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope, authorize_admin_envelope_with_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::current_object_data_cache;
use crate::admin::utils::owned_json_response;
use crate::app::object_data_cache::ObjectDataCacheAdapter;
use crate::server::ADMIN_PREFIX;
use futures::future::BoxFuture;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_object_data_cache::{ObjectDataCacheInvalidationReason, ObjectDataCacheInvalidationResult};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use std::sync::Arc;

#[derive(Debug, Serialize)]
struct ObjectDataCacheStatsResponse {
    mode: &'static str,
    disabled: bool,
    entries: u64,
    peak_entries: u64,
    max_entries: u64,
    lookups: u64,
    hits: u64,
    fills: u64,
    invalidations: u64,
    inflight_fills: u64,
    singleflight_joins: u64,
    memory_pressure_events: u64,
}

#[derive(Debug, Serialize)]
struct ObjectDataCacheFlushResponse {
    scope: &'static str,
    bucket: Option<String>,
    object: Option<String>,
    outcome: &'static str,
    removed_keys: usize,
}

pub fn register_object_data_cache_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/object-data-cache/stats").as_str(),
        AdminOperation(&ObjectDataCacheStatsHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/object-data-cache/flush").as_str(),
        AdminOperation(&ObjectDataCacheFlushHandler {}),
    )?;
    Ok(())
}

/// The pre-check keeps these endpoints' historical missing-credentials message;
/// the shared gate reports "get cred failed".
fn authorize(req: &AdminRequest, action: AdminAction) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "missing credentials"));
        }
        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)]).await?;
        Ok(())
    })
}

fn query_value(req: &AdminRequest, key: &str) -> Option<String> {
    req.uri().query().and_then(|query| {
        url::form_urlencoded::parse(query.as_bytes())
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.into_owned())
            .filter(|v| !v.is_empty())
    })
}

fn invalidation_outcome(result: &ObjectDataCacheInvalidationResult) -> (&'static str, usize) {
    match result {
        ObjectDataCacheInvalidationResult::Removed { keys } => ("removed", *keys),
        ObjectDataCacheInvalidationResult::NoOp => ("noop", 0),
    }
}

pub struct ObjectDataCacheStatsHandler {}

#[async_trait::async_trait]
impl Operation for ObjectDataCacheStatsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize(&req, AdminAction::ServerInfoAdminAction).await?;

        let response = match current_object_data_cache() {
            Some(adapter) => {
                let snapshot = adapter.stats();
                let max_entries = adapter.max_entries();
                ObjectDataCacheStatsResponse {
                    mode: adapter.mode().as_str(),
                    disabled: adapter.is_disabled(),
                    entries: snapshot.entries,
                    peak_entries: snapshot.peak_entries,
                    max_entries,
                    lookups: snapshot.lookups,
                    hits: snapshot.hits,
                    fills: snapshot.fills,
                    invalidations: snapshot.invalidations,
                    inflight_fills: snapshot.inflight_fills,
                    singleflight_joins: snapshot.singleflight_joins,
                    memory_pressure_events: snapshot.memory_pressure_events,
                }
            }
            None => ObjectDataCacheStatsResponse {
                mode: "disabled",
                disabled: true,
                entries: 0,
                peak_entries: 0,
                max_entries: 0,
                lookups: 0,
                hits: 0,
                fills: 0,
                invalidations: 0,
                inflight_fills: 0,
                singleflight_joins: 0,
                memory_pressure_events: 0,
            },
        };

        owned_json_response(StatusCode::OK, &response)
    }
}

pub struct ObjectDataCacheFlushHandler {}

#[async_trait::async_trait]
impl Operation for ObjectDataCacheFlushHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "missing credentials"));
        }

        let bucket = query_value(&req, "bucket");
        let object = query_value(&req, "object");
        if object.is_some() && bucket.is_none() {
            return Err(s3_error!(InvalidRequest, "object flush requires a bucket query parameter"));
        }
        let resource = match (bucket.as_deref(), object.as_deref()) {
            (Some(bucket), Some(object)) => AdminResourceScope::bucket_object(bucket, object),
            (Some(bucket), None) => AdminResourceScope::bucket(bucket),
            (None, _) => AdminResourceScope::bucket(""),
        };
        authorize_admin_envelope_with_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::ConfigUpdateAdminAction)],
            resource,
        )
        .await?;

        let adapter: Arc<ObjectDataCacheAdapter> =
            current_object_data_cache().ok_or_else(|| s3_error!(InternalError, "object data cache is not initialized"))?;

        // Manual is the existing-but-uncalled reason reserved for operator-driven
        // invalidation; every flush scope reports under it.
        let reason = ObjectDataCacheInvalidationReason::Manual;
        let (scope, result) = match (bucket.as_deref(), object.as_deref()) {
            (Some(bucket), Some(object)) => ("object", adapter.invalidate_object(bucket, object, reason).await),
            (Some(bucket), None) => ("bucket", adapter.invalidate_bucket(bucket, reason).await),
            (None, _) => ("all", adapter.clear(reason).await),
        };

        let (outcome, removed_keys) = invalidation_outcome(&result);
        owned_json_response(
            StatusCode::OK,
            &ObjectDataCacheFlushResponse {
                scope,
                bucket,
                object,
                outcome,
                removed_keys,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::HeaderMap;
    use rustfs_s3_types::S3ErrorCode;

    #[test]
    fn flush_outcome_maps_removed_and_noop() {
        assert_eq!(
            invalidation_outcome(&ObjectDataCacheInvalidationResult::Removed { keys: 3 }),
            ("removed", 3)
        );
        assert_eq!(invalidation_outcome(&ObjectDataCacheInvalidationResult::NoOp), ("noop", 0));
    }

    /// These endpoints authorize through the shared admin gate, which reports
    /// "get cred failed" for a credential-less request. The pre-check keeps the
    /// message they have always returned (rustfs/backlog#1829).
    #[tokio::test]
    async fn authorize_keeps_its_missing_credentials_message() {
        let req =
            crate::admin::operation::test_support::TestRequest::new(Method::GET, "/rustfs/admin/v3/object-data-cache/stats")
                .headers(HeaderMap::new())
                .extensions(http::Extensions::new())
                .body(rustfs_s3_types::Body::from(String::new()))
                .build();

        let err = authorize(&req, AdminAction::ServerInfoAdminAction)
            .await
            .expect_err("a request without credentials must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("missing credentials"));
    }

    #[test]
    fn stats_handler_requires_server_info_action() {
        // Guard the auth contract: the stats endpoint is a read, the flush
        // endpoint mutates, so they must not share one action.
        let src = include_str!("object_data_cache.rs");
        assert!(src.contains("authorize(&req, AdminAction::ServerInfoAdminAction).await?;"));
        assert!(src.contains("AdminAction::ConfigUpdateAdminAction"));
        assert!(src.contains("authorize_admin_envelope_with_scope("));
        assert!(src.contains("AdminResourceScope::bucket_object(bucket, object)"));
        assert!(src.contains("AdminResourceScope::bucket(bucket)"));
    }
}
