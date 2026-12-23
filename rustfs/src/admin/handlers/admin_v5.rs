// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read-only Admin v5 operations. Legacy clients retain their own wire formats.

use super::{account::GetAccountV5Handler, quota::GetBucketQuotaV5Handler, storage_units::GetStorageUnitsV5Handler};
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::object_store_from_envelope;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_s3_types::{Body, S3Result, s3_error};
use serde_json::{Value, json};

pub(crate) fn register(router: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    router.insert(
        Method::GET,
        "/rustfs/admin/v5/apiCapabilities",
        AdminOperation(&GetApiCapabilitiesHandler),
    )?;
    router.insert(
        Method::GET,
        "/rustfs/admin/v5/buckets/{bucket}/quota",
        AdminOperation(&GetBucketQuotaV5Handler),
    )?;
    router.insert(Method::GET, "/rustfs/admin/v5/account", AdminOperation(&GetAccountV5Handler))?;
    router.insert(Method::GET, "/rustfs/admin/v5/storageUnits", AdminOperation(&GetStorageUnitsV5Handler))
}

struct GetApiCapabilitiesHandler;

fn capabilities(single_node: bool) -> Value {
    // A single node can speak for its whole deployment. Until peer support is
    // known, a distributed endpoint must not opt a client into any operation.
    if !single_node {
        return json!({"name": "apiCapabilities", "apiVersion": "v5", "methods": []});
    }
    json!({
        "name": "apiCapabilities",
        "apiVersion": "v5",
        "methods": ["GetApiCapabilities", "GetBucketQuota", "GetAccount", "GetStorageUnits"],
        "supportedViews": [
            {"method": "GetBucketQuota", "views": ["FULL", "CONFIG"]},
            {"method": "GetAccount", "views": ["BASIC"]}
        ]
    })
}

#[async_trait::async_trait]
impl Operation for GetApiCapabilitiesHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(AccessDenied, "authentication required"))?;
        authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument, "apiCapabilities takes no query parameters"));
        }
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let single_node = store.instance_endpoints().is_some_and(|endpoints| {
            let nodes = endpoints.get_nodes();
            !nodes.is_empty() && nodes.iter().all(|node| node.is_local)
        });
        Ok(AdminResponse::new(StatusCode::OK, Body::from(capabilities(single_node).to_string())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use rustfs_s3_types::S3ErrorCode;

    #[tokio::test]
    async fn discovery_requires_a_verified_identity() {
        let req = TestRequest::new(Method::GET, "/rustfs/admin/v5/apiCapabilities").build();
        let error = GetApiCapabilitiesHandler
            .call(req, Params::new())
            .await
            .expect_err("no credentials");
        assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn unknown_peer_support_cannot_enable_a_method_or_view() {
        assert_eq!(capabilities(false), json!({"name": "apiCapabilities", "apiVersion": "v5", "methods": []}));
    }

    #[test]
    fn discovery_matches_the_read_only_openapi_contract() {
        use std::collections::BTreeSet;
        let doc: Value = serde_json::from_str(include_str!("../openapi.v5.json")).expect("v5 OpenAPI document");
        let paths = doc["paths"].as_object().unwrap();
        let declared: BTreeSet<_> = paths
            .values()
            .map(|entry| {
                assert_eq!(entry.as_object().unwrap().len(), 1);
                entry["get"]["operationId"].as_str().unwrap()
            })
            .collect();
        let local = capabilities(true);
        let methods = local["methods"].as_array().unwrap();
        assert_eq!(declared.len(), paths.len());
        assert_eq!(declared.len(), methods.len());
        assert_eq!(declared, methods.iter().map(|method| method.as_str().unwrap()).collect());
        for views in local["supportedViews"].as_array().unwrap() {
            let method = paths
                .values()
                .find(|path| path["get"]["operationId"] == views["method"])
                .unwrap();
            let view = method["get"]["parameters"]
                .as_array()
                .unwrap()
                .iter()
                .find(|param| param["name"] == "view")
                .unwrap();
            assert_eq!(view["schema"]["enum"], views["views"]);
        }
    }
}
