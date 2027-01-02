// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Management-only entry points for the Console. Only the operations used by
//! the UI are registered here. The native handlers retain authorization and
//! validation of the signed request. There is no caller-supplied destination.

use super::table_catalog as catalog;
use crate::admin::auth::authenticate_envelope_credentials_with_context;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::app::vector_usecase::execute_console_vector;
use crate::vector::protocol::MAX_REQUEST_BODY_BYTES;
use http::Method;
use matchit::Params;
use rustfs_s3_types::{Body, S3Result, s3_error};
use rustfs_utils::http::{SUFFIX_SOURCE_PROXY_REQUEST, get_header};

type Route = (Method, &'static str, &'static str, &'static dyn Operation);

pub(super) fn routes() -> &'static [Route] {
    static ROUTES: &[Route] = &[
        #[cfg(feature = "bucket-engines")]
        (
            Method::POST,
            "/rustfs/admin/consoleKv/{bucket}",
            "ConsoleKv",
            &super::console_kv::ConsoleKv,
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleSessions",
            "CreateConsoleSession",
            &super::console_sessions::CreateConsoleSession,
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/config",
            "GetCatalogConfig",
            &catalog::GetCatalogConfigHandler {},
        ),
        (
            Method::PUT,
            "/rustfs/admin/consoleTables/buckets/{warehouse}",
            "EnableTableBucket",
            &catalog::EnableTableBucketHandler {},
        ),
        (
            Method::DELETE,
            "/rustfs/admin/consoleTables/buckets/{warehouse}",
            "DisableTableBucket",
            &catalog::DisableTableBucketHandler {},
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/buckets/{warehouse}",
            "GetTableBucket",
            &catalog::GetTableBucketHandler {},
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces",
            "RestListNamespaces",
            &catalog::RestListNamespacesHandler {},
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces",
            "RestCreateNamespace",
            &catalog::RestCreateNamespaceHandler {},
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}",
            "RestGetNamespace",
            &catalog::RestGetNamespaceHandler {},
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/properties",
            "RestUpdateNamespaceProperties",
            &catalog::RestUpdateNamespacePropertiesHandler {},
        ),
        (
            Method::DELETE,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}",
            "RestDropNamespace",
            &catalog::RestDropNamespaceHandler {},
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/tables",
            "RestListTables",
            &catalog::RestListTablesHandler {},
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/tables",
            "RestCreateTable",
            &catalog::RestCreateTableHandler {},
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/views",
            "RestListViews",
            &catalog::RestListViewsHandler {},
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/views",
            "RestCreateView",
            &catalog::RestCreateViewHandler {},
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/tables/{table}",
            "RestLoadTable",
            &catalog::RestLoadTableHandler {},
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/tables/{table}",
            "RestCommitTable",
            &catalog::RestCommitTableHandler {},
        ),
        (
            Method::DELETE,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/tables/{table}",
            "RestDropTable",
            &catalog::RestDropTableHandler {},
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/views/{view}",
            "RestLoadView",
            &catalog::RestLoadViewHandler {},
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/views/{view}",
            "RestReplaceView",
            &catalog::RestReplaceViewHandler {},
        ),
        (
            Method::DELETE,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/views/{view}",
            "RestDropView",
            &catalog::RestDropViewHandler {},
        ),
        (
            Method::GET,
            "/rustfs/admin/consoleTables/{warehouse}/namespaces/{namespace}/tables/{table}/refs",
            "ListTableRefs",
            &catalog::ListTableRefsHandler {},
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/ListVectorBuckets",
            "ListVectorBuckets",
            &ConsoleVector,
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/CreateVectorBucket",
            "CreateVectorBucket",
            &ConsoleVector,
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/GetVectorBucket",
            "GetVectorBucket",
            &ConsoleVector,
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/DeleteVectorBucket",
            "DeleteVectorBucket",
            &ConsoleVector,
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/GetVectorBucketPolicy",
            "GetVectorBucketPolicy",
            &ConsoleVector,
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/PutVectorBucketPolicy",
            "PutVectorBucketPolicy",
            &ConsoleVector,
        ),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/DeleteVectorBucketPolicy",
            "DeleteVectorBucketPolicy",
            &ConsoleVector,
        ),
        (Method::POST, "/rustfs/admin/consoleVectors/ListIndexes", "ListIndexes", &ConsoleVector),
        (Method::POST, "/rustfs/admin/consoleVectors/CreateIndex", "CreateIndex", &ConsoleVector),
        (Method::POST, "/rustfs/admin/consoleVectors/GetIndex", "GetIndex", &ConsoleVector),
        (Method::POST, "/rustfs/admin/consoleVectors/DeleteIndex", "DeleteIndex", &ConsoleVector),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/UpdateMetadataConfiguration",
            "UpdateMetadataConfiguration",
            &ConsoleVector,
        ),
        (Method::POST, "/rustfs/admin/consoleVectors/ListVectors", "ListVectors", &ConsoleVector),
        (Method::POST, "/rustfs/admin/consoleVectors/GetVectors", "GetVectors", &ConsoleVector),
        (Method::POST, "/rustfs/admin/consoleVectors/PutVectors", "PutVectors", &ConsoleVector),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/DeleteVectors",
            "DeleteVectors",
            &ConsoleVector,
        ),
        (Method::POST, "/rustfs/admin/consoleVectors/QueryVectors", "QueryVectors", &ConsoleVector),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/ListTagsForResource",
            "ListTagsForResource",
            &ConsoleVector,
        ),
        (Method::POST, "/rustfs/admin/consoleVectors/TagResource", "TagResource", &ConsoleVector),
        (
            Method::POST,
            "/rustfs/admin/consoleVectors/UntagResource",
            "UntagResource",
            &ConsoleVector,
        ),
    ];
    ROUTES
}

struct ConsoleVector;

#[async_trait::async_trait]
impl Operation for ConsoleVector {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.uri().query().is_some()
            || get_header(req.headers(), SUFFIX_SOURCE_PROXY_REQUEST).is_some()
            || req.headers().contains_key(http::header::CONTENT_ENCODING)
        {
            return Err(s3_error!(InvalidRequest));
        }
        let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        let body = req
            .take_body()
            .store_all_limited(MAX_REQUEST_BODY_BYTES)
            .await
            .map_err(|_| s3_error!(InvalidRequest))?;
        let (parts, bytes) = execute_console_vector(req.envelope(), &body).await?.into_parts();
        Ok(AdminResponse::with_headers(parts.status, Body::from(bytes), parts.headers))
    }
}
