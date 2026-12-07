// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Independent AWS S3 Tables control-plane gateway assembly and dispatch.
//!
//! Responsible for: the `s3tables`-scoped service that routes `CreateTableBucket`,
//! `GetTableBucket`, `ListTableBuckets` and `DeleteTableBucket`, verifies them with the gateway,
//! authorizes the caller through the admin table-catalog actions, and renders the SDK's REST-JSON
//! documents; and the dispatcher that hands those requests over while ordinary S3 requests keep
//! the S3 stack.
//! NOT responsible for: the table catalog itself (`admin::handlers::table_catalog`) or SigV4
//! canonicalisation (`rustfs-gateway`).
//! Upstream: `server::http`. Downstream: the table-catalog control-plane facade.

use super::gateway_stack::{ServerIam, attach_host_facts, live_root, service_config};
use crate::admin::handlers::table_catalog::control_plane::{self as tables, TableBucketError, table_bucket_name_from_arn};
use crate::app::RequestEnvelope;
use crate::runtime_sources::ServerContextSlot;
use crate::storage_api::server::http::access::{VerifiedSignature, resolve_req_info};
use rustfs_gateway::sig::{SigFamily, SigLocation};
use rustfs_gateway::{
    AuthRequirement, Body, DerivedResourceError, Handler, HandlerDeadlineClass, HandlerError, HandlerResult, MetaView,
    MintedTraces, NoDerived, Operation as GatewayOperation, OperationCodec, OperationFloor, OperationSpec, Predicate, RegionSet,
    Req, RequestBody, RequestBodyMode, RequestContextView, ResourceShape, Resp, ServiceBuilder, SigService, SigV4Authenticator,
    decide_with,
};
use rustfs_gateway_adapter::{IamCredentials, RootCredentials};
use rustfs_gateway_core::{ClaimedRoute, ClaimedRow, CodecError, Dialect, DialectError, DialectOverlay, OverlayRow, PathClaim};
use rustfs_gateway_types::ErrorCode;
use rustfs_s3_types::S3Error;
use std::sync::Arc;
use std::time::Duration;
use tower::{Service, ServiceExt};

/// The signing service every operation here is scoped to.
const SERVICE: SigService = SigService::S3Tables;
const SERVICE_NAME: &str = "s3tables";
const MAX_BODY_BYTES: u64 = 1024 * 1024;
const EVIDENCE: &[&str] = &[
    "https://github.com/boto/botocore/blob/053554bf4606d7affaad0d40e9f3367b7a7ff771/botocore/data/s3tables/2025-07-15/service-2.json",
];

const NAMES: [&str; 4] = [
    "s3tables:CreateTableBucket",
    "s3tables:ListTableBuckets",
    "s3tables:GetTableBucket",
    "s3tables:DeleteTableBucket",
];

const CREATE_TABLE_BUCKET: usize = 0;
const LIST_TABLE_BUCKETS: usize = 1;
const GET_TABLE_BUCKET: usize = 2;
const DELETE_TABLE_BUCKET: usize = 3;

static SPECS: [OperationSpec; 4] = [
    spec(NAMES[0], 200),
    spec(NAMES[1], 200),
    spec(NAMES[2], 200),
    spec(NAMES[3], 204),
];

static FLOORS: [OperationFloor; 4] = [
    OperationFloor::builtin_presigned(NAMES[0], SERVICE).require_sigv4_under_every_policy(),
    OperationFloor::builtin_presigned(NAMES[1], SERVICE).require_sigv4_under_every_policy(),
    OperationFloor::builtin_presigned(NAMES[2], SERVICE).require_sigv4_under_every_policy(),
    OperationFloor::builtin_presigned(NAMES[3], SERVICE).require_sigv4_under_every_policy(),
];

const ROWS_CREATE: &[ClaimedRow] = &[ClaimedRow {
    template: "/buckets",
    selector: &[Predicate::Method(http::Method::PUT)],
}];
const ROWS_LIST: &[ClaimedRow] = &[ClaimedRow {
    template: "/buckets",
    selector: &[Predicate::Method(http::Method::GET)],
}];
const ROWS_GET: &[ClaimedRow] = &[ClaimedRow {
    template: "/buckets/{+table_bucket_arn}",
    selector: &[Predicate::Method(http::Method::GET)],
}];
const ROWS_DELETE: &[ClaimedRow] = &[ClaimedRow {
    template: "/buckets/{+table_bucket_arn}",
    selector: &[Predicate::Method(http::Method::DELETE)],
}];

static OVERLAY: DialectOverlay = DialectOverlay {
    name: "rustfs-s3tables",
    vendor: "s3tables",
    claims: &[PathClaim {
        prefix: "/buckets",
        reason: "The dedicated S3 Tables control plane owns the /buckets route family.",
        evidence: EVIDENCE,
    }],
    operations: &[
        OverlayRow {
            name: NAMES[CREATE_TABLE_BUCKET],
            precedence: 50,
            selector: r#"PathTemplate("/buckets") ∧ Method(PUT)"#,
            action: NAMES[CREATE_TABLE_BUCKET],
            resource: ResourceShape::Service,
            success_status: 200,
            anonymous: false,
            evidence: EVIDENCE,
        },
        OverlayRow {
            name: NAMES[LIST_TABLE_BUCKETS],
            precedence: 50,
            selector: r#"PathTemplate("/buckets") ∧ Method(GET)"#,
            action: NAMES[LIST_TABLE_BUCKETS],
            resource: ResourceShape::Service,
            success_status: 200,
            anonymous: false,
            evidence: EVIDENCE,
        },
        OverlayRow {
            name: NAMES[GET_TABLE_BUCKET],
            precedence: 50,
            selector: r#"PathTemplate("/buckets/{+table_bucket_arn}") ∧ Method(GET)"#,
            action: NAMES[GET_TABLE_BUCKET],
            resource: ResourceShape::Service,
            success_status: 200,
            anonymous: false,
            evidence: EVIDENCE,
        },
        OverlayRow {
            name: NAMES[DELETE_TABLE_BUCKET],
            precedence: 50,
            selector: r#"PathTemplate("/buckets/{+table_bucket_arn}") ∧ Method(DELETE)"#,
            action: NAMES[DELETE_TABLE_BUCKET],
            resource: ResourceShape::Service,
            success_status: 204,
            anonymous: false,
            evidence: EVIDENCE,
        },
    ],
};

const fn spec(name: &'static str, success_status: u16) -> OperationSpec {
    OperationSpec::builder(name, success_status, None)
        .handler_deadline_class(HandlerDeadlineClass::Standard)
        .auth(AuthRequirement::new(name, ResourceShape::Service))
        .build()
}

/// The independent service's early gate only admits operations this backend handles.
pub(crate) fn serves(operation: &str) -> bool {
    NAMES.contains(&operation)
}

struct Action<const N: usize>;

impl<const N: usize> GatewayOperation for Action<N> {
    const NAME: &'static str = NAMES[N];
    type Input = bytes::Bytes;
    type Output = http::Response<Vec<u8>>;
    type DerivedResources = NoDerived;
    fn derive_resources(_: &bytes::Bytes) -> Result<NoDerived, DerivedResourceError> {
        Ok(NoDerived)
    }
    fn seal_derived_input(_: &mut bytes::Bytes) {}
    fn spec() -> &'static OperationSpec {
        &SPECS[N]
    }
    fn floor() -> &'static OperationFloor {
        &FLOORS[N]
    }
}

impl<const N: usize> OperationCodec for Action<N> {
    const REQUEST_BODY: RequestBodyMode = RequestBodyMode::Full;
    fn decode(_: &MetaView<'_>, body: RequestBody) -> Result<bytes::Bytes, CodecError> {
        body.into_buffered()
    }
    fn encode(output: Self::Output, _: &MetaView<'_>, _: u16) -> Result<rustfs_gateway::EncodedResponse, CodecError> {
        let (parts, body) = output.into_parts();
        Ok(rustfs_gateway::EncodedResponse {
            status: parts.status,
            headers: parts.headers,
            body: rustfs_gateway::ResponseBody::Complete(body),
        })
    }
}

/// A table bucket as the wire describes it.
#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateTableBucketRequest {
    name: String,
}

struct TablesBackend {
    server_ctx: Arc<ServerContextSlot>,
    region: String,
}

impl<const N: usize> Handler<Action<N>> for TablesBackend {
    async fn call(&self, request: Req<Action<N>>) -> HandlerResult<Action<N>> {
        let response = self.dispatch::<N>(&request).await?;
        let status = response.status().as_u16();
        Ok(Resp::with_status(response, status))
    }
}

impl TablesBackend {
    async fn dispatch<const N: usize>(&self, request: &Req<Action<N>>) -> Result<http::Response<Vec<u8>>, HandlerError> {
        let context = request.context();
        let principal = context.principal().ok_or_else(access_denied)?;
        let scope = context.verified_scope().ok_or_else(access_denied)?;
        let scheme = principal.scheme();
        if scheme.family() != SigFamily::V4
            || !matches!(scheme.location(), SigLocation::Header | SigLocation::Query)
            || scope.service() != SERVICE_NAME
            || scope.region() != self.region
        {
            return Err(access_denied());
        }
        let signature = VerifiedSignature {
            sigv4: true,
            presigned: scheme.location() == SigLocation::Query,
        };
        let envelope = RequestEnvelope::from_gateway(context, &self.server_ctx, signature)
            .map_err(|_| internal("the request context is not available".to_owned()))?;
        let credential = envelope.credentials().ok_or_else(access_denied)?;
        let info = resolve_req_info(
            &self.server_ctx,
            Some(credential.access_key()),
            credential.session_token().unwrap_or_default(),
            envelope.request_context().cloned(),
        )
        .await
        .map_err(request_identity_error)?;
        let credentials = info.cred.as_ref().ok_or_else(access_denied)?;

        let answer = self
            .execute::<N>(&envelope, credentials, info.is_owner, context, request)
            .await?;
        Ok(answer)
    }

    async fn execute<const N: usize>(
        &self,
        envelope: &RequestEnvelope,
        credentials: &rustfs_credentials::Credentials,
        is_owner: bool,
        context: &RequestContextView,
        request: &Req<Action<N>>,
    ) -> Result<http::Response<Vec<u8>>, HandlerError> {
        match N {
            CREATE_TABLE_BUCKET => {
                let input: CreateTableBucketRequest =
                    serde_json::from_slice(request.input().as_ref()).map_err(|error| bad_request(error.to_string()))?;
                let created = tables::create_table_bucket(envelope, credentials, is_owner, &self.region, &input.name)
                    .await
                    .map_err(table_bucket_error)?;
                json_response(200, &serde_json::json!({ "arn": created.arn }))
            }
            LIST_TABLE_BUCKETS => {
                let query = QueryParameters::parse(context.raw_query());
                if !list_type_includes_customer(&query)? {
                    // `type=aws` has no RustFS-owned table buckets, but the
                    // shortcut still authorizes like the real listing does.
                    tables::authorize_list_table_buckets(envelope, credentials, is_owner)
                        .await
                        .map_err(table_bucket_error)?;
                    return json_response(200, &serde_json::json!({ "tableBuckets": [] }));
                }
                let prefix = query.value("prefix");
                let token = query.value("continuationToken");
                let max_buckets = query
                    .value("maxBuckets")
                    .and_then(|value| value.parse::<usize>().ok())
                    .filter(|value| *value > 0);
                let (buckets, next) = tables::list_table_buckets(
                    envelope,
                    credentials,
                    is_owner,
                    &self.region,
                    prefix.as_deref(),
                    token.as_deref(),
                    max_buckets,
                )
                .await
                .map_err(table_bucket_error)?;
                let mut document = serde_json::json!({ "tableBuckets": buckets });
                if let Some(next) = next {
                    document["continuationToken"] = serde_json::Value::String(next);
                }
                json_response(200, &document)
            }
            GET_TABLE_BUCKET => {
                let name = table_bucket_name(context.raw_path(), &self.region)
                    .ok_or_else(|| bad_request("the request path does not name a table bucket ARN".to_owned()))?;
                let bucket = tables::get_table_bucket(envelope, credentials, is_owner, &self.region, &name)
                    .await
                    .map_err(table_bucket_error)?;
                json_response(200, &bucket)
            }
            DELETE_TABLE_BUCKET => {
                let name = table_bucket_name(context.raw_path(), &self.region)
                    .ok_or_else(|| bad_request("the request path does not name a table bucket ARN".to_owned()))?;
                tables::delete_table_bucket(envelope, credentials, is_owner, &name)
                    .await
                    .map_err(table_bucket_error)?;
                http::Response::builder()
                    .status(204)
                    .body(Vec::new())
                    .map_err(|_| internal("the status is not writable".to_owned()))
            }
            _ => Err(internal("unregistered S3 Tables operation".to_owned())),
        }
    }
}

/// The table bucket name a `/buckets/{+table_bucket_arn}` path names.
fn table_bucket_name(raw_path: &str, region: &str) -> Option<String> {
    let encoded = raw_path.strip_prefix("/buckets/")?;
    let decoded = percent_encoding::percent_decode_str(encoded).decode_utf8().ok()?;
    let name = table_bucket_name_from_arn(region, &decoded)?;
    Some(name.to_owned())
}

/// The query parameters the list operation reads.
struct QueryParameters(Vec<(String, String)>);

impl QueryParameters {
    fn parse(query: &str) -> Self {
        Self(url::form_urlencoded::parse(query.as_bytes()).into_owned().collect())
    }

    fn value(&self, name: &str) -> Option<String> {
        self.0.iter().find(|(key, _)| key == name).map(|(_, value)| value.clone())
    }
}

/// Whether the `type` filter selects customer table buckets. AWS also defines
/// `aws` for AWS-managed buckets, which this deployment does not serve.
fn list_type_includes_customer(query: &QueryParameters) -> Result<bool, HandlerError> {
    match query.value("type").as_deref() {
        None | Some("customer") => Ok(true),
        Some("aws") => Ok(false),
        Some(other) => Err(bad_request(format!("invalid table bucket type {other:?}"))),
    }
}

fn json_response(status: u16, value: &impl serde::Serialize) -> Result<http::Response<Vec<u8>>, HandlerError> {
    let body = serde_json::to_vec(value).map_err(|error| internal(format!("failed to encode the response: {error}")))?;
    http::Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(body)
        .map_err(|_| internal("the response is not writable".to_owned()))
}

/// The shared identity resolver speaks `S3Error`; keep its 400/403 class and
/// never echo its internal message into the S3 Tables response.
fn request_identity_error(error: S3Error) -> HandlerError {
    match error.status_code().map(|status| status.as_u16()) {
        Some(400) => bad_request("the request identity is invalid".to_owned()),
        Some(401) | Some(403) => access_denied(),
        Some(404) => HandlerError::new(
            ErrorCode::custom("NotFoundException", http::StatusCode::NOT_FOUND),
            "the request identity was not found".to_owned(),
        ),
        _ => internal("request identity resolution failed".to_owned()),
    }
}

fn table_bucket_error(error: TableBucketError) -> HandlerError {
    match error {
        TableBucketError::BadRequest(message) => {
            HandlerError::new(ErrorCode::custom("BadRequestException", http::StatusCode::BAD_REQUEST), message)
        }
        TableBucketError::NotFound(message) => {
            HandlerError::new(ErrorCode::custom("NotFoundException", http::StatusCode::NOT_FOUND), message)
        }
        TableBucketError::Conflict(message) => {
            HandlerError::new(ErrorCode::custom("ConflictException", http::StatusCode::CONFLICT), message)
        }
        TableBucketError::AccessDenied => access_denied(),
        TableBucketError::Unavailable(message) => {
            tracing::error!(
                target: "rustfs::server::s3tables",
                error = %message,
                "S3 Tables request could not reach the table catalog"
            );
            HandlerError::new(
                ErrorCode::custom("InternalServerErrorException", http::StatusCode::SERVICE_UNAVAILABLE),
                "the table catalog is unavailable".to_owned(),
            )
        }
        TableBucketError::Internal(message) => {
            tracing::error!(
                target: "rustfs::server::s3tables",
                error = %message,
                "S3 Tables control-plane operation failed"
            );
            internal("the table bucket operation failed".to_owned())
        }
    }
}

fn access_denied() -> HandlerError {
    HandlerError::new(ErrorCode::custom("AccessDeniedException", http::StatusCode::FORBIDDEN), "Access denied")
}

fn bad_request(message: String) -> HandlerError {
    HandlerError::new(ErrorCode::custom("BadRequestException", http::StatusCode::BAD_REQUEST), message)
}

fn internal(message: String) -> HandlerError {
    HandlerError::new(
        ErrorCode::custom("InternalServerErrorException", http::StatusCode::INTERNAL_SERVER_ERROR),
        message,
    )
}

pub(crate) struct TablesAssembly {
    pub(crate) server_ctx: Arc<ServerContextSlot>,
    pub(crate) root_access_key: String,
    pub(crate) root_secret_key: String,
    pub(crate) region: Option<String>,
    pub(crate) body_read_timeout: Duration,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum TablesAssemblyError {
    #[error("S3 Tables root credentials cannot verify signatures: {0}")]
    RootCredentials(#[from] rustfs_gateway_adapter::RootCredentialsError),
    #[error("region {region:?} cannot be an S3 Tables signing region")]
    Region { region: String },
    #[error("S3 Tables service refused its assembly: {0:?}")]
    Service(rustfs_gateway::AssemblyError),
    #[error("S3 Tables dialect assembly failed: {0:?}")]
    Dialect(Vec<DialectError>),
}

#[derive(Clone)]
pub(crate) struct TablesGateway<G = rustfs_gateway::S3Service> {
    service: G,
    server_ctx: Arc<ServerContextSlot>,
}

impl<G> TablesGateway<G> {
    fn call<B>(self, mut request: http::Request<B>) -> impl Future<Output = http::Response<rustfs_gateway::Body>> + Send + 'static
    where
        B: Send + 'static,
        G: Service<http::Request<B>, Response = http::Response<rustfs_gateway::Body>, Error = std::convert::Infallible>
            + Send
            + 'static,
        G::Future: Send,
    {
        let extensions = request.extensions_mut();
        extensions.remove::<rustfs_gateway_adapter::KeystoneEstablished>();
        extensions.remove::<super::gateway_stack::OwnedKeystoneIdentity>();
        let unsupported_identity = extensions.remove::<rustfs_keystone::KeystoneRequestIdentity>().is_some();
        attach_host_facts(extensions);
        async move {
            if !self
                .server_ctx
                .installed_app_context()
                .is_some_and(|context| context.iam().is_ready())
            {
                return rest_json_error(
                    http::StatusCode::SERVICE_UNAVAILABLE,
                    "InternalServerErrorException",
                    "S3 Tables service is unavailable",
                )
                .map(Body::from);
            }
            if unsupported_identity {
                return rest_json_error(http::StatusCode::FORBIDDEN, "AccessDeniedException", "Access denied").map(Body::from);
            }
            match self.service.oneshot(request).await {
                Ok(response) => response,
                Err(never) => match never {},
            }
        }
    }
}

pub(crate) fn dialect() -> Result<Dialect, Vec<DialectError>> {
    Dialect::assemble_for_service(&OVERLAY, SERVICE)
        .declare_claimed::<Action<0>>(ClaimedRoute {
            precedence: 50,
            rows: ROWS_CREATE,
            shadows: &[],
            bucket_param: None,
        })
        .declare_claimed::<Action<1>>(ClaimedRoute {
            precedence: 50,
            rows: ROWS_LIST,
            shadows: &[],
            bucket_param: None,
        })
        .declare_claimed::<Action<2>>(ClaimedRoute {
            precedence: 50,
            rows: ROWS_GET,
            shadows: &[],
            bucket_param: None,
        })
        .declare_claimed::<Action<3>>(ClaimedRoute {
            precedence: 50,
            rows: ROWS_DELETE,
            shadows: &[],
            bucket_param: None,
        })
        .build()
}

pub(crate) fn assemble(assembly: TablesAssembly) -> Result<TablesGateway, TablesAssemblyError> {
    RootCredentials::new(&assembly.root_access_key, &assembly.root_secret_key, &assembly.root_secret_key)?;
    let region = assembly.region.as_deref().unwrap_or(rustfs_config::RUSTFS_REGION);
    let regions = RegionSet::new([region]).map_err(|_| TablesAssemblyError::Region {
        region: region.to_owned(),
    })?;
    let iam = Arc::new(ServerIam {
        server_ctx: Arc::clone(&assembly.server_ctx),
    });
    let root = Arc::new(live_root(Arc::clone(&assembly.server_ctx)));
    let authenticator = SigV4Authenticator::new(Arc::new(IamCredentials::new(iam, root)), regions);
    let builder = ServiceBuilder::for_service(SERVICE)
        .authenticator(authenticator)
        .authorizer(decide_with(|request| {
            if serves(request.operation) {
                rustfs_gateway::Decision::Allow
            } else {
                rustfs_gateway::Decision::Deny
            }
        }))
        .trace_source(MintedTraces::with_uuid_request_ids())
        .max_buffered_body_bytes(MAX_BODY_BYTES);
    let (builder, _) = builder.config(service_config(assembly.body_read_timeout, MAX_BODY_BYTES));
    let backend = Arc::new(TablesBackend {
        server_ctx: Arc::clone(&assembly.server_ctx),
        region: region.to_owned(),
    });
    let dialect = dialect().map_err(TablesAssemblyError::Dialect)?;
    let builder = builder.dialect(&dialect);
    let service = builder
        .register::<Action<0>, _>(Arc::clone(&backend))
        .register::<Action<1>, _>(Arc::clone(&backend))
        .register::<Action<2>, _>(Arc::clone(&backend))
        .register::<Action<3>, _>(backend)
        .build()
        .map_err(TablesAssemblyError::Service)?;
    Ok(TablesGateway {
        service,
        server_ctx: assembly.server_ctx,
    })
}

pin_project_lite::pin_project! {
    #[project = TablesDispatchFutureProj]
    pub(crate) enum TablesDispatchFuture<F, R, E> {
        S3 {
            #[pin]
            future: F,
        },
        Ready {
            response: Option<Result<R, E>>,
        },
        Tables {
            #[pin]
            future: std::pin::Pin<Box<dyn Future<Output = Result<R, E>> + Send>>,
        },
    }
}

impl<F, R, E> Future for TablesDispatchFuture<F, R, E>
where
    F: Future<Output = Result<R, E>>,
{
    type Output = Result<R, E>;

    fn poll(self: std::pin::Pin<&mut Self>, context: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        match self.project() {
            TablesDispatchFutureProj::S3 { future } => future.poll(context),
            TablesDispatchFutureProj::Ready { response } => {
                std::task::Poll::Ready(response.take().expect("ready response polled after completion"))
            }
            TablesDispatchFutureProj::Tables { future } => future.poll(context),
        }
    }
}

/// Dispatches `s3tables`-scoped requests to [`TablesGateway`] while preserving the ordinary S3
/// service and its readiness. Assembly failures fail closed for S3 Tables requests without
/// preventing ordinary S3 startup.
#[derive(Clone)]
pub(crate) struct TablesDispatch<S, G = rustfs_gateway::S3Service> {
    s3: S,
    tables: Result<TablesGateway<G>, Arc<TablesAssemblyError>>,
}

impl<S, G> TablesDispatch<S, G> {
    pub(crate) fn new(s3: S, tables: Result<TablesGateway<G>, TablesAssemblyError>) -> Self {
        if let Err(err) = &tables {
            tracing::error!(
                error = %err,
                "S3 Tables gateway assembly failed; S3 Tables requests will return 503"
            );
        }
        Self {
            s3,
            tables: tables.map_err(Arc::new),
        }
    }
}

impl<S, G, B> Service<http::Request<B>> for TablesDispatch<S, G>
where
    S: Service<http::Request<B>, Response = http::Response<super::http::EdgeBody>, Error = super::http::EdgeError>,
    S::Future: Send + 'static,
    G: Service<http::Request<B>, Response = http::Response<rustfs_gateway::Body>, Error = std::convert::Infallible>
        + Clone
        + Send
        + 'static,
    G::Future: Send,
    B: http_body::Body<Data = bytes::Bytes> + Send + 'static,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    type Response = http::Response<super::http::EdgeBody>;
    type Error = super::http::EdgeError;
    type Future = TablesDispatchFuture<S::Future, Self::Response, Self::Error>;

    fn poll_ready(&mut self, context: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> {
        self.s3.poll_ready(context)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        if !claims_tables_control_plane(&request) {
            return TablesDispatchFuture::S3 {
                future: self.s3.call(request),
            };
        }
        let tables = match &self.tables {
            Ok(tables) => tables,
            Err(_) => {
                return TablesDispatchFuture::Ready {
                    response: Some(Ok(tables_service_unavailable_response())),
                };
            }
        };
        let response = tables.clone().call(request);
        TablesDispatchFuture::Tables {
            future: Box::pin(async move { Ok(response.await.map(super::http::EdgeBody::new)) }),
        }
    }
}

/// Whether the request is an S3 Tables control-plane call. Both facts are required: the scope
/// alone would take Iceberg catalog clients, which sign with `s3tables` on their own paths, away
/// from the admin control plane; the path alone would take a plain S3 bucket named `buckets`.
///
/// The accepted `s3tables` signing name is also a valid S3 scope, so the exact `/buckets` shapes
/// that S3 clients use for a bucket literally named `buckets` stay on the S3 stack. Object paths
/// below `/buckets/` are claimed only when they name an S3 Tables ARN.
fn claims_tables_control_plane<B>(request: &http::Request<B>) -> bool {
    if !super::vector::claims_scope_service(request, SERVICE_NAME) {
        return false;
    }
    let path = request.uri().path();
    if path == "/buckets" {
        return match *request.method() {
            http::Method::PUT => create_table_bucket_shape(request),
            http::Method::GET => query_is_list_table_buckets(request.uri().query().unwrap_or("")),
            // An S3 bucket literally named `buckets`: HEAD/DELETE/POST and any
            // other method keep their current S3 behavior.
            _ => false,
        };
    }
    if !matches!(*request.method(), http::Method::GET | http::Method::DELETE) {
        return false;
    }
    let Some(encoded) = path.strip_prefix("/buckets/") else {
        return false;
    };
    // The gateway routes this family through PathTemplate("/buckets/{+table_bucket_arn}"),
    // which binds exactly one raw path segment. Do not claim a path with a raw
    // `/` (an unencoded ARN): the gateway cannot route it, and S3-shaped paths
    // to a bucket named `buckets` keep their S3 behavior.
    if encoded.contains('/') {
        return false;
    }
    percent_encoding::percent_decode_str(encoded)
        .decode_utf8()
        .is_ok_and(|decoded| decoded.starts_with("arn:") && decoded.split(':').nth(2) == Some(SERVICE_NAME))
}

/// CreateTableBucket is the only claimed `PUT /buckets`: it takes a JSON body
/// and no operation query parameters. S3 subresource writes (`?policy`,
/// `?versioning`, `?acl`, ...) and bodyless CreateBucket stay on the S3 stack.
/// SigV4 presigned requests add only their `X-Amz-*` parameters and `x-id`.
fn create_table_bucket_shape<B>(request: &http::Request<B>) -> bool {
    if request
        .uri()
        .query()
        .is_some_and(|query| !query_is_create_table_bucket(query))
    {
        return false;
    }
    let content_type = request
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    let has_body = request
        .headers()
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|length| length > 0);
    content_type.starts_with("application/json") || has_body
}

fn query_is_create_table_bucket(query: &str) -> bool {
    url::form_urlencoded::parse(query.as_bytes()).all(|(key, _)| is_sigv4_query_key(&key))
}

/// ListTableBuckets reads only these query keys. Every other key is an S3
/// listing parameter or bucket subresource (`?location`, `?versioning`,
/// `?policy`, `?list-type`, `?max-keys`, ...) and must fall through to S3.
/// SigV4 presigned requests add only their `X-Amz-*` parameters and `x-id`.
fn query_is_list_table_buckets(query: &str) -> bool {
    url::form_urlencoded::parse(query.as_bytes()).all(|(key, _)| {
        matches!(key.as_ref(), "prefix" | "continuationToken" | "maxBuckets" | "type") || is_sigv4_query_key(&key)
    })
}

/// The query parameters SigV4 adds to a presigned request. The gateway verifies
/// them; this predicate only keeps them from being mistaken for S3 parameters.
fn is_sigv4_query_key(key: &str) -> bool {
    [
        "X-Amz-Algorithm",
        "X-Amz-Credential",
        "X-Amz-Date",
        "X-Amz-Expires",
        "X-Amz-Security-Token",
        "X-Amz-Signature",
        "X-Amz-SignedHeaders",
        "x-id",
    ]
    .iter()
    .any(|name| key.eq_ignore_ascii_case(name))
}

fn tables_service_unavailable_response() -> http::Response<super::http::EdgeBody> {
    rest_json_error(
        http::StatusCode::SERVICE_UNAVAILABLE,
        "InternalServerErrorException",
        "S3 Tables service is unavailable",
    )
    .map(|body| super::http::EdgeBody::from(bytes::Bytes::from(body)))
}

/// A REST-JSON error the dispatcher returns before the gateway assembly sees the request.
fn rest_json_error(status: http::StatusCode, code: &'static str, message: &'static str) -> http::Response<Vec<u8>> {
    let body = serde_json::json!({ "message": message }).to_string().into_bytes();
    http::Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .header("x-amzn-errortype", code)
        .body(body)
        .unwrap_or_else(|_| http::Response::new(Vec::new()))
}

#[cfg(test)]
mod tests;
