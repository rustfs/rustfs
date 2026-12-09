// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! AWS S3 Tables `/buckets` control-plane gateway dialect, route claiming, ARN codec, and DTOs.
//!
//! Responsible for: the `s3tables`-scoped gateway dialect (`CreateTableBucket`, `ListTableBuckets`,
//! `GetTableBucket`, `DeleteTableBucket`), early HTTP dispatcher route/scope claiming, table-bucket
//! ARN & name validation, REST-JSON request/response DTOs, error rendering, and the abstract
//! [`TablesGatewayService`] backend port implemented by the host server.

use bytes::Bytes;
use percent_encoding::percent_decode_str;
use rustfs_gateway::sig::{RawQuery, SigFamily, SigLocation};
use rustfs_gateway::{
    AuthRequirement, BoxFuture, CodecError, DerivedResourceError, EncodedResponse, Handler, HandlerDeadlineClass, HandlerError,
    HandlerResult, MetaView, NoDerived, Operation as GatewayOperation, OperationCodec, OperationFloor, OperationSpec, Predicate,
    Req, RequestBody, RequestBodyMode, RequestContextView, ResourceShape, Resp, ResponseBody, ServiceBuilder, SigService,
};
use rustfs_gateway_core::{ClaimedRoute, ClaimedRow, Dialect, DialectError, DialectOverlay, OverlayRow, PathClaim};
use rustfs_gateway_types::ErrorCode;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

/// The signing service every operation here is scoped to.
pub const SERVICE: SigService = SigService::S3Tables;
pub const SERVICE_NAME: &str = "s3tables";
pub const MAX_BODY_BYTES: u64 = 1024 * 1024;

/// The account id RustFS publishes in S3 Tables ARNs. AWS requires a 12-digit account field; the
/// deployment has no account namespace, so every table bucket carries this one.
pub const TABLE_BUCKET_ACCOUNT_ID: &str = "123456789012";

/// The credential-scope service and ARN service the control plane answers.
pub const TABLE_BUCKET_ARN_SERVICE: &str = "s3tables";

/// Managed vector storage buckets (`rustfs-v-*`) are reserved and cannot be S3 Table buckets.
pub const BUCKET_VECTOR_STORAGE_PREFIX: &str = "rustfs-v-";

const EVIDENCE: &[&str] = &[
    "https://github.com/boto/botocore/blob/053554bf4606d7affaad0d40e9f3367b7a7ff771/botocore/data/s3tables/2025-07-15/service-2.json",
];

pub const NAMES: [&str; 4] = [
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
pub fn serves(operation: &str) -> bool {
    NAMES.contains(&operation)
}

struct Action<const N: usize>;

impl<const N: usize> GatewayOperation for Action<N> {
    const NAME: &'static str = NAMES[N];
    type Input = Bytes;
    type Output = http::Response<Vec<u8>>;
    type DerivedResources = NoDerived;
    fn derive_resources(_: &Bytes) -> Result<NoDerived, DerivedResourceError> {
        Ok(NoDerived)
    }
    fn seal_derived_input(_: &mut Bytes) {}
    fn spec() -> &'static OperationSpec {
        &SPECS[N]
    }
    fn floor() -> &'static OperationFloor {
        &FLOORS[N]
    }
}

impl<const N: usize> OperationCodec for Action<N> {
    const REQUEST_BODY: RequestBodyMode = RequestBodyMode::Full;
    fn decode(_: &MetaView<'_>, body: RequestBody) -> Result<Bytes, CodecError> {
        body.into_buffered()
    }
    fn encode(output: Self::Output, _: &MetaView<'_>, _: u16) -> Result<EncodedResponse, CodecError> {
        let (parts, body) = output.into_parts();
        Ok(EncodedResponse {
            status: parts.status,
            headers: parts.headers,
            body: ResponseBody::Complete(body),
        })
    }
}

/// Wire request body for `CreateTableBucket` (`PUT /buckets`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateTableBucketRequest {
    pub name: String,
}

/// Wire response body for `CreateTableBucket`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTableBucketResponse {
    pub arn: String,
}

/// A table bucket as the S3 Tables API describes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TableBucketSummary {
    pub arn: String,
    pub name: String,
    pub owner_account_id: String,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_bucket_id: Option<String>,
}

/// Wire response body for `ListTableBuckets` (`GET /buckets`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListTableBucketsResponse {
    pub table_buckets: Vec<TableBucketSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub continuation_token: Option<String>,
}

/// Parsed query options for `ListTableBuckets`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListTableBucketsQuery {
    pub include_customer: bool,
    pub prefix: Option<String>,
    pub continuation_token: Option<String>,
    pub max_buckets: Option<usize>,
}

impl ListTableBucketsQuery {
    pub fn parse(raw_query: &str) -> Result<Self, HandlerError> {
        let query = QueryParameters::parse(raw_query);
        let include_customer = list_type_includes_customer(&query)?;
        let prefix = query.value("prefix");
        let continuation_token = query.value("continuationToken");
        let max_buckets = query
            .value("maxBuckets")
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0);
        Ok(Self {
            include_customer,
            prefix,
            continuation_token,
            max_buckets,
        })
    }
}

/// Decoded control-plane operation dispatched by [`Backend`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TablesRequest {
    CreateTableBucket(CreateTableBucketRequest),
    ListTableBuckets(ListTableBucketsQuery),
    GetTableBucket { name: String },
    DeleteTableBucket { name: String },
}

/// Typed control-plane response encoded by [`Backend`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TablesResponse {
    CreateTableBucket(CreateTableBucketResponse),
    ListTableBuckets(ListTableBucketsResponse),
    GetTableBucket(TableBucketSummary),
    DeleteTableBucket,
}

/// Why a table-bucket operation failed, in the shape the S3 Tables API names its errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableBucketError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    AccessDenied,
    Unavailable(String),
    Internal(String),
}

/// Host application port for S3 Tables bucket control-plane operations.
pub trait TablesGatewayService: Send + Sync + 'static {
    type Caller: Send;

    fn resolve_caller<'a>(&'a self, context: &'a RequestContextView) -> BoxFuture<'a, Result<Self::Caller, HandlerError>>;

    fn execute<'a>(
        &'a self,
        caller: Self::Caller,
        region: &'a str,
        request: TablesRequest,
    ) -> BoxFuture<'a, Result<TablesResponse, TableBucketError>>;
}

pub struct Backend<S> {
    service: S,
    region: String,
}

impl<S> Backend<S> {
    pub fn new(service: S, region: String) -> Self {
        Self { service, region }
    }
}

impl<S: TablesGatewayService, const N: usize> Handler<Action<N>> for Backend<S> {
    async fn call(&self, request: Req<Action<N>>) -> HandlerResult<Action<N>> {
        let response = self.dispatch::<N>(&request).await?;
        let status = response.status().as_u16();
        Ok(Resp::with_status(response, status))
    }
}

impl<S: TablesGatewayService> Backend<S> {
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

        let caller = self.service.resolve_caller(context).await?;
        let parsed = match N {
            CREATE_TABLE_BUCKET => {
                let input: CreateTableBucketRequest =
                    serde_json::from_slice(request.input().as_ref()).map_err(|error| bad_request(error.to_string()))?;
                TablesRequest::CreateTableBucket(input)
            }
            LIST_TABLE_BUCKETS => TablesRequest::ListTableBuckets(ListTableBucketsQuery::parse(context.raw_query())?),
            GET_TABLE_BUCKET => {
                let name = table_bucket_name_from_path(context.raw_path(), &self.region)
                    .ok_or_else(|| bad_request("the request path does not name a table bucket ARN".to_owned()))?;
                TablesRequest::GetTableBucket { name }
            }
            DELETE_TABLE_BUCKET => {
                let name = table_bucket_name_from_path(context.raw_path(), &self.region)
                    .ok_or_else(|| bad_request("the request path does not name a table bucket ARN".to_owned()))?;
                TablesRequest::DeleteTableBucket { name }
            }
            _ => return Err(internal("unregistered S3 Tables operation".to_owned())),
        };

        let output = self
            .service
            .execute(caller, &self.region, parsed)
            .await
            .map_err(table_bucket_error_to_handler)?;

        match output {
            TablesResponse::CreateTableBucket(created) => json_response(200, &created),
            TablesResponse::ListTableBuckets(listed) => json_response(200, &listed),
            TablesResponse::GetTableBucket(bucket) => json_response(200, &bucket),
            TablesResponse::DeleteTableBucket => http::Response::builder()
                .status(204)
                .body(Vec::new())
                .map_err(|_| internal("the status is not writable".to_owned())),
        }
    }
}

pub fn dialect() -> Result<Dialect, Vec<DialectError>> {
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

pub fn register<S: TablesGatewayService>(
    builder: ServiceBuilder,
    backend: Arc<Backend<S>>,
) -> Result<ServiceBuilder, Vec<DialectError>> {
    let dialect = dialect()?;
    let builder = builder.dialect(&dialect);
    Ok(builder
        .register::<Action<0>, _>(Arc::clone(&backend))
        .register::<Action<1>, _>(Arc::clone(&backend))
        .register::<Action<2>, _>(Arc::clone(&backend))
        .register::<Action<3>, _>(backend))
}

/// Whether the storage layer will accept the name as an ordinary bucket.
///
/// Managed vector buckets (`rustfs-v-*`) and `rustfs` are reserved; anything
/// this predicate rejects would fail `make_bucket` after the control plane has
/// already claimed the request, turning a client error into an internal one.
pub fn is_valid_table_bucket_name(name: &str) -> bool {
    (3..=63).contains(&name.len())
        && name != "rustfs"
        && !name.starts_with(BUCKET_VECTOR_STORAGE_PREFIX)
        && name.as_bytes().first().is_some_and(|byte| byte.is_ascii_alphanumeric())
        && name.as_bytes().last().is_some_and(|byte| byte.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

pub fn validate_table_bucket_name(name: &str) -> Result<(), TableBucketError> {
    if is_valid_table_bucket_name(name) {
        Ok(())
    } else {
        Err(TableBucketError::BadRequest(format!(
            "invalid table bucket name {name:?}: expected 3-63 lowercase letters, digits or hyphens, \
             starting and ending with a letter or digit, and not a reserved name"
        )))
    }
}

/// Formats a [`TableBucketSummary`] in the shape AWS S3 Tables returns.
pub fn table_bucket_summary(region: &str, name: &str, created: OffsetDateTime) -> TableBucketSummary {
    TableBucketSummary {
        arn: table_bucket_arn(region, name),
        name: name.to_owned(),
        owner_account_id: TABLE_BUCKET_ACCOUNT_ID.to_owned(),
        created_at: created.format(&Rfc3339).unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned()),
        table_bucket_id: None,
    }
}

/// The ARN the control plane publishes and accepts for `name`.
pub fn table_bucket_arn(region: &str, name: &str) -> String {
    format!("arn:aws:{TABLE_BUCKET_ARN_SERVICE}:{region}:{TABLE_BUCKET_ACCOUNT_ID}:bucket/{name}")
}

/// The table-bucket name an ARN names, or `None` when it is not a table-bucket ARN for `region`.
pub fn table_bucket_name_from_arn<'a>(region: &str, arn: &'a str) -> Option<&'a str> {
    let mut fields = arn.splitn(6, ':');
    if fields.next() != Some("arn") {
        return None;
    }
    if fields.next()? != "aws" {
        return None;
    }
    if fields.next()? != TABLE_BUCKET_ARN_SERVICE || fields.next()? != region {
        return None;
    }
    if fields.next()? != TABLE_BUCKET_ACCOUNT_ID {
        return None;
    }
    fields
        .next()?
        .strip_prefix("bucket/")
        .filter(|name| is_valid_table_bucket_name(name))
}

/// The table bucket name a `/buckets/{+table_bucket_arn}` path names.
pub fn table_bucket_name_from_path(raw_path: &str, region: &str) -> Option<String> {
    let encoded = raw_path.strip_prefix("/buckets/")?;
    let decoded = percent_decode_str(encoded).decode_utf8().ok()?;
    let name = table_bucket_name_from_arn(region, &decoded)?;
    Some(name.to_owned())
}

/// The query parameters the list operation reads.
pub struct QueryParameters(Vec<(String, String)>);

impl QueryParameters {
    pub fn parse(query: &str) -> Self {
        Self(url::form_urlencoded::parse(query.as_bytes()).into_owned().collect())
    }

    pub fn value(&self, name: &str) -> Option<String> {
        self.0.iter().find(|(key, _)| key == name).map(|(_, value)| value.clone())
    }
}

/// Whether the `type` filter selects customer table buckets. AWS also defines
/// `aws` for AWS-managed buckets, which this deployment does not serve.
pub fn list_type_includes_customer(query: &QueryParameters) -> Result<bool, HandlerError> {
    match query.value("type").as_deref() {
        None | Some("customer") => Ok(true),
        Some("aws") => Ok(false),
        Some(other) => Err(bad_request(format!("invalid table bucket type {other:?}"))),
    }
}

pub fn json_response(status: u16, value: &impl Serialize) -> Result<http::Response<Vec<u8>>, HandlerError> {
    let body = serde_json::to_vec(value).map_err(|error| internal(format!("failed to encode the response: {error}")))?;
    http::Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(body)
        .map_err(|_| internal("the response is not writable".to_owned()))
}

pub fn table_bucket_error_to_handler(error: TableBucketError) -> HandlerError {
    match error {
        TableBucketError::BadRequest(message) => {
            HandlerError::new(ErrorCode::custom("BadRequestException", http::StatusCode::BAD_REQUEST), message)
        }
        TableBucketError::NotFound(message) => not_found(message),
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

pub fn access_denied() -> HandlerError {
    HandlerError::new(ErrorCode::custom("AccessDeniedException", http::StatusCode::FORBIDDEN), "Access denied")
}

pub fn bad_request(message: String) -> HandlerError {
    HandlerError::new(ErrorCode::custom("BadRequestException", http::StatusCode::BAD_REQUEST), message)
}

pub fn not_found(message: String) -> HandlerError {
    HandlerError::new(ErrorCode::custom("NotFoundException", http::StatusCode::NOT_FOUND), message)
}

pub fn internal(message: String) -> HandlerError {
    HandlerError::new(
        ErrorCode::custom("InternalServerErrorException", http::StatusCode::INTERNAL_SERVER_ERROR),
        message,
    )
}

/// A REST-JSON error the dispatcher returns before the gateway assembly sees the request.
pub fn rest_json_error(status: http::StatusCode, code: &'static str, message: &'static str) -> http::Response<Vec<u8>> {
    let body = serde_json::json!({ "message": message }).to_string().into_bytes();
    http::Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "application/json")
        .header("x-amzn-errortype", code)
        .body(body)
        .unwrap_or_else(|_| http::Response::new(Vec::new()))
}

/// Whether the request's credential scope names `service`, as the header or presigned form spells
/// it. The dispatchers for independent non-S3 services route on this hint and let the gateway
/// verify the signature before any handler runs.
pub fn claims_scope_service<B>(request: &http::Request<B>, service: &str) -> bool {
    fn names_service(credential: &str, service: &str) -> bool {
        let mut components = credential.split('/');
        matches!(
            (
                components.next(),
                components.next(),
                components.next(),
                components.next(),
                components.next(),
                components.next()
            ),
            (Some(_), Some(_), Some(_), Some(found), Some("aws4_request"), None) if found == service
        )
    }
    if request.headers().contains_key(http::header::AUTHORIZATION) {
        return request.headers().get_all(http::header::AUTHORIZATION).iter().any(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| value.strip_prefix("AWS4-HMAC-SHA256 "))
                .is_some_and(|value| {
                    value.split(',').any(|field| {
                        field
                            .trim()
                            .strip_prefix("Credential=")
                            .is_some_and(|credential| names_service(credential, service))
                    })
                })
        });
    }
    request.uri().query().is_some_and(|query| {
        query.split('&').any(|pair| {
            let Some((key, _)) = pair.split_once('=') else { return false };
            (key == "X-Amz-Credential" || key.contains('%'))
                && RawQuery::new(pair)
                    .decoded_value("X-Amz-Credential")
                    .ok()
                    .flatten()
                    .as_deref()
                    .is_some_and(|credential| names_service(credential, service))
        })
    })
}

/// Whether the request is an S3 Tables control-plane call. Both facts are required: the scope
/// alone would take Iceberg catalog clients, which sign with `s3tables` on their own paths, away
/// from the admin control plane; the path alone would take a plain S3 bucket named `buckets`.
///
/// The accepted `s3tables` signing name is also a valid S3 scope, so the exact `/buckets` shapes
/// that S3 clients use for a bucket literally named `buckets` stay on the S3 stack. Object paths
/// below `/buckets/` are claimed only when they name an S3 Tables ARN.
pub fn claims_tables_control_plane<B>(request: &http::Request<B>) -> bool {
    if !claims_scope_service(request, SERVICE_NAME) {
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
    percent_decode_str(encoded)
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

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn dialect_assembles_cleanly() {
        let built = dialect();
        assert!(built.is_ok(), "dialect assembly failed: {:?}", built.err());
    }

    #[test]
    fn table_bucket_arns_round_trip_through_the_published_form() {
        let arn = table_bucket_arn("us-east-1", "tables-01");
        assert_eq!(arn, "arn:aws:s3tables:us-east-1:123456789012:bucket/tables-01");
        assert_eq!(table_bucket_name_from_arn("us-east-1", &arn), Some("tables-01"));
    }

    #[test]
    fn foreign_arns_are_refused() {
        for arn in [
            "arn:aws:s3vectors:us-east-1:123456789012:bucket/tables-01",
            "arn:aws:s3tables:eu-west-1:123456789012:bucket/tables-01",
            "arn:aws:s3tables:us-east-1:12345:bucket/tables-01",
            "arn:aws:s3tables:us-east-1:999999999999:bucket/tables-01",
            "arn:aws-cn:s3tables:us-east-1:123456789012:bucket/tables-01",
            "arn:aws:s3tables:us-east-1:123456789012:table/tables-01",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/../escape",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/RustFS",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/rustfs-v-1",
            "tables-01",
        ] {
            assert_eq!(table_bucket_name_from_arn("us-east-1", arn), None, "{arn}");
        }
    }

    #[test]
    fn table_bucket_names_follow_the_sdk_shape() {
        for name in ["abc", "tables-01", "000", "a-b", &"a".repeat(63)] {
            assert!(validate_table_bucket_name(name).is_ok(), "{name}");
        }
        for name in [
            "",
            "ab",
            "Tables",
            "tables_01",
            "tables.01",
            "-ab",
            "ab-",
            "rustfs",
            "rustfs-v-1",
            "..",
            &"a".repeat(64),
        ] {
            assert!(validate_table_bucket_name(name).is_err(), "{name}");
        }
    }

    #[test]
    fn table_bucket_paths_decode_the_arn_segment() {
        let arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/tables-01";
        let encoded = "arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Ftables-01";
        assert_eq!(
            table_bucket_name_from_path(&format!("/buckets/{arn}"), "us-east-1").as_deref(),
            Some("tables-01"),
            "an unencoded ARN still decodes when the handler is given one"
        );
        assert_eq!(
            table_bucket_name_from_path(&format!("/buckets/{encoded}"), "us-east-1").as_deref(),
            Some("tables-01"),
            "percent-encoded ARNs from SDK clients resolve to the same name"
        );
        assert_eq!(table_bucket_name_from_path("/buckets/", "us-east-1"), None);
        assert_eq!(
            table_bucket_name_from_path("/tags/arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Ft", "us-east-1"),
            None
        );
    }

    #[test]
    fn table_bucket_paths_reject_another_region() {
        let encoded = "arn%3Aaws%3As3tables%3Aeu-west-1%3A123456789012%3Abucket%2Ftables-01";
        assert_eq!(table_bucket_name_from_path(&format!("/buckets/{encoded}"), "us-east-1"), None);
    }

    #[test]
    fn only_the_four_control_plane_operations_are_admitted() {
        for name in NAMES {
            assert!(serves(name), "{name}");
        }
        assert!(!serves("s3tables:CreateNamespace"));
        assert!(!serves("s3tables:GetTable"));
        assert!(!serves("s3:ListBuckets"));
    }

    #[test]
    fn the_dispatcher_recognises_the_s3tables_credential_scope() {
        let header = http::Request::builder()
            .header(
                http::header::AUTHORIZATION,
                "AWS4-HMAC-SHA256 Credential=AKID/20150830/us-east-1/s3tables/aws4_request, SignedHeaders=host, Signature=00",
            )
            .body(())
            .expect("request");
        assert!(claims_scope_service(&header, "s3tables"));
        assert!(!claims_scope_service(&header, "s3vectors"));

        let vector = http::Request::builder()
            .header(
                http::header::AUTHORIZATION,
                "AWS4-HMAC-SHA256 Credential=AKID/20150830/us-east-1/s3vectors/aws4_request, SignedHeaders=host, Signature=00",
            )
            .body(())
            .expect("request");
        assert!(!claims_scope_service(&vector, "s3tables"));
        assert!(claims_scope_service(&vector, "s3vectors"));
    }

    #[test]
    fn only_the_control_plane_paths_with_the_s3tables_scope_are_claimed() {
        let request = |path: &str, service: &str| {
            http::Request::builder()
                .uri(path)
                .header(
                    http::header::AUTHORIZATION,
                    format!(
                        "AWS4-HMAC-SHA256 Credential=AKID/20150830/us-east-1/{service}/aws4_request, SignedHeaders=host, Signature=00"
                    ),
                )
                .body(())
                .expect("request")
        };
        for path in [
            "/buckets",
            "/buckets/arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Ftables-01",
        ] {
            assert!(claims_tables_control_plane(&request(path, "s3tables")), "{path}");
        }
        assert!(!claims_tables_control_plane(&request("/iceberg/v1/config", "s3tables")));
        assert!(!claims_tables_control_plane(&request("/buckets", "s3")));
        assert!(!claims_tables_control_plane(&request("/buckets/tables-01", "s3vectors")));
        assert!(!claims_tables_control_plane(&request(
            "/buckets/arn:aws:s3tables:us-east-1:1:bucket/tables-01",
            "s3tables"
        )));
    }

    #[test]
    fn s3_shaped_requests_on_a_buckets_bucket_stay_on_the_s3_stack() {
        let scope = |method: http::Method, uri: &str| {
            http::Request::builder()
                .method(method)
                .uri(uri)
                .header(
                    http::header::AUTHORIZATION,
                    "AWS4-HMAC-SHA256 Credential=AKID/20150830/us-east-1/s3tables/aws4_request, SignedHeaders=host, Signature=00",
                )
                .body(())
                .expect("request")
        };
        assert!(!claims_tables_control_plane(&scope(http::Method::GET, "/buckets?list-type=2")));
        assert!(!claims_tables_control_plane(&scope(http::Method::GET, "/buckets?max-keys=10")));
        for query in ["location", "versioning", "policy", "acl"] {
            assert!(!claims_tables_control_plane(&scope(http::Method::GET, &format!("/buckets?{query}"))));
            assert!(!claims_tables_control_plane(&scope(http::Method::PUT, &format!("/buckets?{query}"))));
        }
        assert!(!claims_tables_control_plane(&scope(http::Method::HEAD, "/buckets")));
        assert!(!claims_tables_control_plane(&scope(http::Method::DELETE, "/buckets")));
        assert!(!claims_tables_control_plane(&scope(http::Method::PUT, "/buckets")));
        let with_body = {
            let mut request = scope(http::Method::PUT, "/buckets");
            request
                .headers_mut()
                .insert(http::header::CONTENT_LENGTH, http::HeaderValue::from_static("27"));
            request
        };
        assert!(claims_tables_control_plane(&with_body));
        assert!(claims_tables_control_plane(&scope(
            http::Method::GET,
            "/buckets?prefix=tables&maxBuckets=1&type=customer"
        )));
        let presign = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKID%2F20150830%2Fus-east-1%2Fs3tables%2Faws4_request&X-Amz-Date=20261206T000000Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host&X-Amz-Signature=00";
        assert!(claims_tables_control_plane(&scope(
            http::Method::GET,
            &format!("/buckets?{presign}&maxBuckets=1")
        )));
        assert!(!claims_tables_control_plane(&scope(
            http::Method::GET,
            &format!("/buckets?{presign}&list-type=2")
        )));
        let mut presigned_create = scope(http::Method::PUT, &format!("/buckets?{presign}"));
        presigned_create
            .headers_mut()
            .insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/json"));
        assert!(claims_tables_control_plane(&presigned_create));
        let mut presigned_create_with_operation_query = scope(http::Method::PUT, &format!("/buckets?{presign}&prefix=tables"));
        presigned_create_with_operation_query
            .headers_mut()
            .insert(http::header::CONTENT_LENGTH, http::HeaderValue::from_static("27"));
        assert!(
            !claims_tables_control_plane(&presigned_create_with_operation_query),
            "CreateTableBucket has no operation query parameters"
        );
        assert!(!claims_tables_control_plane(&scope(http::Method::GET, "/buckets/photo.jpg")));
        assert!(!claims_tables_control_plane(&scope(
            http::Method::PUT,
            "/buckets/arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Ftables-01"
        )));
        assert!(claims_tables_control_plane(&scope(
            http::Method::GET,
            "/buckets/arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Ftables-01"
        )));
        assert!(claims_tables_control_plane(&scope(
            http::Method::DELETE,
            "/buckets/arn%3Aaws%3As3tables%3Aus-east-1%3A123456789012%3Abucket%2Ftables-01"
        )));
    }

    #[test]
    fn list_type_filter_selects_customer_table_buckets() {
        for (query, expected) in [("", true), ("type=customer", true), ("type=aws", false)] {
            assert_eq!(
                list_type_includes_customer(&QueryParameters::parse(query)).expect("valid type"),
                expected,
                "{query}"
            );
        }
        assert!(list_type_includes_customer(&QueryParameters::parse("type=other")).is_err());
    }

    #[test]
    fn create_table_bucket_rejects_unknown_request_fields() {
        let error = serde_json::from_str::<CreateTableBucketRequest>(
            r#"{"name":"tables","encryptionConfiguration":{"sseAlgorithm":"AES256"}}"#,
        )
        .expect_err("unsupported request fields must be rejected");
        assert!(error.to_string().contains("unknown field"), "{error}");
    }

    #[test]
    fn internal_failures_do_not_echo_storage_details() {
        let error = table_bucket_error_to_handler(TableBucketError::Internal(
            "failed for bucket tables-secret: disk /dev/secret is unreadable".to_owned(),
        ));
        assert_eq!(error.message(), "the table bucket operation failed");
        assert!(!error.message().contains("tables-secret"));

        let unavailable =
            table_bucket_error_to_handler(TableBucketError::Unavailable("catalog bucket tables-secret is offline".to_owned()));
        assert_eq!(unavailable.message(), "the table catalog is unavailable");
        assert!(!unavailable.message().contains("tables-secret"));
    }

    proptest! {
        #[test]
        fn table_bucket_arns_round_trip_for_valid_names(name in "[a-z0-9]([a-z0-9-]{1,61})[a-z0-9]") {
            prop_assume!(!name.starts_with("rustfs-v-") && name != "rustfs");
            prop_assert!(validate_table_bucket_name(&name).is_ok());
            let arn = table_bucket_arn("us-east-1", &name);
            prop_assert_eq!(table_bucket_name_from_arn("us-east-1", &arn), Some(name.as_str()));
        }

        #[test]
        fn table_bucket_arn_parser_handles_malformed_and_boundary_input(
            data in proptest::collection::vec(any::<u8>(), 0..256)
        ) {
            let input = String::from_utf8_lossy(&data);
            if let Some(name) = table_bucket_name_from_arn("us-east-1", &input) {
                prop_assert!(!name.is_empty());
            }
        }

        #[test]
        fn table_bucket_paths_handle_malformed_and_boundary_input(
            data in proptest::collection::vec(any::<u8>(), 0..256)
        ) {
            let path = format!("/buckets/{}", String::from_utf8_lossy(&data));
            if let Some(name) = table_bucket_name_from_path(&path, "us-east-1") {
                prop_assert!(!name.is_empty());
            }
        }
    }
}
