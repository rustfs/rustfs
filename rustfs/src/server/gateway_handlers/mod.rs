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

//! The S3 operations the gateway stack serves, and the one way an operation is served
//! (rustfs/backlog#2734).
//!
//! Responsible for: [`Served`], what one operation supplies; the S3 `impl Handler`,
//! which runs every request through the same sequence; and [`OPERATIONS`], the table that both
//! registers the handlers and is what the gateway's early gate consults. An operation without a
//! row has no handler, and the gateway answers it `501 NotImplemented`.
//! NOT responsible for: assembling the service (`server/gateway_stack.rs`), authenticating or
//! routing a request (the gateway), or any S3 behaviour (the use cases in `crate::app`).
//! Upstream: the gateway's dispatch. Downstream: `crate::app` use cases.
//!
//! Every operation has one `ROWS` entry. Standard operations implement `Served`; browser POST
//! uses the gateway’s two-stage PostObject registration.

// Adapt each operation to Served at the same boxing boundary. Use async move
// so unused inputs still drop before the caller receives the future.
macro_rules! execute {
    ($context:ident, $envelope:ident, $request:ident, $body:block) => {
        fn execute(
            $context: Option<Arc<AppContext>>,
            $envelope: RequestEnvelope,
            $request: Req<Self>,
        ) -> futures::future::BoxFuture<'static, S3Result<Resp<Self>>> {
            Box::pin(async move $body)
        }
    };
}

mod access;
mod envelope;
mod error;

// Each operation specifies its authorization hook and IAM action. Keep
// the bucket lookup inside the future, after gateway admission.
macro_rules! bucket_authorization {
    ($authorize:ident, $action:path) => {
        fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
            Box::pin(async move {
                let action = Action::S3Action($action);
                $authorize(envelope, request.input().bucket.as_str(), action).await
            })
        }
    };
}

mod bucket_access;
pub(crate) mod bucket_engine;
#[cfg(test)]
pub(crate) use bucket_access::prepare_notification_configuration;
pub(crate) mod bucket_config_delete;
mod bucket_configs;
mod bucket_core;
mod bucket_replication_lifecycle;
mod lifecycle_input;
#[cfg(test)]
pub(crate) use lifecycle_input::prepare_lifecycle_configuration;
mod listing_multipart;
pub(crate) mod metadata_listing;
mod object_commit;
mod object_meta;
mod object_misc;
mod object_read;
mod object_write;
#[cfg(test)]
mod post_archive_diagnostic_tests;
mod post_object;
mod s3_express;

#[cfg(test)]
pub(crate) mod test_support;

pub(super) use self::access::{require_sigv2_content_md5, verified_signature};
pub(crate) use self::error::handler_error;
use crate::app::express_usecase::{DirectoryTarget, ExpressUsecase, express_err_to_s3_error};
use crate::app::{Answered, RequestEnvelope};
use crate::runtime_sources::{AppContext, ServerContextSlot};
use futures::future::BoxFuture;
use rustfs_gateway::{Handler, HandlerError, HandlerResult, OperationCodec, Req, Resp, ServiceBuilder};
use rustfs_io_metrics::record_s3_op;
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::S3Result;
use std::future::Future;
use std::sync::Arc;

fn resolve_directory_target<'a>(
    context: Option<&'a AppContext>,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<Option<DirectoryTarget>>> {
    Box::pin(async move {
        ExpressUsecase::resolve_directory_target(context, bucket)
            .await
            .transpose()
            .map_err(express_err_to_s3_error)
    })
}

/// The backend every gateway operation is served by: the server whose use cases answer.
pub(crate) struct GatewayBackend {
    server_ctx: Arc<ServerContextSlot>,
}

impl GatewayBackend {
    pub(crate) fn new(server_ctx: Arc<ServerContextSlot>) -> Self {
        Self { server_ctx }
    }

    /// The fixed sequence: the shared access phase, the operation's own authorization, the SSE
    /// refusal the gateway deferred, the count, the bucket engine gate, the use case. Nothing is skipped and nothing is
    /// reordered per operation.
    fn serve<'a, O: Served>(&'a self, request: Req<O>) -> BoxFuture<'a, HandlerResult<O>> {
        Box::pin(async move {
            // The standard deadline class also includes streaming writes. Bound only work
            // that can be cancelled before it starts a mutation or consumes an upload.
            let (request, app_context, envelope, authorized) = before_dispatch(async move {
                let mut envelope = access::admit(&self.server_ctx, request.context())
                    .await
                    .map_err(handler_error)?;
                let app_context = self.server_ctx.app_context();
                let dir_target = match request.context().bucket().map(|b| b.as_str()) {
                    Some(bucket) => resolve_directory_target(app_context.as_deref(), bucket)
                        .await
                        .map_err(handler_error)?,
                    None => None,
                };
                let authorized = if let Some(ref target) = dir_target {
                    Box::pin(s3_express::authorize_directory_operation(
                        app_context.as_deref(),
                        &mut envelope,
                        target,
                        O::NAME,
                        request.context().key().map(|k| k.as_str()),
                        request.context().express_endpoint(),
                    ))
                    .await
                } else if request.context().express_endpoint().is_some()
                    && !matches!(O::NAME, "CreateBucket" | "ListDirectoryBuckets")
                {
                    let b = request.context().bucket().map(|b| b.as_str()).unwrap_or("");
                    if rustfs_s3express::naming::has_reserved_directory_suffix(b) {
                        Err(rustfs_s3_types::s3_error!(NoSuchBucket, "The specified directory bucket does not exist"))
                    } else {
                        Err(rustfs_s3_types::s3_error!(
                            InvalidRequest,
                            "General-purpose buckets and operations cannot be served over an S3 Express One Zone endpoint"
                        ))
                    }
                } else {
                    O::authorize(&mut envelope, &request).await
                };
                Ok((request, app_context, envelope, authorized))
            })
            .await?;
            let deferred = request.sse().deferred_refusal().map(|refusal| refusal.error().clone());
            let extracts_archive = matches!(O::METRIC, S3Operation::PutObject)
                && crate::app::object::is_put_object_extract_requested(envelope.headers());
            authorized_then(authorized, deferred, || {
                record_s3_op(O::METRIC);
                // An engine-bound bucket never reaches a use case of the object layer it does not serve.
                let admitted = bucket_engine::admit(O::NAME, request.context().bucket().map(|bucket| bucket.as_str()));
                async move {
                    admitted?;
                    let execution = O::execute(app_context, envelope, request);
                    if metadata_read(O::NAME) {
                        tokio::time::timeout(rustfs_gateway::DEFAULT_STANDARD_HANDLER_DEADLINE, execution)
                            .await
                            .map_err(|_| rustfs_s3_types::s3_error!(SlowDown))?
                    } else {
                        execution.await
                    }
                }
            })
            .await
            .map_err(|error| preserve_partial_extract_refusal(extracts_archive, error))
        })
    }
}

async fn before_dispatch<T>(work: impl Future<Output = Result<T, HandlerError>>) -> Result<T, HandlerError> {
    tokio::time::timeout(rustfs_gateway::DEFAULT_STANDARD_HANDLER_DEADLINE, work)
        .await
        .map_err(|_| HandlerError::new(rustfs_gateway_types::ErrorCode::SLOW_DOWN, "Authorization timed out"))?
}

fn metadata_read(operation: &str) -> bool {
    operation.starts_with("GetBucket")
        || matches!(
            operation,
            "HeadBucket" | "ListBuckets" | "GetPublicAccessBlock" | "GetObjectLockConfiguration"
        )
}

fn preserve_partial_extract_refusal(extracts_archive: bool, error: HandlerError) -> HandlerError {
    // Extraction can stop after a TAR header while the gateway still owns an unread tail.
    if extracts_archive && !crate::app::object::is_extract_body_or_digest_error(error.code().as_str()) {
        error.with_partial_body_refusal()
    } else {
        error
    }
}

/// Runs `execute` only when `authorized` succeeded and the gateway deferred no refusal: a denial
/// is answered before a refused SSE header, as on legacy RustFS, and a refused request executes
/// nothing.
async fn authorized_then<T, Fut>(
    authorized: S3Result<()>,
    deferred: Option<HandlerError>,
    execute: impl FnOnce() -> Fut,
) -> Result<T, HandlerError>
where
    Fut: Future<Output = S3Result<T>>,
{
    authorized.map_err(handler_error)?;
    if let Some(refusal) = deferred {
        return Err(refusal);
    }
    execute().await.map_err(handler_error)
}

/// One S3 operation the gateway stack serves.
pub(crate) trait Served: OperationCodec + Sized + 'static {
    /// The label the S3 request counter counts the operation under, the legacy stack's.
    const METRIC: S3Operation;

    /// The operation's own authorization, after the shared access phase installed the caller: the
    /// owned form of its legacy access hook, calling the function that hook calls. There is no
    /// default, so an operation cannot be served without stating what it authorizes.
    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>>;

    /// The use case, with the envelope the access phase completed.
    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>>;
}

/// The gateway's answer for a use case's [`Answered`]: its status when it set one, and the headers
/// its legacy body wrote. The gateway refuses a header it owns or its encoder wrote with a `500`.
fn resp<O: Served>(answered: Answered<O::Output>) -> Resp<O> {
    let Answered { output, status, headers } = answered;
    match status {
        Some(status) => Resp::with_status(output, status.as_u16()),
        None => Resp::new(output),
    }
    .with_extra_headers(headers)
}

// RUSTFS_COMPAT_TODO(http-opaque-response-headers): Preserve UTF-8 response values. Remove after the gateway codec emits opaque bytes.
fn preserve_opaque_header(headers: &mut http::HeaderMap, name: impl http::header::IntoHeaderName, field: Option<&str>) {
    // Keep the typed field so the encoder does not write a default Content-Type.
    // Its ASCII constructor skips the opaque value, leaving the extra header to supply it.
    if let Some(value) = field
        && !value.is_ascii()
        && let Ok(value) = http::HeaderValue::from_bytes(value.as_bytes())
    {
        headers.insert(name, value);
    }
}

impl<O: Served> Handler<O> for GatewayBackend {
    fn call(&self, request: Req<O>) -> impl Future<Output = HandlerResult<O>> + Send {
        self.serve(request)
    }
}

/// One served operation: its name and the registration of its handler.
pub(crate) struct OpRow {
    pub(crate) name: &'static str,
    register: fn(ServiceBuilder, &Arc<GatewayBackend>) -> ServiceBuilder,
}

const fn row<O: Served>() -> OpRow {
    OpRow {
        name: O::NAME,
        register: register_one::<O>,
    }
}

fn register_one<O: Served>(builder: ServiceBuilder, backend: &Arc<GatewayBackend>) -> ServiceBuilder {
    builder.register::<O, _>(Arc::clone(backend))
}

/// A table of served operations, one slice per family.
pub(crate) type OperationTable = &'static [&'static [OpRow]];

/// The standard S3 operations the gateway stack serves, grouped by family.
pub(crate) static OPERATIONS: OperationTable = &[
    bucket_core::ROWS,
    bucket_configs::ROWS,
    bucket_access::ROWS,
    bucket_replication_lifecycle::ROWS,
    object_meta::ROWS,
    listing_multipart::ROWS,
    object_read::ROWS,
    object_write::ROWS,
    object_commit::ROWS,
    object_misc::ROWS,
    s3_express::ROWS,
];

/// The rows of `table`.
pub(crate) fn rows(table: OperationTable) -> impl Iterator<Item = &'static OpRow> {
    table.iter().flat_map(|family| family.iter())
}

/// Whether `table` serves `operation`.
pub(crate) fn serves(table: OperationTable, operation: &str) -> bool {
    rows(table).any(|row| row.name == operation)
}

/// Registers every operation of `table` on `backend`.
pub(crate) fn register(table: OperationTable, builder: ServiceBuilder, backend: &Arc<GatewayBackend>) -> ServiceBuilder {
    rows(table).fold(builder, |builder, row| (row.register)(builder, backend))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_gateway::OperationSet;
    use std::collections::BTreeSet;

    #[test]
    fn object_reads_return_the_backend_future_without_an_extra_request_frame() {
        use rustfs_gateway::dto::{GetObject, HeadObject};

        // Measure the unpolled future without constructing a request or a server.
        fn sizes<O: Served>() -> (usize, usize) {
            fn bytes<O: Served, F>(_: fn(&'static GatewayBackend, Req<O>) -> F) -> usize {
                size_of::<F>()
            }

            (
                bytes::<O, _>(<GatewayBackend as Handler<O>>::call),
                bytes::<O, _>(GatewayBackend::serve::<O>),
            )
        }

        let reads = [sizes::<GetObject>(), sizes::<HeadObject>()];
        assert_eq!(reads.map(|(call, _)| call), reads.map(|(_, serve)| serve));
    }

    /// Every operation is served by exactly one row, and the gateway knows each one; every other
    /// operation the gateway knows has no row, so the early gate refuses it and dispatch has no
    /// handler for it.
    #[test]
    fn every_operation_the_gateway_knows_is_served_by_one_row_or_by_none() {
        let names: Vec<&str> = rows(OPERATIONS).map(|row| row.name).collect();
        let served: BTreeSet<&str> = names.iter().copied().collect();
        let known: BTreeSet<&str> = OperationSet::aws_full().names().collect();

        assert_eq!(names.len(), served.len(), "an operation has two rows: {names:?}");
        assert!(!served.is_empty(), "the table serves nothing");
        assert!(served.is_subset(&known), "a row names an unknown operation: {:?}", &served - &known);
        for operation in &known {
            assert_eq!(serves(OPERATIONS, operation), served.contains(operation), "{operation}");
        }
        assert!(
            known.iter().any(|operation| !serves(OPERATIONS, operation)),
            "the probe needs an unserved operation"
        );
    }

    #[test]
    fn directory_lookup_failure_and_absence_have_distinct_wire_errors() {
        use rustfs_gateway_types::ErrorCode;
        use rustfs_s3express::ExpressError;

        let unavailable = ExpressError::ServiceUnavailable("Directory topology unavailable".into());
        let missing = ExpressError::NoSuchBucket("logs--use1-az1--x-s3".into());
        assert_eq!(
            handler_error(express_err_to_s3_error(unavailable)).code(),
            &ErrorCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(handler_error(express_err_to_s3_error(missing)).code(), &ErrorCode::NO_SUCH_BUCKET);
    }

    #[tokio::test(start_paused = true)]
    async fn authorization_deadline_refuses_a_stalled_lookup_before_dispatch() {
        let started = tokio::time::Instant::now();
        let error = before_dispatch::<()>(std::future::pending())
            .await
            .expect_err("lookup must expire");
        assert_eq!(error.code().as_str(), "SlowDown");
        assert_eq!(started.elapsed(), rustfs_gateway::DEFAULT_STANDARD_HANDLER_DEADLINE);
        assert_eq!(before_dispatch(async { Ok(42) }).await.expect("ready"), 42);
    }

    #[test]
    fn control_waits_do_not_time_out_data_or_commit_operations() {
        for name in ["HeadBucket", "ListBuckets", "GetBucketPolicy", "GetObjectLockConfiguration"] {
            assert!(metadata_read(name), "{name}");
        }
        for name in [
            "GetObject",
            "PutObject",
            "CopyObject",
            "UploadPart",
            "CompleteMultipartUpload",
            "PutBucketPolicy",
            "RestoreObject",
        ] {
            assert!(!metadata_read(name), "{name}");
        }
    }

    fn refusal() -> HandlerError {
        HandlerError::new(rustfs_gateway_types::ErrorCode::INVALID_REQUEST, "deferred refusal")
    }

    async fn run(authorized: S3Result<()>, deferred: Option<HandlerError>) -> (Result<u8, HandlerError>, usize) {
        let executed = std::cell::Cell::new(0);
        let answer = authorized_then(authorized, deferred, || {
            executed.set(executed.get() + 1);
            async { Ok(7) }
        })
        .await;
        (answer, executed.get())
    }

    #[tokio::test]
    async fn n_a_denial_is_answered_before_a_deferred_refusal_and_nothing_executes() {
        let denied = || rustfs_s3_types::s3_error!(AccessDenied, "denied");
        let (answer, executed) = run(Err(denied()), Some(refusal())).await;
        assert_eq!(answer, Err(handler_error(denied())));
        assert_ne!(answer, Err(refusal()));
        assert_eq!(executed, 0);
    }

    #[tokio::test]
    async fn n_an_authorized_request_with_a_deferred_refusal_is_refused_and_never_executes() {
        let (answer, executed) = run(Ok(()), Some(refusal())).await;
        assert_eq!(answer, Err(refusal()));
        assert_eq!(executed, 0);
    }

    #[tokio::test]
    async fn n_a_denial_without_a_refusal_is_answered_and_nothing_executes() {
        let denied = || rustfs_s3_types::s3_error!(AccessDenied, "denied");
        let (answer, executed) = run(Err(denied()), None).await;
        assert_eq!(answer, Err(handler_error(denied())));
        assert_eq!(executed, 0);
    }

    #[tokio::test]
    async fn an_authorized_request_without_a_refusal_executes_once() {
        assert_eq!(run(Ok(()), None).await, (Ok(7), 1));
    }

    #[test]
    fn snowball_preserves_application_refusals_and_leaves_body_errors_to_verification() {
        use rustfs_gateway_types::ErrorCode;

        for code in [
            ErrorCode::ACCESS_DENIED,
            ErrorCode::INVALID_ARGUMENT,
            ErrorCode::INVALID_REQUEST,
            ErrorCode::SERVICE_UNAVAILABLE,
            ErrorCode::NO_SUCH_BUCKET,
            ErrorCode::OPERATION_ABORTED,
            ErrorCode::PRECONDITION_FAILED,
            ErrorCode::SLOW_DOWN,
            ErrorCode::INVALID_STORAGE_CLASS,
        ] {
            let error = HandlerError::new(code, "application refusal");
            assert!(preserve_partial_extract_refusal(true, error.clone()).preserves_partial_body_refusal());
            assert!(!preserve_partial_extract_refusal(false, error).preserves_partial_body_refusal());
        }
        for code in [
            ErrorCode::BAD_DIGEST,
            ErrorCode::INVALID_DIGEST,
            ErrorCode::INCOMPLETE_BODY,
            ErrorCode::REQUEST_TIMEOUT,
            ErrorCode::X_AMZ_CONTENT_SHA256_MISMATCH,
            ErrorCode::X_AMZ_CONTENT_CHECKSUM_MISMATCH,
        ] {
            let error = HandlerError::new(code, "body verification refusal");
            assert!(!preserve_partial_extract_refusal(true, error).preserves_partial_body_refusal());
        }
    }

    #[test]
    fn registration_registers_exactly_the_rows() {
        let backend = Arc::new(GatewayBackend::new(ServerContextSlot::new()));

        let registered: BTreeSet<&str> = register(OPERATIONS, ServiceBuilder::new(), &backend).registered().collect();

        assert_eq!(registered, rows(OPERATIONS).map(|row| row.name).collect());
    }

    #[test]
    fn expiration_projection_preserves_utf8_without_accepting_controls() {
        let mut headers = http::HeaderMap::new();
        preserve_opaque_header(&mut headers, rustfs_utils::http::AMZ_EXPIRATION, Some("rule-id=\"保留策略\""));
        assert_eq!(headers[rustfs_utils::http::AMZ_EXPIRATION].as_bytes(), "rule-id=\"保留策略\"".as_bytes());

        headers.clear();
        preserve_opaque_header(&mut headers, rustfs_utils::http::AMZ_EXPIRATION, Some("rule-id=\"保留\n策略\""));
        assert!(headers.is_empty());
    }

    /// An invalid header value does not alter the response status or other headers.
    #[test]
    fn a_stored_tag_a_header_cannot_hold_is_left_out_and_the_answer_stands() {
        for stored in ["a\rb", "a\nb", "a\0b"] {
            let etag = crate::app::dto_values::stored_etag(stored);
            let rendered = etag.render(rustfs_gateway_types::EtagRender::HeaderQuoted);
            let mut response = rustfs_gateway::EncodedResponse::of(200);
            response.set_header("etag", &rendered);
            response.set_header("x-amz-version-id", "null");

            assert_eq!(response.status, http::StatusCode::OK, "{stored:?}");
            assert!(response.headers.get(http::header::ETAG).is_none(), "{stored:?}");
            assert_eq!(response.headers.get("x-amz-version-id").map(|value| value.as_bytes()), Some(&b"null"[..]));
        }
    }

    #[test]
    fn an_answered_status_and_headers_reach_the_gateway_answer_unchanged_and_absent_ones_add_nothing() {
        let mut headers = http::HeaderMap::new();
        headers.append("x-amz-tagging-count", http::HeaderValue::from_static("2"));
        headers.append("x-amz-meta-repeated", http::HeaderValue::from_static("one"));
        headers.append("x-amz-meta-repeated", http::HeaderValue::from_static("two"));
        let answered = Answered {
            output: rustfs_gateway::dto::HeadBucketOutput::default(),
            status: Some(http::StatusCode::PARTIAL_CONTENT),
            headers: headers.clone(),
        };

        let (_, status, extra) = resp::<rustfs_gateway::dto::HeadBucket>(answered).into_parts();
        let (_, default_status, no_extra) =
            resp::<rustfs_gateway::dto::HeadBucket>(Answered::new(Default::default())).into_parts();

        assert_eq!((status, extra), (206, headers));
        assert_eq!(default_status, 200);
        assert!(no_extra.is_empty());
    }

    /// A `HeadBucket` success carries the bucket region on the wire, not only in the output
    /// struct: SDK region redirectors read `x-amz-bucket-region` from the response.
    #[test]
    fn head_bucket_region_is_encoded_as_the_response_header() {
        use rustfs_gateway::{Limits, MetaView, OperationCodec, TargetKind, WireRequest};

        let request = http::Request::get("http://localhost/bucket")
            .header(http::header::HOST, "localhost")
            .body(bytes::Bytes::new())
            .expect("head bucket request");
        let wire = WireRequest::accept(request, &Limits::default()).expect("wire request");
        let view = MetaView::of(&wire, TargetKind::Bucket).expect("bucket view");
        let encoded = rustfs_gateway::dto::HeadBucket::encode(
            rustfs_gateway::dto::HeadBucketOutput {
                bucket_region: "eu-west-1".to_owned(),
                ..Default::default()
            },
            &view,
            200,
        )
        .expect("HeadBucket should encode");

        assert_eq!(encoded.status, http::StatusCode::OK);
        assert_eq!(
            encoded.headers.get("x-amz-bucket-region").map(|value| value.as_bytes()),
            Some(&b"eu-west-1"[..])
        );
    }

    #[derive(Clone, Copy)]
    enum ExtraCase {
        Repeated,
        OwnedConflict,
        EncoderConflict,
    }

    struct WireAnswer(ExtraCase);
    impl Handler<rustfs_gateway::dto::HeadObject> for WireAnswer {
        async fn call(&self, _request: Req<rustfs_gateway::dto::HeadObject>) -> HandlerResult<rustfs_gateway::dto::HeadObject> {
            let mut headers = http::HeaderMap::new();
            headers.append("vary", http::HeaderValue::from_static("Origin"));
            headers.append("vary", http::HeaderValue::from_static("Access-Control-Request-Method"));
            headers.insert(
                "x-amz-restore-request-date",
                http::HeaderValue::from_static("Fri, 02 Jan 2026 03:04:05 GMT"),
            );
            match self.0 {
                ExtraCase::Repeated => {}
                ExtraCase::OwnedConflict => {
                    headers.insert("connection", http::HeaderValue::from_static("close"));
                }
                ExtraCase::EncoderConflict => {
                    headers.insert("content-type", http::HeaderValue::from_static("text/html"));
                }
            }
            object_read::head_response(Answered {
                output: crate::app::object_usecase::HeadObjectOutputFacts {
                    dto: rustfs_gateway::dto::HeadObjectOutput {
                        content_type: Some("text/plain".to_owned()),
                        content_length: Some(7),
                        ..Default::default()
                    },
                    etag: Some(crate::app::object_usecase::ResponseEtag {
                        opaque: "a\\\"b".to_owned(),
                        weak: true,
                    }),
                },
                status: Some(http::StatusCode::PARTIAL_CONTENT),
                headers,
            })
            .map_err(handler_error)
        }
    }

    async fn answered_over_socket(case: ExtraCase) -> http::Response<bytes::Bytes> {
        use http_body_util::BodyExt as _;
        use hyper_util::rt::TokioIo;
        use rustfs_gateway::{Credentials, RegionSet, SigV4Authenticator, StaticCredentials, allow_when};
        let credentials =
            Arc::new(StaticCredentials::new().with(Credentials::new("answeredkey", b"answered-fixture-secret").unwrap()));
        let service = Arc::new(
            ServiceBuilder::new()
                .authenticator(SigV4Authenticator::new(credentials, RegionSet::new(["us-east-1"]).unwrap()))
                .authorizer(allow_when(|_| true))
                .register::<rustfs_gateway::dto::HeadObject, _>(Arc::new(WireAnswer(case)))
                .build()
                .unwrap(),
        );
        let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))
            .await
            .unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            hyper::server::conn::http1::Builder::new()
                .keep_alive(false)
                .serve_connection(
                    TokioIo::new(socket),
                    hyper::service::service_fn(move |request| {
                        let service = Arc::clone(&service);
                        async move { Ok::<_, std::convert::Infallible>(service.call(request).await) }
                    }),
                )
                .await
                .unwrap();
        });
        let socket = tokio::net::TcpStream::connect(address).await.unwrap();
        let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(socket)).await.unwrap();
        let client = tokio::spawn(connection);
        let request = test_support::signed_request(
            test_support::Signed::Header,
            http::Method::HEAD,
            "/bucket/key",
            "",
            "answeredkey",
            "answered-fixture-secret",
        );
        let response = sender.send_request(request).await.unwrap();
        let (parts, body) = response.into_parts();
        let body = body.collect().await.unwrap().to_bytes();
        drop(sender);
        server.await.unwrap();
        client.await.unwrap().unwrap();
        http::Response::from_parts(parts, body)
    }

    #[tokio::test]
    async fn answered_headers_and_conflicts_are_observed_on_the_socket() {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            for (case, status) in [
                (ExtraCase::Repeated, 206),
                (ExtraCase::OwnedConflict, 500),
                (ExtraCase::EncoderConflict, 500),
            ] {
                assert_answered_case(case, status).await;
            }
        })
        .await
        .expect("socket exchange completes");
    }
    async fn assert_answered_case(case: ExtraCase, status: u16) {
        let response = answered_over_socket(case).await;
        assert_eq!(response.status().as_u16(), status);
        assert!(response.body().is_empty(), "HEAD never delivers an entity body");
        if status == 206 {
            assert_eq!(
                response
                    .headers()
                    .get_all("vary")
                    .iter()
                    .map(|v| v.as_bytes())
                    .collect::<Vec<_>>(),
                [b"Origin".as_slice(), b"Access-Control-Request-Method".as_slice()]
            );
            assert_eq!(response.headers()["x-amz-restore-request-date"], "Fri, 02 Jan 2026 03:04:05 GMT");
            assert_eq!(response.headers()["content-type"], "text/plain");
            assert_eq!(response.headers()["etag"].as_bytes(), b"W/\"a\\\"b\"");
        } else {
            assert!(
                response.headers().get("x-amz-restore-request-date").is_none(),
                "extras do not leak onto the refusal"
            );
        }
    }

    #[tokio::test]
    async fn answered_raw_headers_are_observed_on_the_socket() {
        tokio::time::timeout(std::time::Duration::from_secs(10), assert_answered_case(ExtraCase::Repeated, 206))
            .await
            .expect("socket exchange completes");
    }

    #[tokio::test]
    async fn answered_transport_header_conflict_is_rejected_on_the_socket() {
        tokio::time::timeout(std::time::Duration::from_secs(10), assert_answered_case(ExtraCase::OwnedConflict, 500))
            .await
            .expect("socket exchange completes");
    }

    #[tokio::test]
    async fn answered_encoder_header_conflict_is_rejected_on_the_socket() {
        tokio::time::timeout(std::time::Duration::from_secs(10), assert_answered_case(ExtraCase::EncoderConflict, 500))
            .await
            .expect("socket exchange completes");
    }
}
