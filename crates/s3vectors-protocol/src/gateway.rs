// Copyright 2026 RustFS Team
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

//! Gateway routing and adapters for the independently configured S3 Vectors service.

use super::{ErrorCode, Operation, ProtocolError, Request, Response, Route};
use bytes::Bytes;
use http::{Method, Response as HttpResponse};
use rustfs_gateway::sig::{SigFamily, SigLocation};
use rustfs_gateway::{
    AuthRequirement, Body, BoxFuture, CodecError, DerivedResourceError, EncodedResponse, Handler, HandlerDeadlineClass,
    HandlerResult, MetaView, NoDerived, Operation as GatewayOperation, OperationCodec, OperationFloor, OperationSpec, Predicate,
    Req, RequestBody, RequestBodyMode, RequestContextView, ResourceShape, Resp, ResponseBody, ServiceBuilder, SigService,
};
use rustfs_gateway_core::{ClaimedRoute, ClaimedRow, Dialect, DialectError, DialectOverlay, DialectRoute, OverlayRow, PathClaim};
use std::sync::Arc;

// The protocol constant is a fixed 20 MiB limit and fits in u64.
pub const MAX_BODY_BYTES: u64 = super::MAX_REQUEST_BODY_BYTES as u64;
const SERVICE: SigService = SigService::S3Vectors;
const EVIDENCE: &[&str] = &[
    "https://github.com/boto/botocore/blob/d35cf0069c50e5234db964ba441221409cfa79f9/botocore/data/s3vectors/2025-07-15/service-2.json",
];

/// The application must implement both methods using its real IAM and Vector Service.
/// Authorization must include current policies, resource policy, STS and additional actions.
/// The authorization value binds the verified caller and this exact request's resource facts.
pub trait VectorGatewayService: Send + Sync + 'static {
    type Authorization: Send;
    fn authorize<'a>(
        &'a self,
        context: &'a RequestContextView,
        request: &'a Request,
    ) -> BoxFuture<'a, Result<Self::Authorization, ProtocolError>>;
    fn execute<'a>(
        &'a self,
        authorization: Self::Authorization,
        request: Request,
    ) -> BoxFuture<'a, Result<Response, ProtocolError>>;
    fn execute_http<'a>(
        &'a self,
        authorization: Self::Authorization,
        request: Request,
    ) -> BoxFuture<'a, Result<HttpResponse<Vec<u8>>, ProtocolError>> {
        Box::pin(async move { self.execute(authorization, request).await?.into_response() })
    }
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

struct Action<const N: usize>;

const fn spec(name: &'static str) -> OperationSpec {
    OperationSpec::builder(name, 200, None)
        .handler_deadline_class(HandlerDeadlineClass::Standard)
        .auth(AuthRequirement::new(name, ResourceShape::Service))
        .build()
}

/// The independent service's early gate only admits operations this backend handles.
/// Application IAM authorization still runs for every admitted request.
pub fn serves(operation: &str) -> bool {
    NAMES.contains(&operation)
}

const OPERATIONS: [Operation; Operation::ALL.len()] = Operation::ALL;

impl<const N: usize> GatewayOperation for Action<N> {
    const NAME: &'static str = NAMES[N];
    type Input = Bytes;
    type Output = HttpResponse<Vec<u8>>;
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

impl<S: VectorGatewayService, const N: usize> Handler<Action<N>> for Backend<S> {
    async fn call(&self, request: Req<Action<N>>) -> HandlerResult<Action<N>> {
        let response = match self.dispatch_http::<N>(&request).await {
            Ok(response) => response,
            Err(error) => error.into_response(),
        };
        let status = response.status().as_u16();
        Ok(Resp::with_status(response, status))
    }
}

impl<S: VectorGatewayService> Backend<S> {
    fn dispatch_http<'a, const N: usize>(
        &'a self,
        request: &'a Req<Action<N>>,
    ) -> BoxFuture<'a, Result<HttpResponse<Vec<u8>>, ProtocolError>> {
        Box::pin(async move {
            let context = request.context();
            let principal = context.principal().ok_or_else(access_denied)?;
            let scope = principal.verified_scope().ok_or_else(access_denied)?;
            if principal.scheme().family() != SigFamily::V4
                || !matches!(principal.scheme().location(), SigLocation::Header | SigLocation::Query)
                || principal.scheme().service() != SERVICE
                || scope.service() != "s3vectors"
                || scope.region() != self.region
            {
                return Err(access_denied());
            }
            let route = Route::recognize(context.method(), context.raw_path())
                .filter(|route| route.operation() == OPERATIONS[N])
                .ok_or_else(|| ProtocolError::validation("request", "Unknown operation route"))?;
            let input = route.parse(Some(context.raw_query()), request.input(), &self.region)?;
            let authorization = self.service.authorize(context, &input).await?;
            self.service.execute_http(authorization, input).await
        })
    }
}

fn access_denied() -> ProtocolError {
    ProtocolError::new(ErrorCode::AccessDenied, "Access denied")
}

/// Replace a classified error in place, retaining every transport extension and trace header.
/// The caller owns classification; this function never infers an error type from HTTP status.
pub fn replace_error_response(response: &mut HttpResponse<Body>, error: ProtocolError) {
    let (parts, body) = error.into_response().into_parts();
    *response.status_mut() = parts.status;
    let body_len = body.len();
    *response.body_mut() = Body::from(body);
    for name in [
        http::header::CONTENT_LENGTH,
        http::header::CONTENT_ENCODING,
        http::header::TRANSFER_ENCODING,
        http::header::TRAILER,
    ] {
        response.headers_mut().remove(name);
    }
    response.headers_mut().extend(parts.headers);
    if let Ok(length) = http::HeaderValue::from_str(&body_len.to_string()) {
        response.headers_mut().insert(http::header::CONTENT_LENGTH, length);
    }
}

// The overlay is a separate, reviewable record. DialectBuilder checks it
// against the executable routes, including the exact selector text.
const fn overlay_row(name: &'static str, selector: &'static str) -> OverlayRow {
    OverlayRow {
        name,
        precedence: 50,
        selector,
        action: name,
        resource: ResourceShape::Service,
        success_status: 200,
        anonymous: false,
        evidence: EVIDENCE,
    }
}

static OVERLAY: DialectOverlay = DialectOverlay {
    name: "rustfs-s3vectors",
    vendor: "s3vectors",
    claims: &[PathClaim {
        prefix: "/tags",
        reason: "The dedicated S3 Vectors service owns tag resource routes.",
        evidence: EVIDENCE,
    }],
    operations: &[
        overlay_row("s3vectors:CreateIndex", r#"Method(POST) ∧ PathLiteral("/CreateIndex")"#),
        overlay_row("s3vectors:CreateVectorBucket", r#"Method(POST) ∧ PathLiteral("/CreateVectorBucket")"#),
        overlay_row("s3vectors:DeleteIndex", r#"Method(POST) ∧ PathLiteral("/DeleteIndex")"#),
        overlay_row("s3vectors:DeleteVectorBucket", r#"Method(POST) ∧ PathLiteral("/DeleteVectorBucket")"#),
        overlay_row(
            "s3vectors:DeleteVectorBucketPolicy",
            r#"Method(POST) ∧ PathLiteral("/DeleteVectorBucketPolicy")"#,
        ),
        overlay_row("s3vectors:DeleteVectors", r#"Method(POST) ∧ PathLiteral("/DeleteVectors")"#),
        overlay_row("s3vectors:GetIndex", r#"Method(POST) ∧ PathLiteral("/GetIndex")"#),
        overlay_row("s3vectors:GetVectorBucket", r#"Method(POST) ∧ PathLiteral("/GetVectorBucket")"#),
        overlay_row(
            "s3vectors:GetVectorBucketPolicy",
            r#"Method(POST) ∧ PathLiteral("/GetVectorBucketPolicy")"#,
        ),
        overlay_row("s3vectors:GetVectors", r#"Method(POST) ∧ PathLiteral("/GetVectors")"#),
        overlay_row("s3vectors:ListIndexes", r#"Method(POST) ∧ PathLiteral("/ListIndexes")"#),
        overlay_row("s3vectors:ListTagsForResource", r#"PathTemplate("/tags/{+resource_arn}") ∧ Method(GET)"#),
        overlay_row("s3vectors:ListVectorBuckets", r#"Method(POST) ∧ PathLiteral("/ListVectorBuckets")"#),
        overlay_row("s3vectors:ListVectors", r#"Method(POST) ∧ PathLiteral("/ListVectors")"#),
        overlay_row(
            "s3vectors:PutVectorBucketDefaultIndexMode",
            r#"Method(POST) ∧ PathLiteral("/PutVectorBucketDefaultIndexMode")"#,
        ),
        overlay_row(
            "s3vectors:PutVectorBucketPolicy",
            r#"Method(POST) ∧ PathLiteral("/PutVectorBucketPolicy")"#,
        ),
        overlay_row("s3vectors:PutVectors", r#"Method(POST) ∧ PathLiteral("/PutVectors")"#),
        overlay_row("s3vectors:QueryVectors", r#"Method(POST) ∧ PathLiteral("/QueryVectors")"#),
        overlay_row("s3vectors:TagResource", r#"PathTemplate("/tags/{+resource_arn}") ∧ Method(POST)"#),
        overlay_row("s3vectors:UntagResource", r#"PathTemplate("/tags/{+resource_arn}") ∧ Method(DELETE)"#),
        overlay_row("s3vectors:UpdateIndexMode", r#"Method(POST) ∧ PathLiteral("/UpdateIndexMode")"#),
        overlay_row(
            "s3vectors:UpdateMetadataConfiguration",
            r#"Method(POST) ∧ PathLiteral("/UpdateMetadataConfiguration")"#,
        ),
    ],
};

macro_rules! declare_route {
    ($builder:ident, $name:ident) => {{
        const PATH: &str = concat!("/", stringify!($name));
        const SELECTOR: &[Predicate] = &[Predicate::Method(Method::POST), Predicate::PathLiteral(PATH)];
        $builder.declare::<Action<{ Operation::$name as usize }>>(DialectRoute {
            precedence: 50,
            selector: SELECTOR,
            path_shape: PATH,
            shadows: &[],
        })
    }};
    ($builder:ident, $name:ident, $method:ident) => {{
        const ROWS: &[ClaimedRow] = &[ClaimedRow {
            template: "/tags/{+resource_arn}",
            selector: &[Predicate::Method(Method::$method)],
        }];
        $builder.declare_claimed::<Action<{ Operation::$name as usize }>>(ClaimedRoute {
            precedence: 50,
            rows: ROWS,
            shadows: &[],
            bucket_param: None,
        })
    }};
}

macro_rules! define_gateway {
    ($($name:ident($input:ty, $output:ty) $(tags($method:ident))?),+ $(,)?) => {
        const NAMES: [&str; Operation::ALL.len()] = [$(concat!("s3vectors:", stringify!($name)),)+];
        static SPECS: [OperationSpec; Operation::ALL.len()] = [$(spec(NAMES[Operation::$name as usize]),)+];
        static FLOORS: [OperationFloor; Operation::ALL.len()] = [
            $(OperationFloor::builtin_presigned(NAMES[Operation::$name as usize], SERVICE).require_sigv4_under_every_policy(),)+
        ];

        pub fn dialect() -> Result<Dialect, Vec<DialectError>> {
            let builder = Dialect::assemble_for_service(&OVERLAY, SERVICE);
            $(let builder = declare_route!(builder, $name $(, $method)?);)+
            builder.build()
        }

        pub fn register<S: VectorGatewayService>(
            builder: ServiceBuilder,
            backend: Arc<Backend<S>>,
        ) -> Result<ServiceBuilder, Vec<DialectError>> {
            let builder = builder.max_buffered_body_bytes(MAX_BODY_BYTES).dialect(&dialect()?);
            Ok(builder$(.register::<Action<{ Operation::$name as usize }>, _>(Arc::clone(&backend)))+)
        }
    };
}

vector_operations!(define_gateway);

#[cfg(test)]
#[path = "gateway_tests.rs"]
mod tests;
