// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Independent AWS S3 Tables control-plane gateway assembly and live application dispatch.
//!
//! Responsible for: assembling the `s3tables`-scoped gateway service over
//! [`rustfs_s3tables_protocol::s3tables`], resolving verified request identity into a
//! [`RequestEnvelope`], delegating table-bucket operations to the table control-plane use case,
//! and dispatching `s3tables` `/buckets` requests while ordinary S3 requests keep the S3 stack.

use super::gateway_stack::{ServerIam, attach_host_facts, live_root, service_config};
use crate::admin::handlers::table_catalog::control_plane as tables;
use crate::app::RequestEnvelope;
use crate::runtime_sources::ServerContextSlot;
use crate::storage_api::server::http::access::{VerifiedSignature, resolve_req_info};
use rustfs_gateway::sig::SigLocation;
use rustfs_gateway::{
    Body, BoxFuture, Decision, HandlerError, MintedTraces, RegionSet, RequestContextView, ServiceBuilder, SigV4Authenticator,
    decide_with,
};
use rustfs_gateway_adapter::{IamCredentials, RootCredentials};
use rustfs_gateway_core::DialectError;
use rustfs_s3_types::S3Error;
use rustfs_s3tables_protocol::s3tables::{
    Backend, CreateTableBucketResponse, ListTableBucketsResponse, MAX_BODY_BYTES, SERVICE, TableBucketError,
    TablesGatewayService, TablesRequest, TablesResponse, access_denied, bad_request, claims_tables_control_plane, internal,
    not_found, register, rest_json_error, serves,
};
#[cfg(test)]
pub(crate) use rustfs_s3tables_protocol::s3tables::dialect;
use std::sync::Arc;
use std::time::Duration;
use tower::{Service, ServiceExt};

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

struct LiveTablesUsecase {
    server_ctx: Arc<ServerContextSlot>,
}

impl TablesGatewayService for LiveTablesUsecase {
    type Caller = (RequestEnvelope, rustfs_credentials::Credentials, bool);

    fn resolve_caller<'a>(&'a self, context: &'a RequestContextView) -> BoxFuture<'a, Result<Self::Caller, HandlerError>> {
        Box::pin(async move {
            let scheme = context.principal().ok_or_else(access_denied)?.scheme();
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
            let credentials = info.cred.ok_or_else(access_denied)?;
            Ok((envelope, credentials, info.is_owner))
        })
    }

    fn execute<'a>(
        &'a self,
        (envelope, credentials, is_owner): Self::Caller,
        region: &'a str,
        request: TablesRequest,
    ) -> BoxFuture<'a, Result<TablesResponse, TableBucketError>> {
        Box::pin(async move {
            match request {
                TablesRequest::CreateTableBucket(input) => {
                    let created = tables::create_table_bucket(&envelope, &credentials, is_owner, region, &input.name).await?;
                    Ok(TablesResponse::CreateTableBucket(CreateTableBucketResponse {
                        arn: created.arn,
                    }))
                }
                TablesRequest::ListTableBuckets(query) => {
                    if !query.include_customer {
                        // `type=aws` has no RustFS-owned table buckets, but the
                        // shortcut still authorizes like the real listing does.
                        tables::authorize_list_table_buckets(&envelope, &credentials, is_owner).await?;
                        return Ok(TablesResponse::ListTableBuckets(ListTableBucketsResponse {
                            table_buckets: Vec::new(),
                            continuation_token: None,
                        }));
                    }
                    let (table_buckets, continuation_token) = tables::list_table_buckets(
                        &envelope,
                        &credentials,
                        is_owner,
                        region,
                        query.prefix.as_deref(),
                        query.continuation_token.as_deref(),
                        query.max_buckets,
                    )
                    .await?;
                    Ok(TablesResponse::ListTableBuckets(ListTableBucketsResponse {
                        table_buckets,
                        continuation_token,
                    }))
                }
                TablesRequest::GetTableBucket { name } => {
                    let bucket = tables::get_table_bucket(&envelope, &credentials, is_owner, region, &name).await?;
                    Ok(TablesResponse::GetTableBucket(bucket))
                }
                TablesRequest::DeleteTableBucket { name } => {
                    tables::delete_table_bucket(&envelope, &credentials, is_owner, &name).await?;
                    Ok(TablesResponse::DeleteTableBucket)
                }
            }
        })
    }
}

/// The shared identity resolver speaks `S3Error`; keep its 400/403 class and
/// never echo its internal message into the S3 Tables response.
fn request_identity_error(error: S3Error) -> HandlerError {
    match error.status_code().map(|status| status.as_u16()) {
        Some(400) => bad_request("the request identity is invalid".to_owned()),
        Some(401) | Some(403) => access_denied(),
        Some(404) => not_found("the request identity was not found".to_owned()),
        _ => internal("request identity resolution failed".to_owned()),
    }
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
                Decision::Allow
            } else {
                Decision::Deny
            }
        }))
        .trace_source(MintedTraces::with_uuid_request_ids())
        .max_buffered_body_bytes(MAX_BODY_BYTES);
    let (builder, _) = builder.config(service_config(assembly.body_read_timeout, MAX_BODY_BYTES));
    let usecase = LiveTablesUsecase {
        server_ctx: Arc::clone(&assembly.server_ctx),
    };
    let service = register(builder, Arc::new(Backend::new(usecase, region.to_owned())))
        .map_err(TablesAssemblyError::Dialect)?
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

fn tables_service_unavailable_response() -> http::Response<super::http::EdgeBody> {
    rest_json_error(
        http::StatusCode::SERVICE_UNAVAILABLE,
        "InternalServerErrorException",
        "S3 Tables service is unavailable",
    )
    .map(|body| super::http::EdgeBody::from(bytes::Bytes::from(body)))
}

#[cfg(test)]
mod tests;
