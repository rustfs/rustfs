// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Independent S3 Vectors Gateway assembly and live application readiness.

use super::gateway_stack::{ServerIam, attach_host_facts, live_root, service_config};
use crate::app::vector_usecase::{AuthorizedVectorRequest, DefaultVectorUsecase, s3vectors_enabled_from_env};
use crate::runtime_sources::ServerContextSlot;
use crate::vector::{
    lance::ManifestIoLimits,
    protocol::{
        ProtocolError, Request, Response,
        gateway::{Backend, VectorGatewayService, register, serves},
        gateway_error_bridge::{map_gateway_error, typed_error_filter},
    },
};
use rustfs_gateway::{BoxFuture, Decision, MintedTraces, RegionSet, ServiceBuilder, SigService, SigV4Authenticator, decide_with};
use rustfs_gateway_adapter::{IamCredentials, RootCredentials};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use tower::{Service, ServiceExt};

pub(crate) struct VectorAssembly {
    pub(crate) server_ctx: Arc<ServerContextSlot>,
    pub(crate) root_access_key: String,
    pub(crate) root_secret_key: String,
    pub(crate) region: Option<String>,
    pub(crate) body_read_timeout: Duration,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum VectorAssemblyError {
    #[error("Vector root credentials cannot verify signatures: {0}")]
    RootCredentials(#[from] rustfs_gateway_adapter::RootCredentialsError),
    #[error("region {region:?} cannot be a Vector signing region")]
    Region { region: String },
    #[error("Vector service refused its assembly: {0:?}")]
    Service(rustfs_gateway::AssemblyError),
    #[error("Vector dialect assembly failed: {0:?}")]
    Dialect(Vec<rustfs_gateway_core::DialectError>),
}

#[derive(Clone)]
pub(crate) struct VectorGateway<G = rustfs_gateway::S3Service> {
    service: G,
    server_ctx: Arc<ServerContextSlot>,
}

impl<G> VectorGateway<G> {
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
                return ProtocolError::new(
                    crate::vector::protocol::ErrorCode::ServiceUnavailable,
                    "Vector service is unavailable",
                )
                .into_response()
                .map(|body| rustfs_gateway::Body::from(bytes::Bytes::from(body)));
            }
            if unsupported_identity {
                return unsupported_identity_response();
            }
            match self.service.oneshot(request).await {
                Ok(response) => response,
                Err(never) => match never {},
            }
        }
    }
}

fn unsupported_identity_response() -> http::Response<rustfs_gateway::Body> {
    ProtocolError::new(crate::vector::protocol::ErrorCode::AccessDenied, "Access denied")
        .into_response()
        .map(|body| rustfs_gateway::Body::from(bytes::Bytes::from(body)))
}

fn vector_service_unavailable_response() -> http::Response<super::http::EdgeBody> {
    ProtocolError::new(crate::vector::protocol::ErrorCode::ServiceUnavailable, "Vector service is unavailable")
        .into_response()
        .map(|body| super::http::EdgeBody::from(bytes::Bytes::from(body)))
}

pub(crate) fn assemble(
    assembly: VectorAssembly,
    limits: ManifestIoLimits,
    max_write_attempts: NonZeroUsize,
) -> Result<VectorGateway, VectorAssemblyError> {
    RootCredentials::new(&assembly.root_access_key, &assembly.root_secret_key, &assembly.root_secret_key)?;
    let region = assembly.region.as_deref().unwrap_or(rustfs_config::RUSTFS_REGION);
    let regions = RegionSet::new([region]).map_err(|_| VectorAssemblyError::Region {
        region: region.to_owned(),
    })?;
    let iam = Arc::new(ServerIam {
        server_ctx: assembly.server_ctx.clone(),
    });
    let root = Arc::new(live_root(assembly.server_ctx.clone()));
    let authenticator =
        SigV4Authenticator::new(Arc::new(IamCredentials::new(iam, root)), regions).verify_paths_double_encoded_under(&["/tags"]);
    let builder = ServiceBuilder::for_service(SigService::S3Vectors)
        .authenticator(authenticator)
        .authorizer(decide_with(|request| {
            if serves(request.operation) {
                Decision::Allow
            } else {
                Decision::Deny
            }
        }))
        .trace_source(MintedTraces::with_uuid_request_ids())
        .stage_filter(typed_error_filter(map_gateway_error));
    let (builder, _) = builder.config(service_config(
        assembly.body_read_timeout,
        rustfs_gateway::DEFAULT_MAX_BUFFERED_BODY_BYTES,
    ));
    let usecase = LiveVectorUsecase {
        server: assembly.server_ctx.clone(),
        limits,
        max_write_attempts,
    };
    let service = register(builder, Arc::new(Backend::new(usecase, region.to_owned())))
        .map_err(VectorAssemblyError::Dialect)?
        .build()
        .map_err(VectorAssemblyError::Service)?;
    Ok(VectorGateway {
        service,
        server_ctx: assembly.server_ctx,
    })
}

/// HTTP listeners exist before IAM installation. Resolve the application for each request,
/// and retain that same use case together with its authorization for execution.
struct LiveVectorUsecase {
    server: Arc<ServerContextSlot>,
    limits: ManifestIoLimits,
    max_write_attempts: NonZeroUsize,
}

impl VectorGatewayService for LiveVectorUsecase {
    type Authorization = (DefaultVectorUsecase, AuthorizedVectorRequest);

    fn authorize<'a>(
        &'a self,
        context: &'a rustfs_gateway::RequestContextView,
        request: &'a Request,
    ) -> BoxFuture<'a, Result<Self::Authorization, ProtocolError>> {
        Box::pin(async move {
            let usecase = DefaultVectorUsecase::new(self.server.clone(), self.limits, self.max_write_attempts)?;
            let authorization = usecase.authorize(context, request).await?;
            Ok((usecase, authorization))
        })
    }

    fn execute<'a>(
        &'a self,
        (usecase, authorization): Self::Authorization,
        request: Request,
    ) -> BoxFuture<'a, Result<Response, ProtocolError>> {
        Box::pin(async move { usecase.execute(authorization, request).await })
    }
}

pin_project_lite::pin_project! {
    #[project = VectorDispatchFutureProj]
    pub(crate) enum VectorDispatchFuture<F, R, E> {
        S3 {
            #[pin]
            future: F,
        },
        Ready {
            response: Option<Result<R, E>>,
        },
        Vector {
            #[pin]
            future: std::pin::Pin<Box<dyn Future<Output = Result<R, E>> + Send>>,
        },
    }
}

impl<F, R, E> Future for VectorDispatchFuture<F, R, E>
where
    F: Future<Output = Result<R, E>>,
{
    type Output = Result<R, E>;

    fn poll(self: std::pin::Pin<&mut Self>, context: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        match self.project() {
            VectorDispatchFutureProj::S3 { future } => future.poll(context),
            VectorDispatchFutureProj::Ready { response } => {
                std::task::Poll::Ready(response.take().expect("ready response polled after completion"))
            }
            VectorDispatchFutureProj::Vector { future } => future.poll(context),
        }
    }
}

/// Dispatches `s3vectors`-scoped requests to [`VectorGateway`] while preserving the
/// ordinary S3 service and its readiness/backpressure behavior. Assembly failures fail
/// closed for Vector requests without preventing ordinary S3 startup.
#[derive(Clone)]
pub(crate) struct VectorDispatch<S, G = rustfs_gateway::S3Service> {
    s3: S,
    vector: Result<VectorGateway<G>, Arc<VectorAssemblyError>>,
    enabled: bool,
}

impl<S, G> VectorDispatch<S, G> {
    pub(crate) fn new(s3: S, vector: Result<VectorGateway<G>, VectorAssemblyError>) -> Self {
        let enabled = s3vectors_enabled_from_env();
        if let Err(err) = &vector {
            tracing::error!(
                error = %err,
                "S3 Vectors gateway assembly failed; Vector requests will return 503"
            );
        }
        Self {
            s3,
            vector: vector.map_err(Arc::new),
            enabled,
        }
    }
}

impl<S, G, B> Service<http::Request<B>> for VectorDispatch<S, G>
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
    type Future = VectorDispatchFuture<S::Future, Self::Response, Self::Error>;

    fn poll_ready(&mut self, context: &mut std::task::Context<'_>) -> std::task::Poll<Result<(), Self::Error>> {
        self.s3.poll_ready(context)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        if !claims_vector_service(&request) {
            return VectorDispatchFuture::S3 {
                future: self.s3.call(request),
            };
        }
        if !self.enabled {
            return VectorDispatchFuture::Ready {
                response: Some(Ok(vector_service_unavailable_response())),
            };
        }
        let vector = match &self.vector {
            Ok(vector) => vector,
            Err(_) => {
                return VectorDispatchFuture::Ready {
                    response: Some(Ok(vector_service_unavailable_response())),
                };
            }
        };
        let response = vector.clone().call(request);
        VectorDispatchFuture::Vector {
            future: Box::pin(async move { Ok(response.await.map(super::http::EdgeBody::new)) }),
        }
    }
}

/// The credential scope is an untrusted routing hint; Gateway verifies it before dispatch.
/// Tag paths alone cannot identify the service because `tags` is a valid S3 bucket name.
fn claims_vector_service<B>(request: &http::Request<B>) -> bool {
    claims_scope_service(request, "s3vectors")
}

/// Whether the request's credential scope names `service`, as the header or presigned form spells
/// it. The dispatchers for the independent non-S3 services route on this hint and let the gateway
/// verify the signature before any handler runs.
pub(crate) fn claims_scope_service<B>(request: &http::Request<B>, service: &str) -> bool {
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

    fn names_service_bytes(credential: &[u8], service: &[u8]) -> bool {
        let mut components = credential.split(|&b| b == b'/');
        matches!(
            (
                components.next(),
                components.next(),
                components.next(),
                components.next(),
                components.next(),
                components.next()
            ),
            (Some(_), Some(_), Some(_), Some(found), Some(b"aws4_request"), None) if found == service
        )
    }

    fn header_claims_service(value: &http::HeaderValue, service: &str) -> bool {
        let Some(rest) = value.as_bytes().strip_prefix(b"AWS4-HMAC-SHA256 ") else {
            return false;
        };
        let service_bytes = service.as_bytes();
        for field in rest.split(|&b| b == b',') {
            if let Some(credential) = field.trim_ascii().strip_prefix(b"Credential=")
                && names_service_bytes(credential, service_bytes)
            {
                return value.to_str().is_ok();
            }
        }
        false
    }

    let mut auth_headers = request.headers().get_all(http::header::AUTHORIZATION).iter();
    if let Some(first) = auth_headers.next() {
        return header_claims_service(first, service) || auth_headers.any(|value| header_claims_service(value, service));
    }
    request.uri().query().is_some_and(|query| {
        (query.contains("X-Amz-Credential") || query.contains('%'))
            && query.split('&').any(|pair| {
                let Some((key, _)) = pair.split_once('=') else { return false };
                (key == "X-Amz-Credential" || key.contains('%'))
                    && rustfs_gateway::sig::RawQuery::new(pair)
                        .decoded_value("X-Amz-Credential")
                        .ok()
                        .flatten()
                        .as_deref()
                        .is_some_and(|credential| names_service(credential, service))
            })
    })
}

#[cfg(test)]
mod tests;
