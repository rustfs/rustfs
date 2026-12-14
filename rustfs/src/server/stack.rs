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

//! The S3 protocol stack one server runs (rustfs/backlog#2734 T2.5).
//!
//! Responsible for: [`S3StackService`], the service mounted under the middleware. A request to a
//! website host is answered by the website service before any other routing; console static
//! requests and signed system-status reads use their native services; every other route the
//! admin router claims goes to the control-plane host, and every remaining request is the gateway
//! S3 service's.
//! NOT responsible for: assembling the stack (`server/gateway_stack.rs`), or the middleware around
//! it (`server/http.rs`).
//! Upstream: `server/http.rs`. Downstream: the native website and console, the gateway stack and
//! its control-plane host.
//!
//! This file names no stack's types: it is generic over the services with one response
//! type, so `server/http.rs` decides what they are and how their bodies meet.

use crate::admin::router::{NATIVE_ADMIN_READS, claims_native_console_route, claims_route};
use crate::server::is_admin_path;
use http::uri::PathAndQuery;
use http::{Method, Request, Uri};
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use tower::Service;

/// The native admin service accepts exact signed-read routes. Object Lambda keeps precedence
/// when its selector also matches the same path.
pub(super) fn claims_native_admin_read(method: &Method, uri: &Uri) -> bool {
    let path = uri.path();
    method == Method::GET
        && is_admin_path(path)
        && NATIVE_ADMIN_READS
            .iter()
            .any(|row| row.method == method.as_str() && row.query.is_none() && (path == row.path || Some(path) == row.alias))
        && !crate::admin::router::is_object_lambda_request(method, uri)
}

/// Marker trait for services whose `poll_ready` unconditionally returns `Poll::Ready(Ok(()))`
/// without mutating state or registering a waker.
///
/// Only types implementing this marker may opt into [`S3StackService::with_stateless_ready`],
/// which avoids detaching the shared `Arc<GatewayServices>` via `Arc::make_mut` on every request.
#[cfg(any(test, not(feature = "corpus-record")))]
pub(crate) trait StatelessReadyService {}

/// The S3 service of one server: the gateway stack with its website and control-plane services.
///
/// The route table is shared behind an `Arc` so cloning `S3StackService` across the outer Tower
/// middleware stack costs a single reference-count bump instead of cloning every mounted host.
/// By default (`stateless_ready == false`), `poll_ready` and `call` detach once via `Arc::make_mut`
/// so Tower readiness and dispatch run on the same mutable `GatewayServices` instance. When every
/// mounted host implements [`StatelessReadyService`] and [`Self::with_stateless_ready`] is enabled,
/// `call` clones only the selected target host without cloning the rest of the route table.
pub(crate) struct S3StackService<G, C = G, W = G> {
    services: Arc<GatewayServices<G, C, W>>,
    stateless_ready: bool,
}

impl<G, C, W> Clone for S3StackService<G, C, W> {
    fn clone(&self) -> Self {
        Self {
            services: Arc::clone(&self.services),
            stateless_ready: self.stateless_ready,
        }
    }
}

/// The encoded path selected for S3, without the pre-authentication query.
#[derive(Clone)]
pub(super) struct OriginalS3Path(pub(super) PathAndQuery);

/// The URI authority selected for S3, used to synthesize `Host` when HTTP/2 or HTTP/3 omits it.
#[derive(Clone)]
pub(super) struct OriginalS3Authority(pub(super) http::uri::Authority);

impl OriginalS3Path {
    fn from_uri(uri: &http::Uri) -> Option<Self> {
        let target = uri.path_and_query()?;
        if target.query().is_none() {
            return Some(Self(target.clone()));
        }
        target.path().parse().ok().map(Self)
    }
}

/// Whether a request's target and `Host` select the service it is paired with.
pub(crate) type HostClaim = Arc<dyn Fn(&http::Uri, &http::HeaderMap) -> bool + Send + Sync>;

/// The gateway S3 service, the website host, and the hosts of the routes the admin router claims.
#[derive(Clone)]
struct GatewayServices<G, C, W> {
    s3: G,
    native_website: Option<(HostClaim, W)>,
    native_console: Option<C>,
    reserved_console: Option<G>,
    native_admin: Option<G>,
    control_plane: Option<G>,
}

impl<G> S3StackService<G> {
    /// The stack around the gateway S3 service `s3`, with no other host attached yet.
    pub(crate) fn new(s3: G) -> Self {
        Self {
            services: Arc::new(GatewayServices {
                s3,
                native_website: None,
                native_console: None,
                reserved_console: None,
                native_admin: None,
                control_plane: None,
            }),
            stateless_ready: false,
        }
    }
}

impl<G, C, W> S3StackService<G, C, W>
where
    G: Clone,
    C: Clone,
    W: Clone,
{
    fn into_services(self) -> GatewayServices<G, C, W> {
        Arc::unwrap_or_clone(self.services)
    }

    /// Marks every mounted host as having an unconditional `Poll::Ready(Ok(()))` readiness check,
    /// avoiding full-table `Arc::make_mut` detachment on per-request `Oneshot` clones.
    ///
    /// Type-changing host builders (`with_native_console`, `with_native_website`) reset this flag
    /// so callers must re-opt in whenever `C` or `W` changes.
    #[cfg(any(test, not(feature = "corpus-record")))]
    pub(crate) fn with_stateless_ready(mut self) -> Self
    where
        G: StatelessReadyService,
        C: StatelessReadyService,
        W: StatelessReadyService,
    {
        self.stateless_ready = true;
        self
    }

    /// Enables [`Self::with_stateless_ready`] in standard builds where `s3` is not wrapped by the
    /// stateful corpus-recording middleware.
    #[cfg(not(feature = "corpus-record"))]
    pub(crate) fn with_production_ready_policy(self) -> Self
    where
        G: StatelessReadyService,
        C: StatelessReadyService,
        W: StatelessReadyService,
    {
        self.with_stateless_ready()
    }

    /// Keeps stateful `poll_ready` delegation when `corpus-record` wraps `s3` in `Either`.
    #[cfg(feature = "corpus-record")]
    pub(crate) fn with_production_ready_policy(self) -> Self {
        self
    }

    /// Attaches the native console service.
    pub(crate) fn with_native_console<N>(self, native_console: Option<N>) -> S3StackService<G, N, W> {
        let services = self.into_services();
        S3StackService {
            services: Arc::new(GatewayServices {
                s3: services.s3,
                native_website: services.native_website,
                native_console,
                reserved_console: services.reserved_console,
                native_admin: services.native_admin,
                control_plane: services.control_plane,
            }),
            stateless_ready: false,
        }
    }

    /// Attaches the reserved-console SigV4 host used when the native console is disabled on this
    /// listener (e.g. the S3 port while a dedicated console listener serves assets).
    pub(crate) fn with_reserved_console(self, reserved_console: Option<G>) -> Self {
        let stateless_ready = self.stateless_ready;
        let mut services = self.into_services();
        services.reserved_console = reserved_console;
        Self {
            services: Arc::new(services),
            stateless_ready,
        }
    }

    /// Attaches the website service: every request `claim` selects goes to it before any other
    /// routing.
    pub(crate) fn with_native_website<N>(self, native_website: Option<(HostClaim, N)>) -> S3StackService<G, C, N> {
        let services = self.into_services();
        S3StackService {
            services: Arc::new(GatewayServices {
                s3: services.s3,
                native_website,
                native_console: services.native_console,
                reserved_console: services.reserved_console,
                native_admin: services.native_admin,
                control_plane: services.control_plane,
            }),
            stateless_ready: false,
        }
    }

    /// Attaches the signed admin service.
    pub(crate) fn with_native_admin(self, native_admin: Option<G>) -> Self {
        let stateless_ready = self.stateless_ready;
        let mut services = self.into_services();
        services.native_admin = native_admin;
        Self {
            services: Arc::new(services),
            stateless_ready,
        }
    }

    /// Attaches the host of every other claimed route.
    pub(crate) fn with_control_plane(self, control_plane: Option<G>) -> Self {
        let stateless_ready = self.stateless_ready;
        let mut services = self.into_services();
        services.control_plane = control_plane;
        Self {
            services: Arc::new(services),
            stateless_ready,
        }
    }
}

/// Keep the ordinary request inline. Only box the alternative handler at each layer.
pub(super) type DispatchFuture<F, R, E> = futures::future::Either<F, futures::future::BoxFuture<'static, Result<R, E>>>;

type Answer<R, E> = futures::future::BoxFuture<'static, Result<http::Response<R>, E>>;

/// An answer with `status` and no body, written without any service.
fn bare<R: Default, E>(status: http::StatusCode) -> Answer<R, E> {
    Box::pin(async move {
        let mut response = http::Response::new(R::default());
        *response.status_mut() = status;
        Ok(response)
    })
}

impl<G, C, W> GatewayServices<G, C, W> {
    fn attach_s3_request_extensions<B>(mut req: Request<B>) -> Request<B> {
        if let Some(path) = OriginalS3Path::from_uri(req.uri()) {
            req.extensions_mut().insert(path);
        }
        if let Some(authority) = req.uri().authority().cloned() {
            req.extensions_mut().insert(OriginalS3Authority(authority));
        }
        req
    }

    fn call<B, R, E>(&mut self, request: Request<B>) -> Answer<R, E>
    where
        G: Service<Request<B>, Response = http::Response<R>, Error = E>,
        C: Service<Request<B>, Response = http::Response<R>, Error = E>,
        W: Service<Request<B>, Response = http::Response<R>, Error = E>,
        G::Future: Send + 'static,
        C::Future: Send + 'static,
        W::Future: Send + 'static,
        R: Default,
    {
        if let Some((claim, website)) = &mut self.native_website
            && claim(request.uri(), request.headers())
        {
            return Box::pin(website.call(request));
        }
        let claimed = claims_route(request.method(), request.uri(), request.headers());
        if claimed && (request.headers().contains_key("x-auth-token") || request.headers().contains_key("x-storage-token")) {
            return bare(http::StatusCode::FORBIDDEN);
        }
        if claims_native_console_route(request.method(), request.uri()) {
            if let Some(console) = &mut self.native_console {
                return Box::pin(console.call(request));
            }
            if let Some(reserved_console) = &mut self.reserved_console {
                return Box::pin(reserved_console.call(request));
            }
        }
        if let Some(admin) = &mut self.native_admin
            && claims_native_admin_read(request.method(), request.uri())
        {
            return Box::pin(admin.call(request));
        }
        if !claimed {
            let mut request = request;
            if let Some(path) = OriginalS3Path::from_uri(request.uri()) {
                request.extensions_mut().insert(path);
            }
            if let Some(authority) = request.uri().authority().cloned() {
                request.extensions_mut().insert(OriginalS3Authority(authority));
            }
            return Box::pin(self.s3.call(request));
        }
        match &mut self.control_plane {
            Some(control_plane) => Box::pin(control_plane.call(request)),
            // Only a selection assembled without its host gets here; it answers, never falls back.
            None => bare(http::StatusCode::NOT_IMPLEMENTED),
        }
    }

    fn call_cloned<B, R, E>(&self, req: Request<B>) -> DispatchFuture<G::Future, http::Response<R>, E>
    where
        G: Service<Request<B>, Response = http::Response<R>, Error = E> + Clone,
        C: Service<Request<B>, Response = http::Response<R>, Error = E> + Clone,
        W: Service<Request<B>, Response = http::Response<R>, Error = E> + Clone,
        G::Future: Send + 'static,
        C::Future: Send + 'static,
        W::Future: Send + 'static,
        R: Default,
    {
        if let Some((claim, website)) = &self.native_website
            && claim(req.uri(), req.headers())
        {
            let mut website = website.clone();
            return DispatchFuture::Right(Box::pin(website.call(req)));
        }
        let is_claimed = claims_route(req.method(), req.uri(), req.headers());
        if is_claimed && (req.headers().contains_key("x-auth-token") || req.headers().contains_key("x-storage-token")) {
            return DispatchFuture::Right(bare(http::StatusCode::FORBIDDEN));
        }
        if claims_native_console_route(req.method(), req.uri()) {
            if let Some(console) = &self.native_console {
                let mut console = console.clone();
                return DispatchFuture::Right(Box::pin(console.call(req)));
            }
            if let Some(reserved_console) = &self.reserved_console {
                let mut reserved_console = reserved_console.clone();
                return DispatchFuture::Left(reserved_console.call(req));
            }
        }
        if let Some(admin) = &self.native_admin
            && claims_native_admin_read(req.method(), req.uri())
        {
            let mut admin = admin.clone();
            return DispatchFuture::Left(admin.call(req));
        }
        if !is_claimed {
            let mut s3 = self.s3.clone();
            return DispatchFuture::Left(s3.call(Self::attach_s3_request_extensions(req)));
        }
        match &self.control_plane {
            Some(control_plane) => {
                let mut control_plane = control_plane.clone();
                DispatchFuture::Left(control_plane.call(req))
            }
            None => DispatchFuture::Right(bare(http::StatusCode::NOT_IMPLEMENTED)),
        }
    }
}

impl<G, C, W, B, R, E> Service<Request<B>> for S3StackService<G, C, W>
where
    G: Service<Request<B>, Response = http::Response<R>, Error = E> + Clone,
    C: Service<Request<B>, Response = http::Response<R>, Error = E> + Clone,
    W: Service<Request<B>, Response = http::Response<R>, Error = E> + Clone,
    G::Future: Send + 'static,
    C::Future: Send + 'static,
    W::Future: Send + 'static,
    R: Default,
{
    type Response = http::Response<R>;
    type Error = E;
    type Future = DispatchFuture<G::Future, http::Response<R>, E>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if self.stateless_ready {
            return Poll::Ready(Ok(()));
        }
        let services = Arc::make_mut(&mut self.services);
        ready!(services.s3.poll_ready(cx))?;
        for host in [
            &mut services.reserved_console,
            &mut services.native_admin,
            &mut services.control_plane,
        ]
        .into_iter()
        .flatten()
        {
            ready!(host.poll_ready(cx))?;
        }
        if let Some(console) = &mut services.native_console {
            ready!(console.poll_ready(cx))?;
        }
        if let Some((_, website)) = &mut services.native_website {
            ready!(website.poll_ready(cx))?;
        }
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<B>) -> Self::Future {
        if self.stateless_ready {
            return self.services.call_cloned(request);
        }
        DispatchFuture::Right(Arc::make_mut(&mut self.services).call(request))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{Method, Response, StatusCode};
    use std::convert::Infallible;
    use std::future::{Ready, ready as ready_future};

    /// Answers every request with its own name.
    #[derive(Clone)]
    struct Named(&'static str);

    impl Service<Request<()>> for Named {
        type Response = Response<&'static str>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: Request<()>) -> Self::Future {
            assert_eq!(request.extensions().get::<OriginalS3Path>().is_some(), self.0 == "gateway");
            ready_future(Ok(Response::new(self.0)))
        }
    }

    fn request(method: Method, target: &str) -> Request<()> {
        Request::builder()
            .method(method)
            .uri(target)
            .body(())
            .expect("static request")
    }

    async fn answered_by(service: &mut S3StackService<Named, Named>, request: Request<()>) -> &'static str {
        let response = service.call(request).await.expect("infallible");
        assert_eq!(response.status(), StatusCode::OK);
        response.into_body()
    }

    fn gateway_stack() -> S3StackService<Named, Named> {
        S3StackService::new(Named("gateway")).with_control_plane(Some(Named("control-plane")))
    }

    #[tokio::test]
    async fn the_gateway_stack_answers_every_s3_request_whatever_the_operation() {
        let mut service = gateway_stack();

        for (method, target) in [
            (Method::GET, "/"),
            (Method::GET, "/bucket/key"),
            (Method::PUT, "/bucket/key"),
            (Method::DELETE, "/bucket"),
            (Method::GET, "/bucket?versions"),
            (Method::POST, "/bucket/key?uploads"),
            // Prefixes of the legacy-only routes that are bucket names, not those routes.
            (Method::GET, "/healthy/key"),
            (Method::GET, "/rustfs/administrator"),
            (Method::GET, "/minio/healthcheck"),
            (Method::GET, "/profile/cpus"),
            // The control-plane paths under a method or a suffix the legacy router does not answer.
            (Method::PUT, "/health/x"),
            (Method::GET, "/health/x"),
            (Method::PUT, "/profile/cpu"),
            (Method::DELETE, "/health"),
            (Method::GET, "/minio/health/x"),
            (Method::GET, "/minio/health/live"),
            // Near misses of the RustFS extension routes: a wrong method, an object level.
            (Method::POST, "/bucket?replication-reset"),
            (Method::GET, "/bucket/key?events"),
            (Method::GET, "/bucket/key/?replication-metrics=2"),
            (Method::PUT, "/bucket?events"),
            (Method::GET, "/bucket?lambdaArn=arn"),
        ] {
            assert_eq!(
                answered_by(&mut service, request(method.clone(), target)).await,
                "gateway",
                "{method} {target}"
            );
        }
    }

    #[tokio::test]
    async fn the_gateway_stack_hands_the_routes_the_legacy_router_claims_to_its_control_plane() {
        let mut service = gateway_stack();

        for (method, target) in [
            (Method::GET, "/rustfs/admin/v3/info"),
            (Method::PUT, "/rustfs/admin/v3/add-user"),
            (Method::GET, "/minio/admin/v3/info"),
            (Method::GET, "/iceberg/v1/config"),
            (Method::GET, "/health"),
            (Method::HEAD, "/health/ready"),
            (Method::GET, "/profile/cpu"),
            (Method::GET, "/profile/memory"),
            (Method::GET, "/bucket?replication-metrics"),
            (Method::PUT, "/bucket?replication-reset"),
            (Method::GET, "/bucket/?replication-metrics=2"),
            (Method::GET, "/bucket/?replication-reset-status"),
            (Method::PUT, "/bucket/?replication-reset"),
            (Method::GET, "/bucket?events"),
            (Method::GET, "/?events="),
            (Method::GET, "/bucket/key?lambdaArn=arn"),
        ] {
            assert_eq!(
                answered_by(&mut service, request(method.clone(), target)).await,
                "control-plane",
                "{method} {target}"
            );
        }
    }

    #[tokio::test]
    async fn a_gateway_selection_without_its_host_answers_a_claimed_route_itself() {
        let mut service = S3StackService::new(Named("gateway"));
        let response = service
            .call(request(Method::PUT, "/rustfs/admin/v3/add-user"))
            .await
            .expect("infallible");

        assert_eq!(response.status(), StatusCode::NOT_IMPLEMENTED);
        assert_eq!(response.into_body(), "");
    }

    #[derive(Clone)]
    struct Counting {
        name: &'static str,
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    }

    impl Service<Request<()>> for Counting {
        type Response = Response<&'static str>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Self::Error>>;
        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, _request: Request<()>) -> Self::Future {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            ready_future(Ok(Response::new(self.name)))
        }
    }

    #[tokio::test]
    async fn gateway_keystone_tokens_are_refused_before_non_s3_dispatch() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let console_path = format!("{}/index.html", crate::server::console_prefix());
        {
            for (method, target) in [
                (Method::GET, "/rustfs/admin/v3/info"),
                (Method::GET, "/minio/admin/v3/info"),
                (Method::GET, "/rustfs/admin/v3/datausageinfo"),
                (Method::GET, "/minio/admin/v3/datausageinfo"),
                (Method::GET, "/rustfs/admin/v4/plugins/catalog"),
                (Method::GET, "/minio/admin/v4/plugins/catalog"),
                (Method::GET, "/rustfs/admin/v3/module-switches"),
                (Method::GET, "/minio/admin/v3/module-switches"),
                (Method::POST, "/?Action=AssumeRole&Version=2011-06-15"),
                (Method::GET, "/bucket?replication-metrics"),
                (Method::GET, console_path.as_str()),
            ] {
                for header in [None, Some("x-auth-token"), Some("x-storage-token")] {
                    let gateway_calls = Arc::new(AtomicUsize::new(0));
                    let console_calls = Arc::new(AtomicUsize::new(0));
                    let admin_calls = Arc::new(AtomicUsize::new(0));
                    let control_calls = Arc::new(AtomicUsize::new(0));
                    let gateway = Counting {
                        name: "gateway",
                        calls: Arc::clone(&gateway_calls),
                    };
                    let console = Counting {
                        name: "console",
                        calls: Arc::clone(&console_calls),
                    };
                    let admin = Counting {
                        name: "admin",
                        calls: Arc::clone(&admin_calls),
                    };
                    let control = Counting {
                        name: "control-plane",
                        calls: Arc::clone(&control_calls),
                    };
                    let mut service = S3StackService::new(gateway)
                        .with_native_console(Some(console))
                        .with_native_admin(Some(admin))
                        .with_control_plane(Some(control));
                    let mut request = request(method.clone(), target);
                    if method == Method::POST {
                        request
                            .headers_mut()
                            .insert(http::header::CONTENT_TYPE, "application/x-www-form-urlencoded".parse().unwrap());
                    }
                    if let Some(header) = header {
                        request.headers_mut().insert(header, "validated-token".parse().unwrap());
                    }
                    let response = service.call(request).await.unwrap();
                    if header.is_some() {
                        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{target} {header:?}");
                        assert_eq!(console_calls.load(Ordering::SeqCst), 0, "refused request reached native console");
                        assert_eq!(admin_calls.load(Ordering::SeqCst), 0, "refused request reached native admin");
                        assert_eq!(control_calls.load(Ordering::SeqCst), 0, "refused request reached the control plane");
                    } else if target == console_path {
                        assert_eq!(response.status(), StatusCode::OK);
                        assert_eq!(response.body(), &"console");
                        assert_eq!(console_calls.load(Ordering::SeqCst), 1);
                    } else if target.starts_with("/rustfs/admin/") || target.starts_with("/minio/admin/") {
                        assert_eq!(response.status(), StatusCode::OK);
                        assert_eq!(response.body(), &"admin");
                        assert_eq!(console_calls.load(Ordering::SeqCst), 0);
                    } else {
                        assert_eq!(response.status(), StatusCode::OK);
                        assert_eq!(response.body(), &"control-plane");
                        assert_eq!(control_calls.load(Ordering::SeqCst), 1);
                        assert_eq!(console_calls.load(Ordering::SeqCst), 0);
                    }
                    assert_eq!(gateway_calls.load(Ordering::SeqCst), 0, "non-S3 request reached gateway");
                    assert_eq!(
                        admin_calls.load(Ordering::SeqCst),
                        usize::from(
                            header.is_none() && (target.starts_with("/rustfs/admin/") || target.starts_with("/minio/admin/"))
                        )
                    );
                }
            }
        }
    }

    /// Every class of request the gateway selection can be sent, the claimed ones included.
    fn every_request_class() -> Vec<Request<()>> {
        let console = format!("{}/index.html", crate::server::console_prefix());
        let mut requests: Vec<Request<()>> = [
            (Method::GET, "/rustfs/admin/v3/list-users"),
            (Method::PUT, "/rustfs/admin/v3/add-user?accessKey=a"),
            (Method::GET, "/minio/admin/v3/list-users"),
            (Method::GET, "/rustfs/admin/v3/info"),
            (Method::GET, "/rustfs/admin/v3/object-zip-downloads/id.zip?token=t"),
            (Method::GET, "/iceberg/v1/config"),
            (Method::GET, "/_iceberg/v1/ns/tables"),
            (Method::GET, "/profile/cpu"),
            (Method::GET, "/health"),
            (Method::PUT, "/bucket?replication-reset"),
            (Method::GET, "/bucket?events=s3:ObjectCreated:*"),
            (Method::GET, "/bucket/key?lambdaArn=arn"),
            (Method::GET, "/rustfs/admin/v3/info?lambdaArn=arn"),
            (Method::GET, console.as_str()),
            (Method::GET, "/bucket/key"),
            (Method::PUT, "/bucket"),
        ]
        .into_iter()
        .map(|(method, target)| request(method, target))
        .collect();
        let mut sts = request(Method::POST, "/");
        sts.headers_mut()
            .insert(http::header::CONTENT_TYPE, "application/x-www-form-urlencoded".parse().unwrap());
        requests.push(sts);
        let mut keystone = request(Method::GET, "/rustfs/admin/v3/list-users");
        keystone.headers_mut().insert("x-auth-token", "token".parse().unwrap());
        requests.push(keystone);
        requests
    }

    #[tokio::test]
    async fn every_request_class_reaches_one_gateway_service() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let counter = |name| Counting {
            name,
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let (gateway, console, admin, control) =
            (counter("gateway"), counter("console"), counter("admin"), counter("control-plane"));
        let calls = [&gateway, &console, &admin, &control].map(|service| Arc::clone(&service.calls));
        let mut service = S3StackService::new(gateway)
            .with_native_console(Some(console))
            .with_native_admin(Some(admin))
            .with_control_plane(Some(control));
        let requests = every_request_class();
        let count = requests.len();
        for request in requests {
            service.call(request).await.unwrap();
        }

        let [gateway, console, admin, control] = calls.map(|calls| calls.load(Ordering::SeqCst));
        assert!(
            gateway > 0 && console > 0 && admin > 0 && control > 0,
            "{gateway} {console} {admin} {control}"
        );
        // The Keystone token is refused by the selection itself.
        assert_eq!(gateway + console + admin + control, count - 1);
    }

    #[tokio::test]
    async fn an_sts_form_post_goes_to_the_control_plane_and_a_plain_post_does_not() {
        let mut service = gateway_stack();
        let sts = Request::builder()
            .method(Method::POST)
            .uri("/")
            .header(http::header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(())
            .expect("static request");

        assert_eq!(answered_by(&mut service, sts).await, "control-plane");
        assert_eq!(answered_by(&mut service, request(Method::POST, "/")).await, "gateway");
    }
    /// A gateway stack whose website host claims every request to `*.website.test`.
    fn gateway_stack_with_website() -> S3StackService<Named, Named, Named> {
        let claim: HostClaim = Arc::new(|_uri: &http::Uri, headers: &http::HeaderMap| {
            headers
                .get(http::header::HOST)
                .and_then(|host| host.to_str().ok())
                .is_some_and(|host| host.ends_with(".website.test"))
        });
        gateway_stack()
            .with_native_admin(Some(Named("admin")))
            .with_native_console(Some(Named("console")))
            .with_native_website(Some((claim, Named("website"))))
    }

    fn to_host(method: Method, target: &str, host: &str, extra: Option<(&'static str, &'static str)>) -> Request<()> {
        let mut builder = Request::builder().method(method).uri(target).header(http::header::HOST, host);
        if let Some((name, value)) = extra {
            builder = builder.header(name, value);
        }
        builder.body(()).expect("static request")
    }

    #[tokio::test]
    async fn a_website_host_is_answered_by_the_website_service_before_any_other_route() {
        let mut service = gateway_stack_with_website();
        let console = format!("{}/index.html", crate::server::console_prefix());
        for (method, target, extra) in [
            (Method::GET, "/", None),
            (Method::HEAD, "/index.html", None),
            (Method::POST, "/", Some(("content-type", "application/x-www-form-urlencoded"))),
            (Method::GET, "/rustfs/admin/v3/info", None),
            (Method::GET, "/rustfs/admin/v3/info", Some(("x-auth-token", "token"))),
            (Method::GET, "/rustfs/admin/v3/datausageinfo", None),
            (Method::GET, "/health", None),
            (Method::GET, "/profile/cpu", None),
            (Method::GET, "/bucket?replication-metrics", None),
            (Method::GET, "/bucket?list-type=2&metadata=true", None),
            (Method::GET, console.as_str(), None),
            (Method::PUT, "/bucket/key", None),
        ] {
            let request = to_host(method.clone(), target, "site.website.test", extra);
            assert_eq!(answered_by_any(&mut service, request).await, "website", "{method} {target} {extra:?}");
        }
    }

    #[tokio::test]
    async fn a_request_to_any_other_host_never_reaches_the_website_service() {
        let mut service = gateway_stack_with_website();
        let console = format!("{}/index.html", crate::server::console_prefix());
        for (method, target, host, expected) in [
            (Method::GET, "/", "localhost", "gateway"),
            (Method::GET, "/bucket/key", "website.test.example", "gateway"),
            (Method::GET, "/bucket?list-type=2&metadata=true", "localhost", "gateway"),
            (Method::GET, "/rustfs/admin/v3/info", "localhost", "admin"),
            (Method::GET, "/health", "localhost", "control-plane"),
            (Method::GET, "/bucket?replication-metrics", "s3.example.test", "control-plane"),
            (Method::GET, console.as_str(), "localhost", "console"),
        ] {
            let request = to_host(method.clone(), target, host, None);
            assert_eq!(answered_by_any(&mut service, request).await, expected, "{method} {host} {target}");
        }
        let refused = service
            .call(to_host(Method::GET, "/health", "localhost", Some(("x-auth-token", "token"))))
            .await
            .expect("infallible");
        assert_eq!(refused.status(), StatusCode::FORBIDDEN, "a Keystone token on a claimed route");
    }

    async fn answered_by_any<C, W>(service: &mut S3StackService<Named, C, W>, request: Request<()>) -> &'static str
    where
        C: Service<Request<()>, Response = Response<&'static str>, Error = Infallible> + Clone,
        W: Service<Request<()>, Response = Response<&'static str>, Error = Infallible> + Clone,
        C::Future: Send + 'static,
        W::Future: Send + 'static,
    {
        let response = service.call(request).await.expect("infallible");
        assert_eq!(response.status(), StatusCode::OK);
        response.into_body()
    }

    #[tokio::test]
    async fn native_admin_selection_is_exact_and_host_independent() {
        let mut service = gateway_stack().with_native_admin(Some(Named("admin")));
        for host in ["localhost", "bucket.s3.example.test"] {
            for target in [
                "/rustfs/admin/v3/datausageinfo",
                "/minio/admin/v3/datausageinfo?detail=1",
                "/rustfs/admin/v4/plugins/catalog",
                "/minio/admin/v4/plugins/catalog?detail=1",
                "/rustfs/admin/v4/cluster/snapshot",
                "/minio/admin/v4/cluster/snapshot?detail=1",
                "/rustfs/admin/v4/extensions/catalog",
                "/minio/admin/v4/extensions/catalog?detail=1",
                "/rustfs/admin/v3/module-switches",
                "/minio/admin/v3/module-switches?detail=1",
                "/rustfs/admin/v3/info",
                "/minio/admin/v3/info?detail=1",
                "/rustfs/admin/v3/storageinfo",
                "/minio/admin/v3/storageinfo?detail=a%2Fb",
                "/rustfs/admin/v4/runtime/capabilities",
                "/minio/admin/v4/runtime/capabilities?detail=a%2Fb",
                "/rustfs/admin/v3/object-data-cache/stats",
                "/minio/admin/v3/object-data-cache/stats?detail=a%2Fb",
                "/iceberg/v1/config",
                "/_iceberg/v1/config?warehouse=warehouse-a",
            ] {
                let req = Request::builder()
                    .method(Method::GET)
                    .uri(target)
                    .header("host", host)
                    .body(())
                    .unwrap();
                assert_eq!(answered_by(&mut service, req).await, "admin", "{host} {target}");
            }
        }
        for suffix in [
            "/v3/storageinfo",
            "/v4/runtime/capabilities",
            "/v3/object-data-cache/stats",
            "/v3/datausageinfo",
            "/v4/plugins/catalog",
            "/v4/cluster/snapshot",
            "/v4/extensions/catalog",
            "/v3/module-switches",
        ] {
            for prefix in ["/rustfs/admin", "/minio/admin"] {
                for (method, tail) in [
                    (Method::POST, ""),
                    (Method::PUT, ""),
                    (Method::HEAD, ""),
                    (Method::DELETE, ""),
                    (Method::GET, "/"),
                    (Method::GET, "-neighbor"),
                    (Method::GET, "?lambdaArn=arn"),
                    (Method::GET, "?lambdaArn="),
                    (Method::GET, "?lambdaArn=one&lambdaArn=two"),
                    (Method::GET, "?lambdaArn=%ZZ"),
                ] {
                    let target = format!("{prefix}{suffix}{tail}");
                    assert_eq!(answered_by(&mut service, request(method, &target)).await, "control-plane", "{target}");
                }
            }
        }
        for (method, target) in [
            (Method::GET, "/rustfs/admin/v3/info/"),
            (Method::GET, "/rustfs/admin/v3/info-neighbor"),
            (Method::GET, "/rustfs/admin//v3/info"),
            (Method::GET, "/%72ustfs/admin/v3/info"),
            (Method::GET, "/rustfs/admin/v4/info"),
            (Method::POST, "/rustfs/admin/v3/info"),
            (Method::POST, "/iceberg/v1/config"),
            (Method::POST, "/_iceberg/v1/config"),
            (Method::GET, "/iceberg/v1/config/"),
            (Method::GET, "/_iceberg/v1/config-neighbor"),
            (Method::GET, "/iceberg/v10/config"),
            (Method::GET, "/_iceberg/v1suffix/config"),
            (Method::GET, "/profile/cpu"),
            (Method::GET, "/bucket?events"),
            (Method::GET, "/bucket/key"),
            (Method::GET, "/rustfs/admin/v3/info?lambdaArn=arn"),
            (Method::GET, "/minio/admin/v3/info?lambdaArn="),
            (Method::GET, "/rustfs/admin/v3/info?lambdaArn=one&lambdaArn=two"),
            (Method::GET, "/rustfs/admin/v3/info?lambdaArn=%ZZ"),
        ] {
            let expected = if claims_route(&method, &target.parse().unwrap(), &http::HeaderMap::new()) {
                "control-plane"
            } else {
                "gateway"
            };
            assert_eq!(answered_by(&mut service, request(method, target)).await, expected, "{target}");
        }
    }

    #[tokio::test]
    async fn reserved_console_handles_disabled_console_routes_while_preserving_extensions_and_native_console() {
        let prefix = crate::server::console_prefix();
        let console_root = prefix.to_owned();
        let console_slash = format!("{prefix}/");
        let console_index = format!("{prefix}/index.html?v=1");
        let console_lambda = format!("{prefix}/index.html?lambdaArn=arn");
        let neighbor = format!("{prefix}x/index.html");

        let mut disabled_stack = S3StackService::new(Named("gateway"))
            .with_reserved_console(Some(Named("reserved-console")))
            .with_control_plane(Some(Named("control-plane")));
        for (method, target, expected) in [
            (Method::GET, console_root.as_str(), "reserved-console"),
            (Method::GET, console_slash.as_str(), "reserved-console"),
            (Method::GET, console_index.as_str(), "reserved-console"),
            (Method::GET, "/favicon.ico", "reserved-console"),
            (Method::GET, "/apple-touch-icon.png", "reserved-console"),
            (Method::GET, "/apple-touch-icon-precomposed.png", "reserved-console"),
            (Method::GET, console_lambda.as_str(), "control-plane"),
            (Method::GET, "/favicon.ico?replication-metrics", "control-plane"),
            (Method::GET, neighbor.as_str(), "gateway"),
            (Method::GET, "/bucket/key", "gateway"),
        ] {
            assert_eq!(
                answered_by(&mut disabled_stack, request(method, target)).await,
                expected,
                "console-disabled S3 port: {target}"
            );
        }

        // Dedicated console listener with native_console mounted keeps precedence over reserved_console.
        let mut enabled_stack = S3StackService::new(Named("gateway"))
            .with_native_console(Some(Named("native-console")))
            .with_reserved_console(Some(Named("reserved-console")))
            .with_control_plane(Some(Named("control-plane")));
        assert_eq!(
            answered_by(&mut enabled_stack, request(Method::GET, console_index.as_str())).await,
            "native-console"
        );
        assert_eq!(
            answered_by(&mut enabled_stack, request(Method::GET, console_lambda.as_str())).await,
            "control-plane"
        );
    }

    impl StatelessReadyService for Named {}

    #[tokio::test]
    async fn stateless_ready_matches_stateful_dispatch_across_every_route_class() {
        use tower::ServiceExt;

        let build = |stateless: bool| {
            let claim: HostClaim = Arc::new(|_uri: &http::Uri, headers: &http::HeaderMap| {
                headers
                    .get(http::header::HOST)
                    .and_then(|host| host.to_str().ok())
                    .is_some_and(|host| host.ends_with(".website.test"))
            });
            let stack = S3StackService::new(Named("gateway"))
                .with_native_console(Some(Named("console")))
                .with_reserved_console(Some(Named("reserved-console")))
                .with_native_website(Some((claim, Named("website"))))
                .with_native_admin(Some(Named("admin")))
                .with_control_plane(Some(Named("control-plane")));
            if stateless { stack.with_stateless_ready() } else { stack }
        };

        let stateful = build(false);
        let stateless = build(true);
        let console = format!("{}/index.html", crate::server::console_prefix());
        let cases = [
            (Method::GET, "/bucket/key", "localhost", None),
            (Method::GET, "https://localhost:9001/bucket/key", "localhost", None),
            (Method::GET, "/bucket/key", "site.website.test", None),
            (Method::GET, "/rustfs/admin/v3/info", "localhost", None),
            (Method::GET, "/rustfs/admin/v3/info?lambdaArn=arn", "localhost", None),
            (Method::GET, "/rustfs/admin/v3/list-users", "localhost", Some(("x-auth-token", "tok"))),
            (Method::GET, "/health", "localhost", Some(("x-storage-token", "tok"))),
            (Method::GET, console.as_str(), "localhost", None),
            (Method::GET, "/bucket?events", "localhost", None),
        ];
        for (method, target, host, extra) in cases {
            let a = stateful
                .clone()
                .oneshot(to_host(method.clone(), target, host, extra))
                .await
                .unwrap();
            let b = stateless
                .clone()
                .oneshot(to_host(method.clone(), target, host, extra))
                .await
                .unwrap();
            assert_eq!(a.status(), b.status(), "{method} {host} {target}");
            assert_eq!(a.into_body(), b.into_body(), "{method} {host} {target}");
        }

        // Missing control-plane returns 501 identically under stateless_ready.
        let bare_stateless = S3StackService::new(Named("gateway")).with_stateless_ready();
        let resp = bare_stateless
            .clone()
            .oneshot(request(Method::PUT, "/rustfs/admin/v3/add-user"))
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_IMPLEMENTED);

        // Same-type host builders preserve stateless_ready, whereas type-changing
        // `with_native_console` and `with_native_website` reset stateless_ready to false.
        let preserved = bare_stateless
            .with_reserved_console(Some(Named("reserved")))
            .with_native_admin(Some(Named("admin")))
            .with_control_plane(Some(Named("control-plane")));
        assert!(preserved.stateless_ready);
        let reset = preserved.with_native_console(Some(Named("console")));
        assert!(!reset.stateless_ready);
    }

    #[tokio::test]
    async fn stateless_ready_clones_only_selected_host_across_per_request_oneshots() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tower::ServiceExt;

        struct CloneTracked {
            name: &'static str,
            clones: Arc<AtomicUsize>,
        }

        impl StatelessReadyService for CloneTracked {}

        impl Clone for CloneTracked {
            fn clone(&self) -> Self {
                self.clones.fetch_add(1, Ordering::SeqCst);
                Self {
                    name: self.name,
                    clones: Arc::clone(&self.clones),
                }
            }
        }

        impl Service<Request<()>> for CloneTracked {
            type Response = Response<&'static str>;
            type Error = Infallible;
            type Future = Ready<Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, _request: Request<()>) -> Self::Future {
                ready_future(Ok(Response::new(self.name)))
            }
        }

        let s3_clones = Arc::new(AtomicUsize::new(0));
        let console_clones = Arc::new(AtomicUsize::new(0));
        let admin_clones = Arc::new(AtomicUsize::new(0));
        let control_clones = Arc::new(AtomicUsize::new(0));
        let stack = S3StackService::new(CloneTracked {
            name: "gateway",
            clones: Arc::clone(&s3_clones),
        })
        .with_native_console(Some(CloneTracked {
            name: "console",
            clones: Arc::clone(&console_clones),
        }))
        .with_native_admin(Some(CloneTracked {
            name: "admin",
            clones: Arc::clone(&admin_clones),
        }))
        .with_control_plane(Some(CloneTracked {
            name: "control-plane",
            clones: Arc::clone(&control_clones),
        }))
        .with_stateless_ready();

        // Reset builder-phase clones before serving per-request oneshot clones.
        for counter in [&s3_clones, &console_clones, &admin_clones, &control_clones] {
            counter.store(0, Ordering::SeqCst);
        }

        for _ in 0..8 {
            let resp = stack.clone().oneshot(request(Method::GET, "/bucket/key")).await.unwrap();
            assert_eq!(resp.into_body(), "gateway");
        }
        assert_eq!(s3_clones.load(Ordering::SeqCst), 8);
        assert_eq!(console_clones.load(Ordering::SeqCst), 0, "S3 requests must not clone console host");
        assert_eq!(admin_clones.load(Ordering::SeqCst), 0, "S3 requests must not clone admin host");
        assert_eq!(control_clones.load(Ordering::SeqCst), 0, "S3 requests must not clone control-plane host");

        let admin_resp = stack
            .clone()
            .oneshot(request(Method::GET, "/rustfs/admin/v3/info"))
            .await
            .unwrap();
        assert_eq!(admin_resp.into_body(), "admin");
        assert_eq!(admin_clones.load(Ordering::SeqCst), 1);
        assert_eq!(s3_clones.load(Ordering::SeqCst), 8, "admin requests must not clone S3 host");
    }
}
