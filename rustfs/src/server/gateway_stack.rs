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
//! The gateway S3 stack of one server: its assembly, and the facts the host hands every request
//! (rustfs/backlog#2734 T2.5).
//!
//! Responsible for: [`GatewayStack::assemble`], the one place the `rustfs-gateway` service is
//! built for RustFS — the RustFS profile, signature verification against RustFS IAM, the early
//! gate, explicit deadlines, and the registered handlers — and [`GatewayStack::call`], which
//! attaches the host's facts to a request before the gateway accepts it.
//! NOT responsible for: choosing the stack (`server/stack.rs`), the middleware around it
//! (`server/http.rs`), or any S3 behaviour (`server/gateway_handlers` and the use cases).
//! Upstream: `server/http.rs`. Downstream: `rustfs-gateway`, `rustfs-gateway-adapter`.
//!
//! # What the host keeps
//!
//! RustFS's own layers stay in front of the gateway and the gateway's counterparts stay off
//! (rustfs/backlog#2771): CORS is answered by `ConditionalCorsLayer`, so no CORS source is
//! installed and the gateway writes no CORS header; the SSE-C transport layer runs first and the
//! gateway gate follows the same deployment setting; and the request identifier is the one
//! `ExternalRequestContextLayer` assigned, handed over as the gateway's `HostRequestId`, so an
//! answer and RustFS's logs name a request identically.
//!
//! # Authorization
//!
//! The gateway's `Authorizer` is an early gate in front of the handler, not a second policy
//! engine. An operation the table does not serve is denied. A served operation is decided by the
//! same core the legacy access hook calls (`server/gateway_authorizer`): the gate may deny only
//! what that hook would deny, and the handler still runs the hook. Body-derived conditions and
//! any check that would take the table publication fence stay in the handler. A backend failure
//! is indeterminate. No policy source is installed: the gate reads the server's own IAM and
//! bucket policy through that core.
//!
//! # Expected bucket owner
//!
//! The gateway checks `x-amz-expected-bucket-owner` after the early gate allowed a request,
//! against the one owner id RustFS reports. RustFS stores no per-bucket owner, so
//! the answer is that id for every bucket, with no lookup: a missing bucket is the handler's own
//! `NoSuchBucket`.

mod admin;
pub(in crate::server) mod compatibility;
mod control_plane;
mod express_listing;
pub(in crate::server) mod indeterminate_audit;
mod reserved_console;

#[cfg(test)]
pub(crate) static CONFIG_HANDLER_CALLS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

use crate::app::dto_values::owner;
use crate::runtime_sources::ServerContextSlot;
use crate::server::gateway_handlers::{
    GatewayBackend, OPERATIONS, OperationTable, bucket_config_delete, bucket_engine, metadata_listing, register,
};
use crate::server::ssec_transport::{carries_ssec_headers, is_secure_transport, report_plaintext_ssec, require_tls};
use crate::shared_types::{NativeTlsTransport, RemoteAddr};
use crate::storage_api::server::http::request_context::RequestContext;
use http::{Extensions, Request, Response};
use rustfs_config::{MAX_SINGLE_PUT_OBJECT_SIZE, RUSTFS_REGION};
use rustfs_gateway::{
    AssemblyError, Authorizer, BoxFuture, BucketName, BucketOwnerError, BucketOwnerSource, ClientAddr, ConnectionIntent,
    DEFAULT_MAX_BUFFERED_BODY_BYTES, HandlerDeadlineClass, HandlerDeadlineConfig, Limits, MintedTraces, Observer,
    PlaintextCustomerKeyAck, RegionSet, RequestBodyDeadlineConfig, RequestEvent, ServiceBuilder, ServiceConfig,
    SigV4Authenticator, SseConfig, TransportSecurity, connection_intent_of, max_framed_upload_bytes,
};
#[cfg(test)]
use rustfs_gateway::{Decision, decide_with};
use rustfs_gateway_adapter::{
    IamCredentials, IamKeyLookup, KeystoneEstablished, KeystoneVerifier, RequestIdCarrier, RootCredentials, RootCredentialsError,
    RootSource, credential_guard, establish_keystone_identity, host_request_id, keystone_header_token_claim,
};
use rustfs_iam::error::Error as IamError;
use rustfs_policy::auth::UserIdentity;
use rustfs_trusted_proxies::ClientInfo;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

/// Handlers return IAM denials in JSON. Before a handler runs, distinguish
/// authenticated policy denials from rejected signatures and expired sessions.
fn v5_gateway_status<B>(response: &Response<B>) -> http::StatusCode {
    use http::StatusCode;
    let code = response
        .extensions()
        .get::<rustfs_gateway::S3Error>()
        .and_then(|error| error.code());
    // The canonicalizer also uses AuthorizationHeaderMalformed for duplicate
    // query names. Keep its 400 so a bad request cannot expire a valid session.
    match response.status() {
        _ if code == Some(&rustfs_gateway::ErrorCode::EXPIRED_TOKEN) => StatusCode::UNAUTHORIZED,
        StatusCode::FORBIDDEN
            if code.is_some_and(|code| code.as_str() == crate::admin::handlers::admin_v5::PRE_BODY_PERMISSION_DENIED) =>
        {
            StatusCode::FORBIDDEN
        }
        StatusCode::FORBIDDEN => StatusCode::UNAUTHORIZED,
        StatusCode::NOT_IMPLEMENTED => StatusCode::NOT_FOUND,
        status => status,
    }
}

/// What the assembly takes from the server it is built for.
#[derive(Clone)]
pub(crate) struct GatewayAssembly {
    pub(crate) server_ctx: Arc<ServerContextSlot>,
    /// The configured root credentials, checked once here. Requests read the live ones.
    pub(crate) root_access_key: String,
    pub(crate) root_secret_key: String,
    /// The configured region; the default region signs when none is configured.
    pub(crate) region: Option<String>,
    /// The virtual-hosted-style base domains of the S3 listener, as the legacy stack reads them.
    pub(crate) server_domains: Vec<String>,
    /// Whether this listener shares its origin with the browser Console.
    pub(crate) console_origin: bool,
    /// `RUSTFS_HTTP_REQUEST_BODY_READ_TIMEOUT`: the longest silence between two body reads. Zero
    /// disables the bound, as it does on the legacy stack.
    pub(crate) body_read_timeout: Duration,
    /// The same initialized provider installed in the outer Keystone middleware.
    pub(crate) keystone_auth: Option<Arc<rustfs_keystone::KeystoneAuthProvider>>,
}

/// Reads and validates the configuration before enabling the gateway identity bridge.
pub(crate) fn keystone_provider_in_configuration()
-> Result<Option<Arc<rustfs_keystone::KeystoneAuthProvider>>, GatewayAssemblyError> {
    let config = rustfs_keystone::KeystoneConfig::from_env().map_err(GatewayAssemblyError::KeystoneConfig)?;
    if !config.enable {
        return Ok(None);
    }
    config.validate().map_err(GatewayAssemblyError::KeystoneConfig)?;
    crate::auth_keystone::get_keystone_auth()
        .map(Some)
        .ok_or(GatewayAssemblyError::KeystoneNotInitialized)
}

/// Sanitized authorization facts paired with the identity established at this gateway edge.
/// Only consuming the middleware's validation can construct this request payload.
#[derive(Clone)]
pub(crate) struct OwnedKeystoneIdentity {
    credentials: rustfs_credentials::Credentials,
    had_session_token: bool,
}

impl OwnedKeystoneIdentity {
    pub(crate) fn credentials(&self) -> &rustfs_credentials::Credentials {
        &self.credentials
    }
    pub(crate) fn had_session_token(&self) -> bool {
        self.had_session_token
    }
}

/// Why the gateway stack could not be assembled. Startup fails with it; the legacy stack is never
/// started in its place.
#[derive(Debug, thiserror::Error)]
pub(crate) enum GatewayAssemblyError {
    #[error("the root credentials cannot verify signatures on the gateway stack: {0}")]
    RootCredentials(RootCredentialsError),
    #[error("region {region:?} cannot be a signing region on the gateway stack")]
    Region { region: String },
    #[error("the server domains cannot be served by the gateway stack: {0:?}")]
    ServerDomains(rustfs_gateway::LegacyDomainError),
    #[error("RUSTFS_S3_STRICT_CHECKS must contain only payload-sha256, catalog-service, region or paths")]
    StrictChecks,
    #[error("the gateway service refused its assembly: {0:?}")]
    Service(AssemblyError),
    #[error("the native admin overlay has no server-info operation")]
    AdminOverlayMissing,
    #[error("the native admin dialect refused its assembly: {0:?}")]
    AdminDialect(Vec<rustfs_gateway_core::dialect::DialectError>),
    #[error("the metadata listing dialect refused its assembly: {0:?}")]
    MetadataListingDialect(Vec<rustfs_gateway_core::dialect::DialectError>),
    #[error("the bucket configuration delete dialect refused its assembly: {0:?}")]
    BucketConfigurationDeleteDialect(Vec<rustfs_gateway_core::dialect::DialectError>),
    #[error("the bucket engine operation dialect refused its assembly: {0:?}")]
    BucketEngineOperationDialect(Vec<rustfs_gateway_core::dialect::DialectError>),
    #[error("RUSTFS_KEYSTONE_ENABLE configuration is invalid: {0}")]
    KeystoneConfig(rustfs_keystone::KeystoneError),
    #[error("RUSTFS_KEYSTONE_ENABLE requires an initialized Keystone provider before the gateway stack is assembled")]
    KeystoneNotInitialized,
    #[error("the Keystone header claim is invalid")]
    KeystoneClaim,
}

/// The assembled gateway service.
#[derive(Clone)]
pub(crate) struct GatewayStack {
    service: rustfs_gateway::S3Service,
    keystone_auth: Option<Arc<rustfs_keystone::KeystoneAuthProvider>>,
    /// Whether this is the control-plane host, which reads each request's head before the gateway.
    control_plane: bool,
    /// Companion control-plane service without GET native admin routes, used for Object Lambda requests.
    object_lambda_fallback: Option<rustfs_gateway::S3Service>,
}

struct GatewayResponseAudit;

impl Observer for GatewayResponseAudit {
    fn on_response(&self, event: &RequestEvent<'_>) {
        indeterminate_audit::IndeterminateAudit.on_response(event);
        control_plane::audit_bucket_mutation(event);
    }
}

impl GatewayStack {
    /// Assembles the gateway stack for one server.
    ///
    /// # Errors
    ///
    /// [`GatewayAssemblyError`] naming the input the gateway refused. The secret key is never
    /// part of it.
    pub(crate) fn assemble(assembly: GatewayAssembly) -> Result<Self, GatewayAssemblyError> {
        // Ensure S3 operation and ListObjects metric descriptions are registered on S3-only
        // servers, not only when optional protocol gateways (FTP/FTPS/WebDAV/SFTP) are enabled.
        rustfs_io_metrics::init_s3_metrics();
        rustfs_io_metrics::init_list_objects_metrics();
        crate::app::express_usecase::install_express_sync_hook(Arc::clone(&assembly.server_ctx));
        compatibility::init_metrics();
        let iam = Arc::new(ServerIam {
            server_ctx: Arc::clone(&assembly.server_ctx),
        });
        let server_ctx = Arc::clone(&assembly.server_ctx);
        let root = Arc::new(live_root(Arc::clone(&assembly.server_ctx)));
        Self::assemble_with(assembly, iam, root, early_gate(OPERATIONS, server_ctx))
    }

    /// Assembles the gateway service for the two signed server-info aliases.
    pub(crate) fn assemble_admin(assembly: GatewayAssembly) -> Result<Self, GatewayAssemblyError> {
        let iam = Arc::new(ServerIam {
            server_ctx: Arc::clone(&assembly.server_ctx),
        });
        let root = Arc::new(control_plane_root(&assembly)?);
        admin::assemble(assembly, iam, root)
    }

    /// Assembles the control-plane host over `router`: every other route the admin router claims.
    pub(crate) fn assemble_control_plane(
        assembly: GatewayAssembly,
        router: Arc<crate::admin::router::S3Router<crate::admin::router::AdminOperation>>,
    ) -> Result<Self, GatewayAssemblyError> {
        let iam = Arc::new(ServerIam {
            server_ctx: Arc::clone(&assembly.server_ctx),
        });
        let root = Arc::new(control_plane_root(&assembly)?);
        control_plane::assemble(assembly, iam, root, router)
    }

    /// Assembles the independent S3-signed host for reserved console paths when the native console
    /// is not mounted on this listener.
    pub(crate) fn assemble_reserved_console(assembly: GatewayAssembly) -> Result<Self, GatewayAssemblyError> {
        let iam = Arc::new(ServerIam {
            server_ctx: Arc::clone(&assembly.server_ctx),
        });
        let root = Arc::new(control_plane_root(&assembly)?);
        reserved_console::assemble(assembly, iam, root)
    }

    /// The stack as [`GatewayStack::assemble`] configures it, admitting every caller to the
    /// handlers `register` adds instead of RustFS's: for tests of the host layers around it.
    #[cfg(test)]
    pub(crate) fn assemble_serving(
        assembly: GatewayAssembly,
        register: impl FnOnce(ServiceBuilder) -> ServiceBuilder,
    ) -> Result<Self, GatewayAssemblyError> {
        let iam = Arc::new(ServerIam {
            server_ctx: Arc::clone(&assembly.server_ctx),
        });
        let root = Arc::new(live_root(Arc::clone(&assembly.server_ctx)));
        let builder = Self::configured_builder(&assembly, iam, root, decide_with(|_| Decision::Allow), std::convert::identity)?;
        let service = register(builder).build().map_err(GatewayAssemblyError::Service)?;
        Ok(Self {
            service,
            keystone_auth: assembly.keystone_auth,
            control_plane: false,
            object_lambda_fallback: None,
        })
    }

    fn assemble_with(
        assembly: GatewayAssembly,
        iam: Arc<dyn IamKeyLookup>,
        root: Arc<dyn RootSource>,
        authorizer: impl Authorizer,
    ) -> Result<Self, GatewayAssemblyError> {
        let listings = metadata_listing::dialect().map_err(GatewayAssemblyError::MetadataListingDialect)?;
        let config_deletes = bucket_config_delete::dialect().map_err(GatewayAssemblyError::BucketConfigurationDeleteDialect)?;
        let engine_operations = bucket_engine::dialect().map_err(GatewayAssemblyError::BucketEngineOperationDialect)?;
        let builder = Self::configured_builder(&assembly, iam, root, authorizer, std::convert::identity)?
            .answer_nul_torrent_keys_as_missing()
            .dialect(&listings)
            .dialect(&config_deletes)
            .dialect(&engine_operations);
        let backend = Arc::new(GatewayBackend::new(Arc::clone(&assembly.server_ctx)));
        let builder = register(OPERATIONS, builder, &backend);
        let builder = bucket_config_delete::register(builder, &backend);
        let builder = bucket_engine::register(builder, &assembly.server_ctx);
        let builder = metadata_listing::register(builder, &assembly.server_ctx);
        let service = builder.build().map_err(GatewayAssemblyError::Service)?;
        Ok(Self {
            service,
            keystone_auth: assembly.keystone_auth,
            control_plane: false,
            object_lambda_fallback: None,
        })
    }

    fn configured_builder(
        assembly: &GatewayAssembly,
        iam: Arc<dyn IamKeyLookup>,
        root: Arc<dyn RootSource>,
        authorizer: impl Authorizer,
        authenticator: impl FnOnce(SigV4Authenticator) -> SigV4Authenticator,
    ) -> Result<ServiceBuilder, GatewayAssemblyError> {
        let builder = ServiceBuilder::new();
        let builder = if assembly.console_origin {
            builder.stage_filter(rustfs_gateway::response_filter(super::console_response::filter_s3))
        } else {
            builder
        };
        Self::configured_builder_on(builder, assembly, iam, root, authorizer, authenticator)
    }

    fn configured_builder_on(
        base: ServiceBuilder,
        assembly: &GatewayAssembly,
        iam: Arc<dyn IamKeyLookup>,
        root: Arc<dyn RootSource>,
        authorizer: impl Authorizer,
        authenticator: impl FnOnce(SigV4Authenticator) -> SigV4Authenticator,
    ) -> Result<ServiceBuilder, GatewayAssemblyError> {
        // A root the gateway could not verify a signature with is a startup error, never a
        // server that silently has no root. Requests read the live root from `root`.
        RootCredentials::new(&assembly.root_access_key, &assembly.root_secret_key, &assembly.root_secret_key)
            .map_err(GatewayAssemblyError::RootCredentials)?;
        // `RUSTFS_REGION` may list several regions; a request may be signed for any of them.
        let region = assembly.region.as_deref().unwrap_or(RUSTFS_REGION);
        let regions = RegionSet::new(region.split(',').map(str::trim)).map_err(|_| GatewayAssemblyError::Region {
            region: region.to_owned(),
        })?;
        let checks = compatibility::checks()?;
        let hosts = compatibility::hosts(&assembly.server_domains, &checks)?;
        let strict_paths = checks.contains(&rustfs_gateway::RustfsStrictCheck::Paths);
        if *assembly.server_ctx.admin_v5_strict_paths.get_or_init(|| strict_paths) != strict_paths {
            return Err(GatewayAssemblyError::StrictChecks);
        }
        // Every legacy RustFS reading of a request, a credential scope and an answer, in the
        // gateway's one reviewable preset; its other half is on the authenticator.
        let credentials = Arc::new(IamCredentials::new(iam, root));
        let builder = base
            .rustfs_profile_with_checks(&checks)
            // Widen the wire-body limit for aws-chunked framing overhead while `service_config`
            // enforces the 5 GiB single-request ceiling on the decoded object payload.
            .limits(Limits {
                max_body_bytes: max_framed_upload_bytes(MAX_SINGLE_PUT_OBJECT_SIZE),
                ..Limits::default()
            })
            // Shipped RustFS authorizes before it judges an SSE header; the handler entry answers
            // the refusal once authorization succeeds.
            .defer_encryption_header_refusals_to_handlers()
            .authenticator(authenticator(
                SigV4Authenticator::with_guard_config(credentials, regions, credential_guard())
                    .rustfs_profile_with_checks(&checks),
            ))
            .authorizer(authorizer)
            .authz_audit(indeterminate_audit::IndeterminateAudit)
            .observer(GatewayResponseAudit)
            .bucket_owner_source(ReportedOwner(owner().id.map(Arc::from)))
            // Both gates follow the deployment setting; transport facts remain per request.
            .sse_config(if require_tls() {
                SseConfig::strict()
            } else {
                SseConfig::allowing_customer_keys_over_plaintext(
                    PlaintextCustomerKeyAck::i_understand_customer_keys_will_be_sent_in_the_clear(),
                )
            })
            .host_resolver(express_listing::ListingHosts(hosts))
            // The fallback only: `attach_host_facts` hands RustFS's own identifier over.
            .trace_source(MintedTraces::with_uuid_request_ids());
        let builder = if assembly.keystone_auth.is_some() {
            builder.host_verified_header_token(
                keystone_header_token_claim().map_err(|_| GatewayAssemblyError::KeystoneClaim)?,
                KeystoneVerifier,
            )
        } else {
            builder
        };
        let (builder, _settings) = builder.config(service_config(assembly.body_read_timeout, DEFAULT_MAX_BUFFERED_BODY_BYTES));
        Ok(builder)
    }

    /// Select is the one read-only S3 POST. Use the dispatching service's
    /// exact route selection, including conflicts with write selectors.
    pub(super) fn is_select(&self, head: &http::request::Parts) -> bool {
        matches!(
            self.service.classify(head),
            rustfs_gateway::Classification::Operation("SelectObjectContent")
        )
    }

    /// Answers one request on the gateway stack, with the host's facts attached.
    pub(crate) fn call<B>(&self, mut request: Request<B>) -> impl Future<Output = Response<rustfs_gateway::Body>> + Send + 'static
    where
        B: http_body::Body + Send + 'static,
        B::Data: Send,
        B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        let unsigned_extension_refusal =
            crate::auth::reject_unsigned_extension_headers_on_signed_request(request.headers(), request.uri().query())
                .err()
                .map(|err| err.message().unwrap_or(crate::auth::UNSIGNED_HEADERS_MESSAGE).to_owned());
        let missing_content_length_chunked_put = !self.control_plane && is_missing_content_length_chunked_object_put(&request);
        if self.control_plane {
            control_plane::attach_head(&mut request);
        }
        // Read after `attach_head`, which leaves a repeated `Authorization` anonymous.
        let signed_empty_payload = self.control_plane && control_plane::signs_the_empty_payload_without_a_length(&request);
        let extensions = request.extensions_mut();
        extensions.remove::<KeystoneEstablished>();
        extensions.remove::<OwnedKeystoneIdentity>();
        extensions.remove::<EarlyAuthHandoff>();
        let validation = extensions.remove::<rustfs_keystone::KeystoneRequestIdentity>();
        let valid = match (validation, self.keystone_auth.as_ref()) {
            (Some(validation), Some(provider)) => {
                validation
                    .take_for(provider)
                    .ok()
                    .is_some_and(|(proof, credentials, had_session_token)| {
                        if establish_keystone_identity(extensions, proof).is_err() {
                            return false;
                        }
                        extensions.insert(OwnedKeystoneIdentity {
                            credentials,
                            had_session_token,
                        });
                        true
                    })
            }
            (Some(_), None) => false,
            (None, _) => true,
        };
        extensions.insert(EarlyAuthHandoff::new());
        let secure_transport = attach_host_facts(extensions);
        let refusal_request_id = (unsigned_extension_refusal.is_some() || missing_content_length_chunked_put).then(|| {
            extensions
                .get::<RequestContext>()
                .and_then(host_request_id)
                .map(|id| id.request_id().as_str().to_owned())
                .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string())
        });
        let track_plaintext_post_ssec =
            !secure_transport && *request.method() == http::Method::POST && !carries_ssec_headers(request.headers());
        // `Connection` is an HTTP/1 header; HTTP/2 and HTTP/3 forbid it and end only the stream.
        let http1 = request.version() < http::Version::HTTP_2;
        let is_head = request.method() == http::Method::HEAD;
        let v5 = self.control_plane && crate::admin::route_table::is_management_path(request.uri().path());
        let oidc = v5 && crate::admin::handlers::oidc::is_v5_oidc_request(request.method(), request.uri().path());
        let oidc_logout = oidc && request.method() == http::Method::POST;
        // The v5 GET methods have no payload. A body-discarding codec
        // must never turn a request with data into a successful signed read.
        let v5_body = v5
            && request.method() == http::Method::GET
            && (request.headers().contains_key(http::header::TRANSFER_ENCODING)
                || request.headers().get(http::header::CONTENT_LENGTH).is_some_and(|v| v != "0")
                || (!request.body().is_end_stream() && request.body().size_hint().exact() != Some(0)));
        let list_directory = !self.control_plane && express_listing::is_directory_listing(&request);
        let read_only = is_head || request.method() == http::Method::GET;
        let service = match self.object_lambda_fallback.as_ref() {
            Some(fallback) if crate::admin::router::object_lambda_target(request.method(), request.uri()).is_some() => {
                fallback.clone()
            }
            _ => self.service.clone(),
        };
        async move {
            if v5 && (!valid || unsigned_extension_refusal.is_some() || v5_body) {
                let status = if v5_body {
                    http::StatusCode::BAD_REQUEST
                } else {
                    http::StatusCode::UNAUTHORIZED
                };
                let mut response = Response::new(rustfs_gateway::Body::empty());
                crate::admin::handlers::admin_v5::write_error(&mut response, status, is_head, rustfs_gateway::Body::from_bytes);
                if http1 {
                    response
                        .headers_mut()
                        .insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
                }
                return response;
            }
            if !valid {
                let mut response = Response::new(rustfs_gateway::Body::empty());
                *response.status_mut() = http::StatusCode::FORBIDDEN;
                return response;
            }
            if let Some(message) = unsigned_extension_refusal {
                let request_id = refusal_request_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
                return unsigned_extension_header_response(&message, &request_id, is_head, http1);
            }
            if missing_content_length_chunked_put {
                let request_id = refusal_request_id.unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
                return missing_content_length_response(&request_id, is_head, http1);
            }
            // The service's own entry, not its tower adapter: the adapter reads a body the handler
            // left unread in a detached task of its own, which takes the body away from
            // `EarlyResponseBodyService`, the drain the HTTP/1-2 shutdown accounting owns. The
            // adapter's connection verdict is kept.
            // Enter both task-local scopes before constructing the service future.
            // Synchronous dispatch and subsequent polls must see the same request.
            let dispatch = async move {
                if signed_empty_payload {
                    service.call(request.map(control_plane::SignedEmptyBody::new)).await
                } else {
                    service.call(request).await
                }
            };
            let call = express_listing::DIRECTORY_LISTING.scope(list_directory, dispatch);
            let mut response = crate::app::express_usecase::with_request_read_scope(read_only, call).await;
            if v5
                && !response.status().is_success()
                && !(oidc && response.status().is_redirection())
                && !(oidc_logout
                    && matches!(response.status(), http::StatusCode::BAD_REQUEST | http::StatusCode::TOO_MANY_REQUESTS))
                && !response
                    .headers()
                    .get(http::header::CONTENT_TYPE)
                    .is_some_and(|v| v == "application/json")
            {
                let status = v5_gateway_status(&response);
                crate::admin::handlers::admin_v5::write_error(&mut response, status, is_head, rustfs_gateway::Body::from_bytes);
            }
            if track_plaintext_post_ssec && is_plaintext_ssec_refusal_response(&response) {
                report_plaintext_ssec();
            }
            if http1 && connection_intent_of(&response).is_some_and(ConnectionIntent::must_close) {
                response
                    .headers_mut()
                    .insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
            }
            response
        }
    }
}

/// Returns true for HTTP/1.x S3 data-plane `PUT /{bucket}/{key}` requests carrying
/// `Transfer-Encoding: chunked` without `Content-Length` and without AWS streaming headers
/// (`x-amz-decoded-content-length` or `Content-Encoding: aws-chunked`).
fn is_missing_content_length_chunked_object_put<B>(request: &Request<B>) -> bool {
    if request.version() >= http::Version::HTTP_2 || *request.method() != http::Method::PUT {
        return false;
    }
    let is_object_path = request
        .uri()
        .path()
        .strip_prefix('/')
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(bucket, key)| !bucket.is_empty() && !key.is_empty());
    if !is_object_path {
        return false;
    }
    let headers = request.headers();
    let has_chunked_transfer_encoding = headers
        .get_all(http::header::TRANSFER_ENCODING)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("chunked"));
    if !has_chunked_transfer_encoding {
        return false;
    }
    if headers.contains_key(http::header::CONTENT_LENGTH) || headers.contains_key("x-amz-decoded-content-length") {
        return false;
    }
    let has_aws_chunked_encoding = headers
        .get_all(http::header::CONTENT_ENCODING)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("aws-chunked"));
    !has_aws_chunked_encoding
}

/// Renders an S3 `411 Length Required` (`MissingContentLength`) refusal before authentication when
/// an HTTP/1.1 data-plane object `PUT` uses `Transfer-Encoding: chunked` without a declared length.
fn missing_content_length_response(request_id: &str, is_head: bool, http1: bool) -> Response<rustfs_gateway::Body> {
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>MissingContentLength</Code><Message>You must provide the Content-Length HTTP header.</Message><RequestId>{request_id}</RequestId></Error>"
    );
    let content_length = xml.len();
    let body = if is_head {
        rustfs_gateway::Body::empty()
    } else {
        rustfs_gateway::Body::from_bytes(bytes::Bytes::from(xml))
    };
    let mut response = Response::new(body);
    *response.status_mut() = http::StatusCode::LENGTH_REQUIRED;
    let headers = response.headers_mut();
    headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/xml"));
    headers.insert(http::header::CONTENT_LENGTH, http::HeaderValue::from(content_length));
    if let Ok(value) = http::HeaderValue::from_str(request_id) {
        headers.insert(http::header::HeaderName::from_static("x-amz-request-id"), value);
    }
    if http1 {
        headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
    }
    response
}

/// Renders an S3 `403 AccessDenied` refusal matching the gateway's header guard format when a
/// signed request carries an unsigned `x-rustfs-*` or `x-minio-*` extension header.
fn unsigned_extension_header_response(
    message: &str,
    request_id: &str,
    is_head: bool,
    http1: bool,
) -> Response<rustfs_gateway::Body> {
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>AccessDenied</Code><Message>{message}</Message><RequestId>{request_id}</RequestId></Error>"
    );
    let content_length = xml.len();
    let body = if is_head {
        rustfs_gateway::Body::empty()
    } else {
        rustfs_gateway::Body::from_bytes(bytes::Bytes::from(xml))
    };
    let mut response = Response::new(body);
    *response.status_mut() = http::StatusCode::FORBIDDEN;
    let headers = response.headers_mut();
    headers.insert(http::header::CONTENT_TYPE, http::HeaderValue::from_static("application/xml"));
    headers.insert(http::header::CONTENT_LENGTH, http::HeaderValue::from(content_length));
    if let Ok(value) = http::HeaderValue::from_str(request_id) {
        headers.insert(http::header::HeaderName::from_static("x-amz-request-id"), value);
    }
    if http1 {
        headers.insert(http::header::CONNECTION, http::HeaderValue::from_static("close"));
    }
    response
}

/// The gateway stack over a server context, with requests signed by a root it publishes on that
/// context: for tests that drive an operation through the wire codec, authentication and
/// authorization instead of calling its use case.
#[cfg(test)]
pub(crate) struct TestGateway(GatewayStack);

#[cfg(test)]
impl TestGateway {
    pub(crate) const ACCESS_KEY: &str = "gatewaytestroot";
    pub(crate) const SECRET_KEY: &str = "gateway-test-root-secret";

    pub(crate) async fn call(&self, request: Request<rustfs_gateway::Body>) -> Response<rustfs_gateway::Body> {
        Box::pin(self.0.call(request)).await
    }

    /// Publishes the root on `context` and assembles the stack over `slot`, which holds `context`.
    pub(crate) fn over(context: &crate::runtime_sources::AppContext, slot: Arc<ServerContextSlot>) -> Self {
        assert!(
            context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: Self::ACCESS_KEY.to_owned(),
                secret_key: Self::SECRET_KEY.to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }),
            "the test context has no root yet"
        );
        let stack = GatewayStack::assemble(GatewayAssembly {
            server_ctx: slot,
            root_access_key: Self::ACCESS_KEY.to_owned(),
            root_secret_key: Self::SECRET_KEY.to_owned(),
            region: None,
            server_domains: Vec::new(),
            console_origin: false,
            body_read_timeout: Duration::from_secs(300),
            keystone_auth: None,
        })
        .expect("the gateway stack assembles");
        Self(stack)
    }

    /// `method target` with `headers` and `body`, header-signed by the root over an unsigned
    /// payload. A `Result`, so a call site reads as a service call does.
    pub(crate) async fn signed(
        &self,
        method: http::Method,
        target: &str,
        headers: Vec<(&str, String)>,
        body: bytes::Bytes,
    ) -> Result<Response<rustfs_gateway::Body>, std::convert::Infallible> {
        use crate::server::gateway_handlers::test_support::{Signed, signed_request_with_headers};
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        // The signer takes the canonical spelling of a subresource, `uploads=` for `uploads`.
        let query = query
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(|pair| {
                if pair.contains('=') {
                    pair.to_owned()
                } else {
                    format!("{pair}=")
                }
            })
            .collect::<Vec<_>>()
            .join("&");
        let mut signed_headers = http::HeaderMap::new();
        // The length is the body's own, set below; the signer does not sign it.
        for (name, value) in headers
            .into_iter()
            .filter(|(name, _)| !name.eq_ignore_ascii_case("content-length"))
        {
            signed_headers.append(
                http::HeaderName::from_bytes(name.as_bytes()).expect("a header name"),
                value.parse().expect("a header value"),
            );
        }
        let request =
            signed_request_with_headers(Signed::Header, method, path, &query, Self::ACCESS_KEY, Self::SECRET_KEY, signed_headers);
        let mut request = request.map(|_| http_body_util::Full::new(body.clone()));
        request
            .headers_mut()
            .insert(http::header::CONTENT_LENGTH, http::HeaderValue::from(body.len()));
        Ok(Box::pin(self.0.call(request)).await)
    }
}

/// The early gate over `table` and the two metadata listings. An operation the table does not
/// serve is denied. A served operation is decided by [`crate::server::gateway_authorizer`], which
/// may deny only what the handler's legacy hook would deny.
fn early_gate(table: OperationTable, server_ctx: Arc<ServerContextSlot>) -> impl Authorizer {
    crate::server::gateway_authorizer::early_gate(table, server_ctx)
}

/// The gateway's request settings for RustFS, every deadline stated instead of inherited.
///
/// No handler runs under a total deadline, object data included: the legacy stack has none, and a
/// large transfer must not be cut off for its duration. A committed answer is not bounded either.
/// The request body keeps RustFS's own idle bound and no throughput floor, and at most
/// `max_buffered_body_bytes` of it is held.
pub(super) fn service_config(body_read_timeout: Duration, max_buffered_body_bytes: u64) -> ServiceConfig {
    let handlers = HandlerDeadlineConfig::default()
        .without_deadline(HandlerDeadlineClass::Standard)
        .without_deadline(HandlerDeadlineClass::Extended)
        .without_commit_progress_deadline();
    ServiceConfig::new(max_buffered_body_bytes)
        .with_signed_admin_json_body_ceiling(8 * 1024 * 1024)
        .with_implicit_sigv4_payload_under(
            rustfs_gateway_dialect_rustfs_admin::TABLE_CATALOG_PREFIXES,
            &[rustfs_gateway::sig::SigService::S3, rustfs_gateway::sig::SigService::S3Tables],
        )
        .with_upload_object_ceiling(MAX_SINGLE_PUT_OBJECT_SIZE)
        .with_handler_deadlines(handlers)
        .with_request_body_deadlines(body_deadlines(body_read_timeout))
}

/// RustFS's body read timeout as the gateway's idle deadlines: the same silence is allowed before
/// the first byte and between reads, and zero lifts both.
fn body_deadlines(read_timeout: Duration) -> RequestBodyDeadlineConfig {
    RequestBodyDeadlineConfig::new(read_timeout, read_timeout)
        .unwrap_or(RequestBodyDeadlineConfig::S3.without_idle_deadlines())
        .without_throughput_floor()
}

fn is_plaintext_ssec_refusal_response(response: &Response<rustfs_gateway::Body>) -> bool {
    if response.status() != http::StatusCode::BAD_REQUEST {
        return false;
    }
    let Some(segments) = response.body().try_as_vectored() else {
        return false;
    };
    let matches =
        |body: &str| body.contains("<Code>InvalidRequest</Code>") && body.contains("must be made over a secure connection");
    match segments {
        [single] => std::str::from_utf8(single).is_ok_and(matches),
        multiple => {
            let total: usize = multiple.iter().map(bytes::Bytes::len).sum();
            if total > 4096 {
                return false;
            }
            let mut buf = Vec::with_capacity(total);
            for segment in multiple {
                buf.extend_from_slice(segment);
            }
            std::str::from_utf8(&buf).is_ok_and(matches)
        }
    }
}

/// Attaches what the gateway reads about a request from its host: whether the transport was
/// secure, the client address after RustFS's trusted-proxy correction, and RustFS's request
/// identifier. Each is derived from what RustFS's own layers already attached; no header is read.
pub(super) fn attach_host_facts(extensions: &mut Extensions) -> bool {
    let client_info = extensions.get::<ClientInfo>();
    let native_tls = extensions.get::<NativeTlsTransport>().is_some_and(|transport| transport.0);
    let secure = is_secure_transport(native_tls, client_info);
    let security = if secure {
        TransportSecurity::Encrypted
    } else {
        TransportSecurity::Plaintext
    };
    let client_ip = client_info.map(|info| info.real_ip).or_else(|| {
        extensions
            .get::<Option<RemoteAddr>>()
            .and_then(|peer| peer.as_ref().map(|peer| peer.0.ip()))
    });
    // An identifier outside the gateway's alphabet is not handed over; the gateway mints its own.
    let request_id = extensions.get::<RequestContext>().and_then(host_request_id);

    extensions.insert(security);
    if let Some(client_ip) = client_ip {
        extensions.insert(ClientAddr::from_peer(client_ip));
    }
    if let Some(request_id) = request_id {
        extensions.insert(request_id);
    }
    secure
}

/// The identifier the outer layer assigned is the one the gateway is handed.
impl RequestIdCarrier for RequestContext {
    fn request_id(&self) -> &str {
        &self.request_id
    }
}

/// One-shot per-request handoff from [`super::gateway_authorizer::EarlyAuthorizer`] to
/// [`super::gateway_handlers`], installed fresh on every request in [`GatewayStack::call`].
/// Avoids repeating identical credential resolution and policy evaluation on the hot read path
/// while requiring exact binding to `server_ctx`, caller identity, and operation target.
#[derive(Clone, Default)]
pub(in crate::server) struct EarlyAuthHandoff {
    slot: Arc<parking_lot::Mutex<Option<EarlyAuthHandoffState>>>,
}

struct EarlyAuthHandoffState {
    server_ctx_ptr: usize,
    access_key: Option<String>,
    session_token: Option<String>,
    req_info: Option<crate::storage_api::server::http::access::ReqInfo>,
    envelope_parts: Option<EarlyEnvelopeParts>,
    authorized_read: Option<AuthorizedReadProof>,
}

#[derive(Default)]
pub(in crate::server) struct EarlyEnvelopeParts {
    pub(in crate::server) headers: Option<http::HeaderMap>,
    pub(in crate::server) multipart_sse_conditions: Option<crate::storage_api::server::http::access::MultipartSseConditions>,
    pub(in crate::server) request_context: Option<RequestContext>,
    pub(in crate::server) region: Option<String>,
    pub(in crate::server) service: Option<String>,
}

pub(in crate::server) struct AuthorizedReadProof {
    pub(in crate::server) operation: &'static str,
    pub(in crate::server) bucket: String,
    pub(in crate::server) key: String,
    pub(in crate::server) version_id: Option<String>,
    /// Migration source generation captured prior to early policy evaluation so recreating the
    /// bucket between early authorization and handler entry cannot rebind the read to a new bucket.
    pub(in crate::server) odm_read_generation: crate::storage_api::server::http::access::OdmReadGenerationGuard,
}

impl EarlyAuthHandoff {
    pub(in crate::server) fn new() -> Self {
        Self::default()
    }

    pub(in crate::server) fn store(
        &self,
        server_ctx_ptr: usize,
        access_key: Option<String>,
        session_token: Option<String>,
        req_info: crate::storage_api::server::http::access::ReqInfo,
        envelope_parts: EarlyEnvelopeParts,
        authorized_read: Option<AuthorizedReadProof>,
    ) {
        *self.slot.lock() = Some(EarlyAuthHandoffState {
            server_ctx_ptr,
            access_key,
            session_token,
            req_info: Some(req_info),
            envelope_parts: Some(envelope_parts),
            authorized_read,
        });
    }

    pub(in crate::server) fn take_envelope_parts(
        &self,
        server_ctx_ptr: usize,
        access_key: Option<&str>,
    ) -> Option<EarlyEnvelopeParts> {
        let mut guard = self.slot.lock();
        let state = guard.as_mut()?;
        if state.server_ctx_ptr != server_ctx_ptr || state.access_key.as_deref() != access_key {
            return None;
        }
        state.envelope_parts.take()
    }

    pub(in crate::server) fn take_caller(
        &self,
        server_ctx_ptr: usize,
        access_key: Option<&str>,
        session_token: &str,
    ) -> Option<crate::storage_api::server::http::access::ReqInfo> {
        let mut guard = self.slot.lock();
        let state = guard.as_mut()?;
        let token_matches = state.session_token.as_deref().unwrap_or("") == session_token;
        if state.server_ctx_ptr != server_ctx_ptr || state.access_key.as_deref() != access_key || !token_matches {
            *guard = None;
            return None;
        }
        state.req_info.take()
    }

    pub(in crate::server) fn take_authorized_read(
        &self,
        server_ctx_ptr: usize,
        operation: &'static str,
        bucket: &str,
        key: &str,
        version_id: Option<&str>,
    ) -> Option<crate::storage_api::server::http::access::OdmReadGenerationGuard> {
        let mut guard = self.slot.lock();
        let state = guard.take()?;
        if state.server_ctx_ptr != server_ctx_ptr {
            return None;
        }
        let proof = state.authorized_read?;
        if proof.operation == operation && proof.bucket == bucket && proof.key == key && proof.version_id.as_deref() == version_id
        {
            Some(proof.odm_read_generation)
        } else {
            None
        }
    }
}

/// Control-plane and admin hosts bypass `ReadinessGateLayer` so their own admission gates
/// (`AdminBridge`, `S3Router::admit`, `ReservedConsole`) can return an audited `503
/// ServiceUnavailable` after signature verification. While `server_ctx` has no installed
/// `AppContext`, verify root signatures against this server's configured `GatewayAssembly`
/// credentials; once `AppContext` is installed, delegate strictly to `live_root`.
pub(super) fn control_plane_root(
    assembly: &GatewayAssembly,
) -> Result<impl Fn() -> Option<Arc<RootCredentials>> + Send + Sync + 'static, GatewayAssemblyError> {
    let startup_root = Arc::new(
        RootCredentials::new(&assembly.root_access_key, &assembly.root_secret_key, &assembly.root_secret_key)
            .map_err(GatewayAssemblyError::RootCredentials)?,
    );
    let server_ctx = Arc::clone(&assembly.server_ctx);
    let live = live_root(Arc::clone(&server_ctx));
    Ok(move || {
        if server_ctx.installed_app_context().is_some() {
            live()
        } else {
            Some(Arc::clone(&startup_root))
        }
    })
}

/// The root credentials of one server as they are now, read from this server's installed
/// `AppContext` via [`ActionCredentialInterface::get_shared`] (which prefers context-published
/// credentials and falls back to ambient process credentials only when the context has not
/// published its own). `None` while this server context is uninstalled, lacks root credentials, or
/// cannot verify a signature, which the adapters answer as unavailable.
pub(super) fn live_root(server_ctx: Arc<ServerContextSlot>) -> impl Fn() -> Option<Arc<RootCredentials>> + Send + Sync + 'static {
    struct CachedRoot {
        source: Arc<rustfs_credentials::Credentials>,
        credentials: Arc<RootCredentials>,
    }
    let cached: arc_swap::ArcSwapOption<CachedRoot> = arc_swap::ArcSwapOption::empty();
    move || {
        let root = server_ctx.installed_app_context()?.action_credentials_ref().get_shared()?;
        if let Some(entry) = cached.load().as_ref() {
            let matches_current = Arc::ptr_eq(&entry.source, &root)
                || (crate::auth::constant_time_eq(&entry.source.access_key, &root.access_key)
                    && crate::auth::constant_time_eq(&entry.source.secret_key, &root.secret_key));
            if matches_current {
                return Some(Arc::clone(&entry.credentials));
            }
        }
        // Match `check_claims_from_token_with_context`: STS session tokens are signed with this
        // server context's root secret rather than a process-global key.
        let built = RootCredentials::new(&root.access_key, &root.secret_key, &root.secret_key)
            .ok()
            .map(Arc::new)?;
        cached.store(Some(Arc::new(CachedRoot {
            source: root,
            credentials: Arc::clone(&built),
        })));
        Some(built)
    }
}

/// The owner id RustFS reports, answered for every bucket. Without one, every owner check refuses.
struct ReportedOwner(Option<Arc<str>>);

impl BucketOwnerSource for ReportedOwner {
    fn owner<'a>(&'a self, _bucket: &'a BucketName) -> BoxFuture<'a, Result<Arc<str>, BucketOwnerError>> {
        let answer = self.0.clone().ok_or_else(BucketOwnerError::unavailable);
        Box::pin(async move { answer })
    }
}

/// The IAM system of one server, looked up when a credential is: IAM is installed after the
/// listener starts, so the assembly cannot hold a handle.
pub(super) struct ServerIam {
    pub(super) server_ctx: Arc<ServerContextSlot>,
}

impl ServerIam {
    fn ready_context(&self) -> Option<Arc<crate::runtime_sources::AppContext>> {
        self.server_ctx
            .installed_app_context()
            .filter(|context| context.iam().is_ready())
    }
}

impl IamKeyLookup for ServerIam {
    fn is_ready(&self) -> bool {
        self.ready_context().is_some()
    }

    fn check_key<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<(Option<UserIdentity>, bool), IamError>> {
        Box::pin(async move {
            let Some(context) = self.ready_context() else {
                return Err(IamError::IamSysNotInitialized);
            };
            let iam = context.iam().handle();
            // `credential_guard` leaves it to IAM to remember the keys that it does not have.
            let lookup = iam.check_request_key(access_key);
            rustfs_iam::sys::with_scoped_root_credentials(context.action_credentials().get(), lookup).await
        })
    }
}

#[cfg(test)]
mod snowball_tests {
    use super::*;
    use crate::app::storage_api::error::is_err_object_not_found;
    use crate::app::storage_api::test::StorageObjectOptions;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use crate::app::storage_api::test::contract::object::ObjectOperations as _;
    use bytes::Bytes;
    use http_body_util::BodyExt as _;
    use rustfs_gateway_stream::Body;
    use tokio_tar::Header;
    use uuid::Uuid;

    #[test]
    #[serial_test::serial]
    fn snowball_extract_preserves_sha256_failure_after_sniffing() {
        let handle = std::thread::Builder::new()
            .name("snowball-sha256".to_string())
            .stack_size(8 * rustfs_config::DEFAULT_THREAD_STACK_SIZE)
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("snowball test runtime");
                runtime.block_on(snowball_extract_preserves_sha256_failure_after_sniffing_case());
            })
            .expect("snowball test thread");
        if let Err(payload) = handle.join() {
            std::panic::resume_unwind(payload);
        }
    }

    async fn snowball_extract_preserves_sha256_failure_after_sniffing_case() {
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        if crate::runtime_sources::current_app_context().is_none() {
            crate::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        }
        let ambient = crate::runtime_sources::current_app_context().expect("Snowball gateway test requires an AppContext");
        let context = Arc::new(crate::runtime_sources::AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let bucket = format!("extract-body-error-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create extract test bucket");
        let mut header = Header::new_gnu();
        header.set_path("member.txt").expect("valid member path");
        header.set_size(0);
        header.set_mode(0o644);
        header.set_cksum();
        let mut archive = header.as_bytes().to_vec();
        archive.extend_from_slice(&[0; 1024]);
        let archive = Bytes::from(archive);
        let slot = ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let gateway = TestGateway::over(&context, slot);
        for valid in [false, true] {
            let digest = if valid {
                rustfs_utils::crypto::hex_sha256(&archive, str::to_owned)
            } else {
                "00".repeat(32)
            };
            // The first frame supplies the sniff prefix. The gateway compares the signed
            // payload digest when it reaches the end of the second frame.
            let body = Body::from_segments([archive.slice(..16), archive.slice(16..)]);
            let request = http::Request::put(format!("http://localhost/{bucket}/archive.tar"))
                .header(http::header::HOST, "localhost")
                .header(http::header::CONTENT_LENGTH, archive.len())
                .header("x-amz-meta-snowball-auto-extract", "true")
                .header("x-amz-content-sha256", digest)
                .body(body)
                .expect("build Snowball upload");
            let request = rustfs_signer::try_sign_v4(
                request,
                i64::try_from(archive.len()).expect("archive length fits i64"),
                TestGateway::ACCESS_KEY,
                TestGateway::SECRET_KEY,
                "",
                "us-east-1",
            )
            .expect("sign Snowball upload");
            let response = gateway.call(request).await;
            let status = response.status();
            let response = response
                .into_body()
                .collect()
                .await
                .expect("collect Snowball response")
                .to_bytes();
            if valid {
                assert_eq!(status, http::StatusCode::OK, "{response:?}");
                assert_eq!(
                    store
                        .get_object_info(&bucket, "member.txt", &StorageObjectOptions::default())
                        .await
                        .expect("matching digest must extract the member")
                        .size,
                    0
                );
            } else {
                assert_eq!(status, http::StatusCode::BAD_REQUEST, "{response:?}");
                assert!(
                    std::str::from_utf8(&response)
                        .expect("S3 error response is UTF-8")
                        .contains("<Code>XAmzContentSHA256Mismatch</Code>"),
                    "{response:?}"
                );
                let missing = store
                    .get_object_info(&bucket, "member.txt", &StorageObjectOptions::default())
                    .await
                    .expect_err("rejected archive cannot publish a member");
                assert!(is_err_object_not_found(&missing), "{missing}");
            }
            let missing = store
                .get_object_info(&bucket, "archive.tar", &StorageObjectOptions::default())
                .await
                .expect_err("the archive itself must not be stored");
            assert!(is_err_object_not_found(&missing), "{missing}");
        }
    }
}

#[cfg(test)]
mod object_lock_tests {
    use super::*;
    use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
    use bytes::Bytes;
    use http::{Method, StatusCode};
    use http_body_util::BodyExt as _;
    use md5::Digest as _;
    use rustfs_gateway_types::persistence::parse_object_lock;
    use uuid::Uuid;

    #[tokio::test]
    #[serial_test::serial]
    async fn object_lock_round_trips_the_default_retention() {
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let context = Arc::new(crate::runtime_sources::AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let slot = ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let gateway = TestGateway::over(&context, slot);
        let bucket = format!("lock-config-{}", Uuid::new_v4());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled: true,
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create object-lock bucket");

        let xml = b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>\
            <Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>30</Days></DefaultRetention></Rule></ObjectLockConfiguration>";
        let target = format!("/{bucket}?object-lock");
        let checksum = base64_simd::STANDARD.encode_to_string(md5::Md5::digest(xml));
        let put = gateway
            .signed(Method::PUT, &target, vec![("content-md5", checksum)], Bytes::from_static(xml))
            .await
            .expect("PUT Object Lock configuration");
        let put_status = put.status();
        let put_body = put
            .into_body()
            .collect()
            .await
            .expect("collect PUT Object Lock response")
            .to_bytes();
        assert_eq!(put_status, StatusCode::OK, "{}", String::from_utf8_lossy(&put_body));

        let (stored, _) = crate::storage_api::server::gateway_stack::get_object_lock_config(&bucket)
            .await
            .expect("stored lock config");
        assert_eq!(stored.object_lock_enabled.as_deref(), Some("Enabled"));

        let get = gateway
            .signed(Method::GET, &target, vec![], Bytes::new())
            .await
            .expect("GET Object Lock configuration");
        assert_eq!(get.status(), StatusCode::OK);
        let body = get
            .into_body()
            .collect()
            .await
            .expect("collect GET Object Lock response")
            .to_bytes();
        let returned = parse_object_lock(&body).expect("get lock configuration");
        assert_eq!(returned, stored);
        let retention = returned
            .rule
            .expect("stored Object Lock rule")
            .default_retention
            .expect("stored default retention");
        assert_eq!(retention.mode.as_deref(), Some("GOVERNANCE"));
        assert_eq!(retention.days, Some(30));
        assert_eq!(retention.years, None);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn sigv2_delete_objects_and_config_puts_enforce_content_md5_post_auth() {
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        let context = Arc::new(crate::runtime_sources::AppContext::new(Arc::clone(&store), ambient.iam(), ambient.kms()));
        let slot = ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let gateway = TestGateway::over(&context, slot);
        let bucket = format!("sigv2-digest-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create sigv2 digest test bucket");

        let delete_xml = "<Delete><Object><Key>missing-key</Key></Object></Delete>";
        let sign_v2 = |method: Method, uri: String, body: &str, with_md5: bool, secret: &str| {
            let mut builder = http::Request::builder()
                .method(method)
                .uri(uri)
                .header(http::header::HOST, "localhost")
                .header("date", chrono::Utc::now().format("%a, %d %b %Y %H:%M:%S GMT").to_string())
                .header(http::header::CONTENT_TYPE, "application/xml")
                .header(http::header::CONTENT_LENGTH, body.len());
            if with_md5 {
                let md5 = base64_simd::STANDARD.encode_to_string(md5::Md5::digest(body.as_bytes()));
                builder = builder.header("content-md5", md5);
            }
            let req = builder
                .body(rustfs_gateway::Body::from_bytes(Bytes::copy_from_slice(body.as_bytes())))
                .expect("build sigv2 request");
            rustfs_signer::try_sign_v2(req, body.len() as i64, TestGateway::ACCESS_KEY, secret, false)
                .expect("sign sigv2 request")
        };

        // Missing Content-MD5 on valid SigV2 DeleteObjects -> 400 MissingContentMD5 post-auth.
        let missing = gateway
            .call(sign_v2(
                Method::POST,
                format!("http://localhost/{bucket}?delete"),
                delete_xml,
                false,
                TestGateway::SECRET_KEY,
            ))
            .await;
        assert_eq!(missing.status(), StatusCode::BAD_REQUEST);
        let missing_body = missing.into_body().collect().await.unwrap().to_bytes();
        assert!(
            String::from_utf8_lossy(&missing_body).contains("<Code>MissingContentMD5</Code>"),
            "{}",
            String::from_utf8_lossy(&missing_body)
        );

        // Wrong secret fails auth (403) rather than MissingContentMD5 (400).
        let wrong_secret = gateway
            .call(sign_v2(
                Method::POST,
                format!("http://localhost/{bucket}?delete"),
                delete_xml,
                false,
                "wrong-sigv2-secret-key",
            ))
            .await;
        assert_eq!(wrong_secret.status(), StatusCode::FORBIDDEN);

        // Valid SigV2 DeleteObjects with matching Content-MD5 -> 200 OK.
        let ok = gateway
            .call(sign_v2(
                Method::POST,
                format!("http://localhost/{bucket}?delete"),
                delete_xml,
                true,
                TestGateway::SECRET_KEY,
            ))
            .await;
        let ok_status = ok.status();
        let ok_body = ok.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(ok_status, StatusCode::OK, "{}", String::from_utf8_lossy(&ok_body));

        // Tampered body after signing valid Content-MD5 -> 400 BadDigest.
        let mut tampered = sign_v2(
            Method::POST,
            format!("http://localhost/{bucket}?delete"),
            delete_xml,
            true,
            TestGateway::SECRET_KEY,
        );
        *tampered.body_mut() = rustfs_gateway::Body::from_bytes(Bytes::from(delete_xml.replace("missing-key", "other-key")));
        let tampered_resp = gateway.call(tampered).await;
        assert_eq!(tampered_resp.status(), StatusCode::BAD_REQUEST);
        let tampered_body = tampered_resp.into_body().collect().await.unwrap().to_bytes();
        assert!(
            String::from_utf8_lossy(&tampered_body).contains("<Code>BadDigest</Code>"),
            "{}",
            String::from_utf8_lossy(&tampered_body)
        );

        // Non-empty SigV2 bucket config PUT without Content-MD5 -> 400 MissingContentMD5.
        let versioning_xml = "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        let cfg_missing = gateway
            .call(sign_v2(
                Method::PUT,
                format!("http://localhost/{bucket}?versioning"),
                versioning_xml,
                false,
                TestGateway::SECRET_KEY,
            ))
            .await;
        assert_eq!(cfg_missing.status(), StatusCode::BAD_REQUEST);
        let cfg_body = cfg_missing.into_body().collect().await.unwrap().to_bytes();
        assert!(
            String::from_utf8_lossy(&cfg_body).contains("<Code>MissingContentMD5</Code>"),
            "{}",
            String::from_utf8_lossy(&cfg_body)
        );

        let cfg_retry = gateway
            .call(sign_v2(
                Method::PUT,
                format!("http://localhost/{bucket}?versioning"),
                versioning_xml,
                true,
                TestGateway::SECRET_KEY,
            ))
            .await;
        assert_eq!(cfg_retry.status(), StatusCode::OK);
    }
}

#[cfg(test)]
mod plaintext_ssec_tests {
    use super::is_plaintext_ssec_refusal_response;
    use bytes::Bytes;
    use http::{Response, StatusCode};

    fn response(status: StatusCode, body: &'static str) -> Response<rustfs_gateway::Body> {
        let mut resp = Response::new(rustfs_gateway::Body::from_bytes(Bytes::from_static(body.as_bytes())));
        *resp.status_mut() = status;
        resp
    }

    #[test]
    fn detects_only_gateway_plaintext_ssec_refusals() {
        let gateway_refusal = response(
            StatusCode::BAD_REQUEST,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>InvalidRequest</Code>\
             <Message>requests specifying a customer-provided encryption key must be made over a secure connection</Message></Error>",
        );
        assert!(is_plaintext_ssec_refusal_response(&gateway_refusal));

        let aws_wording = response(
            StatusCode::BAD_REQUEST,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>InvalidRequest</Code>\
             <Message>Requests specifying Server Side Encryption with Customer provided keys must be made over a secure connection.</Message></Error>",
        );
        assert!(is_plaintext_ssec_refusal_response(&aws_wording));

        let other_400 = response(
            StatusCode::BAD_REQUEST,
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>InvalidRequest</Code><Message>other error</Message></Error>",
        );
        assert!(!is_plaintext_ssec_refusal_response(&other_400));

        let ok = response(StatusCode::NO_CONTENT, "");
        assert!(!is_plaintext_ssec_refusal_response(&ok));
    }
}

#[cfg(test)]
mod chunked_put_length_tests {
    use super::{is_missing_content_length_chunked_object_put, missing_content_length_response};
    use http::{Method, Request, StatusCode, Version, header};

    #[test]
    fn rejects_only_http1_chunked_object_puts_without_length_or_aws_chunked() {
        let req = Request::builder()
            .method(Method::PUT)
            .uri("/bucket/key")
            .version(Version::HTTP_11)
            .header(header::TRANSFER_ENCODING, "chunked")
            .body(())
            .unwrap();
        assert!(is_missing_content_length_chunked_object_put(&req));

        let with_len = Request::builder()
            .method(Method::PUT)
            .uri("/bucket/key")
            .version(Version::HTTP_11)
            .header(header::TRANSFER_ENCODING, "chunked")
            .header(header::CONTENT_LENGTH, "5")
            .body(())
            .unwrap();
        assert!(!is_missing_content_length_chunked_object_put(&with_len));

        let with_decoded = Request::builder()
            .method(Method::PUT)
            .uri("/bucket/key")
            .version(Version::HTTP_11)
            .header(header::TRANSFER_ENCODING, "chunked")
            .header("x-amz-decoded-content-length", "5")
            .body(())
            .unwrap();
        assert!(!is_missing_content_length_chunked_object_put(&with_decoded));

        let with_aws_chunked = Request::builder()
            .method(Method::PUT)
            .uri("/bucket/key")
            .version(Version::HTTP_11)
            .header(header::TRANSFER_ENCODING, "chunked")
            .header(header::CONTENT_ENCODING, "aws-chunked")
            .body(())
            .unwrap();
        assert!(!is_missing_content_length_chunked_object_put(&with_aws_chunked));

        let bucket_only = Request::builder()
            .method(Method::PUT)
            .uri("/bucket")
            .version(Version::HTTP_11)
            .header(header::TRANSFER_ENCODING, "chunked")
            .body(())
            .unwrap();
        assert!(!is_missing_content_length_chunked_object_put(&bucket_only));

        let h2 = Request::builder()
            .method(Method::PUT)
            .uri("/bucket/key")
            .version(Version::HTTP_2)
            .header(header::TRANSFER_ENCODING, "chunked")
            .body(())
            .unwrap();
        assert!(!is_missing_content_length_chunked_object_put(&h2));

        let resp = missing_content_length_response("req-411", false, true);
        assert_eq!(resp.status(), StatusCode::LENGTH_REQUIRED);
        assert_eq!(resp.headers().get(header::CONNECTION).and_then(|v| v.to_str().ok()), Some("close"));
    }
}

#[cfg(test)]
mod tests;
