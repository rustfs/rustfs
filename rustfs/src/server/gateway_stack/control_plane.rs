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

//! The control-plane host: every route the admin router claims, served on the gateway stack.
//!
//! Responsible for: [`assemble`], a gateway service that decides each claimed request, once its
//! signature is verified and before any of its body is read, by the admin router's own access rule
//! (`S3Router::admit`), and then answers it by the router's route table (`dispatch`). The legacy
//! claimed operation, STS form at `/`, and dialect extension and Object Lambda rows use the
//! legacy 1 MiB body limit. Signed v5 JSON reads use the per-operation bounds.
//! NOT responsible for: which requests reach it (`server/stack.rs`), any access decision or route
//! (the admin router), or the ten system reads `admin.rs` serves natively.
//! Upstream: `server/stack.rs`. Downstream: the gateway signature verifier and the admin router.

mod native_authority;
mod native_routes;
mod streams;

use self::streams::{ClientSpeedTest, ConsoleKv, ConsoleVectors, ObjectPart, PeerSpeedTest};

use super::{GatewayAssembly, GatewayAssemblyError, GatewayStack};
use crate::admin::operation::AdminResponse;
use crate::admin::router::{AdminOperation, S3Router, dispatch, dispatch_streamed_v5, object_lambda_target, serve_object_lambda};
use crate::app::RequestEnvelope;
use crate::module_switches::is_audit_module_enabled;
use crate::runtime_sources::ServerContextSlot;
use crate::server::gateway_handlers::handler_error;
use crate::storage_api::server::event::spawn_delivery;
use crate::storage_api::server::http::access::{DenialAuditor, ReqInfo, VerifiedSignature};
use bytes::Bytes;
use http::{HeaderMap, Method, Request, Uri};
use http_body::Body as _;
use pin_project_lite::pin_project;
use rustfs_audit::{
    AuditLogger,
    entity::{ApiDetailsBuilder, AuditEntryBuilder},
};
use rustfs_gateway::sig::SigService;
use rustfs_gateway::{
    Authorizer, AuthzRequest, BoxFuture, Decision, Handler, HandlerError, HandlerResult, InputAuthzRequest, InputDecisions,
    OWNED_RESPONSE_HEADERS, Operation, OperationFloor, Req, RequestContext as AuthzContext, RequestEvent, Resp,
    SigV4Authenticator,
};
use rustfs_gateway_adapter::{IamKeyLookup, RootSource};
use rustfs_gateway_core::codec::{CodecError, EncodedResponse, MetaView, OperationCodec, RequestBody, RequestBodyMode};
use rustfs_gateway_core::dialect::{
    ClaimedRoute, ClaimedRow, Dialect, DialectOverlay, FormRoute, OverlayRow, render_claimed_route,
};
use rustfs_gateway_core::op::{AuthRequirement, ResourceShape};
use rustfs_gateway_core::registry::{HandlerDeadlineClass, OperationSpec};
use rustfs_gateway_core::route::{FormClaim, ShadowingDecl};
use rustfs_gateway_core::{DerivedResourceError, NoDerived};
use rustfs_gateway_dialect_rustfs_admin::native::extensions::control_plane;
use rustfs_gateway_dialect_rustfs_admin::native::ops::get_v5_bucket_summaries as bucket_summaries;
use rustfs_gateway_dialect_rustfs_admin::native::ops::post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_check_keys as vector_keys;
use rustfs_gateway_dialect_rustfs_admin::native::ops::post_v5_vector_buckets_by_vector_bucket_indexes_by_index_vectors_query_by_key as vector_query;
use rustfs_gateway_dialect_rustfs_admin::native::ops::put_media_v5_uploads_by_upload as write_upload;
// Keep codec-only operations out of the grouped `ops::{...}` import: the pinned gateway
// admin-route inventory collector reads that group as the borrowed control-plane table.
use rustfs_gateway_dialect_rustfs_admin::ops::sts_form_post::StsFormPost;
use rustfs_gateway_dialect_rustfs_admin::ops::{
    check_replication::CheckReplication, get_replication_metrics::GetReplicationMetrics,
    get_replication_metrics_v2::GetReplicationMetricsV2, get_replication_reset_status::GetReplicationResetStatus,
    invoke_object_lambda::InvokeObjectLambda, listen_bucket_notification::ListenBucketNotification,
    listen_notification::ListenNotification, post_v3_speedtest_client_devnull::PostV3SpeedtestClientDevnull,
    reset_bucket_replication::ResetBucketReplication,
};
use rustfs_gateway_dialect_rustfs_admin::{
    AdminOperation as DialectAdminOperation, AdminResponse as WireResponse, CLAIMS, OVERLAY, TABLE_CATALOG_PREFIXES, admin,
};
use rustfs_gateway_stream::{ByteStream, PayloadCaps, PayloadRead, PayloadStream, StreamError, TrailingHeaders};
use rustfs_s3_types::{Body, EventName, s3_error};
use rustfs_utils::hash::EMPTY_STRING_SHA256_HASH;
use rustfs_utils::logging::MaskedAccessKey;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use crate::admin::handlers::storage_units::AuthorizedStorageUnitsUpdate;

type StorageUnitsUpdateSlot = Arc<OnceLock<Mutex<Option<AuthorizedStorageUnitsUpdate>>>>;

/// The router whose behaviour this host serves.
const ROUTER: &str = "https://github.com/rustfs/rustfs/blob/main/rustfs/src/admin/router.rs";

/// The one operation every admin, table-catalog and profiling request is routed to.
pub(super) const NAME: &str = "rustfs:ControlPlane";

/// Each claim exactly, with a trailing slash, and every descendant; every method.
static ROWS: &[ClaimedRow] = &[
    row("/rustfs/admin"),
    row("/rustfs/admin/"),
    row("/rustfs/admin/{*remainder}"),
    row("/minio/admin"),
    row("/minio/admin/"),
    row("/minio/admin/{*remainder}"),
    row("/_iceberg/v1"),
    row("/_iceberg/v1/"),
    row("/_iceberg/v1/{*remainder}"),
    row("/iceberg/v1"),
    row("/iceberg/v1/"),
    row("/iceberg/v1/{*remainder}"),
    row("/profile/cpu"),
    row("/profile/cpu/"),
    row("/profile/cpu/{*remainder}"),
    row("/profile/memory"),
    row("/profile/memory/"),
    row("/profile/memory/{*remainder}"),
];

const fn row(template: &'static str) -> ClaimedRow {
    ClaimedRow { template, selector: &[] }
}

const ROUTE: ClaimedRoute = ClaimedRoute {
    precedence: 65535,
    rows: ROWS,
    shadows: &[],
    bucket_param: None,
};

static SPEC: OperationSpec = OperationSpec::builder(NAME, 200, None)
    .handler_deadline_class(HandlerDeadlineClass::Standard)
    .required_params(&[])
    .auth(AuthRequirement::new(NAME, ResourceShape::Service))
    .build();

/// Header-signed, presigned or anonymous: the gateway verifies whatever signature is presented,
/// and `S3Router::admit` decides, exactly as on the legacy stack.
static FLOOR: OperationFloor =
    OperationFloor::builtin_presigned(NAME, SigService::S3).allow_anonymous_after_listing_in_the_posture_report();

/// Legacy RustFS's ceiling on a claimed route's body (`custom_route_max_body_size`, which RustFS
/// leaves at its 1 MiB default). The RustFS profile refuses a longer declared `Content-Length`
/// before the access rule; this host holds no more of an undeclared one either.
const CLAIMED_ROUTE_BODY_BYTES: u64 = 1024 * 1024;

/// Every claimed admin request, its body buffered up to [`CLAIMED_ROUTE_BODY_BYTES`]: a handler
/// that answers without reading its body must not leave the gateway a body it never finished.
#[derive(Debug)]
pub(super) struct ControlPlane;

impl Operation for ControlPlane {
    const NAME: &'static str = NAME;
    type Input = Bytes;
    type Output = WireResponse;
    type DerivedResources = NoDerived;
    fn derive_resources(_input: &Self::Input) -> Result<NoDerived, DerivedResourceError> {
        Ok(NoDerived)
    }
    fn seal_derived_input(_input: &mut Self::Input) {}
    fn spec() -> &'static OperationSpec {
        &SPEC
    }
    fn floor() -> &'static OperationFloor {
        &FLOOR
    }
}

impl OperationCodec for ControlPlane {
    const REQUEST_BODY: RequestBodyMode = RequestBodyMode::Full;
    fn decode(_request: &MetaView<'_>, body: RequestBody) -> Result<Bytes, CodecError> {
        admin::buffered(body)
    }
    fn encode(output: WireResponse, _request: &MetaView<'_>, status: u16) -> Result<EncodedResponse, CodecError> {
        admin::encode(output, status)
    }
}

/// The STS endpoint: a form `POST /`, on every host and whatever the query.
const STS_NAME: &str = "rustfs:StsForm";

static STS_CLAIM: FormClaim = FormClaim {
    path: "/",
    reason: "RustFS's admin router takes a form POST of / as its STS endpoint before its S3 path parser runs.",
    evidence: &[ROUTER],
};

const STS_ROUTE: FormRoute = FormRoute {
    precedence: 99,
    claim: &STS_CLAIM,
};

static STS_SPEC: OperationSpec = OperationSpec::builder(STS_NAME, 200, None)
    .handler_deadline_class(HandlerDeadlineClass::Standard)
    .required_params(&[])
    .auth(AuthRequirement::new(STS_NAME, ResourceShape::Service))
    .build();

/// As [`FLOOR`], for the STS signing service: the STS handler decides which actions need which
/// signature.
static STS_FLOOR: OperationFloor =
    OperationFloor::builtin_presigned(STS_NAME, SigService::Sts).allow_anonymous_after_listing_in_the_posture_report();

/// The STS form, its body buffered.
#[derive(Debug)]
pub(super) struct StsForm;

impl Operation for StsForm {
    const NAME: &'static str = STS_NAME;
    type Input = Bytes;
    type Output = WireResponse;
    type DerivedResources = NoDerived;
    fn derive_resources(_input: &Self::Input) -> Result<NoDerived, DerivedResourceError> {
        Ok(NoDerived)
    }
    fn seal_derived_input(_input: &mut Self::Input) {}
    fn spec() -> &'static OperationSpec {
        &STS_SPEC
    }
    fn floor() -> &'static OperationFloor {
        &STS_FLOOR
    }
}

impl OperationCodec for StsForm {
    const REQUEST_BODY: RequestBodyMode = RequestBodyMode::Full;
    fn decode(request: &MetaView<'_>, body: RequestBody) -> Result<Bytes, CodecError> {
        // Bind the action to the verified authentication location before dispatch (ADR-0044).
        StsFormPost::decode(request, body)
    }
    fn encode(output: WireResponse, _request: &MetaView<'_>, status: u16) -> Result<EncodedResponse, CodecError> {
        admin::encode(output, status)
    }
}

/// Operations with explicit handlers that this host admits after its router's access check.
const BORROWED: [&str; 9] = [
    PostV3SpeedtestClientDevnull::NAME,
    ResetBucketReplication::NAME,
    GetReplicationResetStatus::NAME,
    GetReplicationMetricsV2::NAME,
    GetReplicationMetrics::NAME,
    CheckReplication::NAME,
    InvokeObjectLambda::NAME,
    ListenNotification::NAME,
    ListenBucketNotification::NAME,
];

const SPEEDTEST_SHADOWS: &[ShadowingDecl] = &[ShadowingDecl {
    winner: PostV3SpeedtestClientDevnull::NAME,
    shadowed: NAME,
    reason: "The streamed client devnull speedtest precedes the buffered control-plane catch-all.",
    evidence: &[ROUTER],
}];

fn dialect() -> Result<Dialect, GatewayAssemblyError> {
    static ROWS: OnceLock<Vec<OverlayRow>> = OnceLock::new();
    static SELECTOR: OnceLock<String> = OnceLock::new();
    static ACTION: OnceLock<String> = OnceLock::new();
    static STS_SELECTOR: OnceLock<String> = OnceLock::new();
    static STS_ACTION: OnceLock<String> = OnceLock::new();
    static RECORD: OnceLock<DialectOverlay> = OnceLock::new();
    let mut rows = vec![OverlayRow {
        name: NAME,
        precedence: ROUTE.precedence,
        selector: SELECTOR.get_or_init(|| render_claimed_route(&ROUTE)),
        action: ACTION.get_or_init(|| SPEC.auth.map(|auth| auth.render()).unwrap_or_default()),
        resource: ResourceShape::Service,
        success_status: 200,
        anonymous: true,
        evidence: &[ROUTER],
    }];
    rows.push(OverlayRow {
        name: STS_NAME,
        precedence: STS_ROUTE.precedence,
        selector: STS_SELECTOR.get_or_init(|| STS_CLAIM.render()),
        action: STS_ACTION.get_or_init(|| STS_SPEC.auth.map(|auth| auth.render()).unwrap_or_default()),
        resource: ResourceShape::Service,
        success_status: 200,
        anonymous: true,
        evidence: &[ROUTER],
    });
    rows.push(
        OVERLAY
            .row(PostV3SpeedtestClientDevnull::NAME)
            .copied()
            .ok_or(GatewayAssemblyError::AdminOverlayMissing)?,
    );
    rows.extend([
        ClientSpeedTest::row(),
        PeerSpeedTest::row(),
        ObjectPart::row(),
        ConsoleKv::row(),
        ConsoleVectors::row(),
    ]);
    rows.extend_from_slice(control_plane::ROWS);
    native_routes::append_rows(&mut rows);
    let record = RECORD.get_or_init(|| DialectOverlay {
        name: "rustfs-control-plane",
        vendor: OVERLAY.vendor,
        claims: CLAIMS,
        operations: ROWS.get_or_init(|| rows),
    });
    let builder = Dialect::assemble(record)
        .declare_claimed::<ControlPlane>(ROUTE)
        .declare_claimed::<PostV3SpeedtestClientDevnull>(ClaimedRoute {
            precedence: PostV3SpeedtestClientDevnull::PRECEDENCE,
            rows: PostV3SpeedtestClientDevnull::rows(),
            shadows: SPEEDTEST_SHADOWS,
            bucket_param: PostV3SpeedtestClientDevnull::BUCKET,
        })
        .declare_form::<StsForm>(STS_ROUTE)
        .declare_claimed::<ClientSpeedTest>(ClientSpeedTest::ROUTE)
        .declare_claimed::<PeerSpeedTest>(PeerSpeedTest::ROUTE)
        .declare_claimed::<ObjectPart>(ObjectPart::ROUTE)
        .declare_claimed::<ConsoleKv>(ConsoleKv::ROUTE)
        .declare_claimed::<ConsoleVectors>(ConsoleVectors::ROUTE);
    let builder = control_plane::declare(builder);
    native_routes::declare(builder)
        .build()
        .map_err(GatewayAssemblyError::AdminDialect)
}

fn object_lambda_dialect() -> Result<Dialect, GatewayAssemblyError> {
    static ROWS: OnceLock<Vec<OverlayRow>> = OnceLock::new();
    static SELECTOR: OnceLock<String> = OnceLock::new();
    static ACTION: OnceLock<String> = OnceLock::new();
    static STS_SELECTOR: OnceLock<String> = OnceLock::new();
    static STS_ACTION: OnceLock<String> = OnceLock::new();
    static RECORD: OnceLock<DialectOverlay> = OnceLock::new();
    let mut rows = vec![OverlayRow {
        name: NAME,
        precedence: ROUTE.precedence,
        selector: SELECTOR.get_or_init(|| render_claimed_route(&ROUTE)),
        action: ACTION.get_or_init(|| SPEC.auth.map(|auth| auth.render()).unwrap_or_default()),
        resource: ResourceShape::Service,
        success_status: 200,
        anonymous: true,
        evidence: &[ROUTER],
    }];
    rows.push(OverlayRow {
        name: STS_NAME,
        precedence: STS_ROUTE.precedence,
        selector: STS_SELECTOR.get_or_init(|| STS_CLAIM.render()),
        action: STS_ACTION.get_or_init(|| STS_SPEC.auth.map(|auth| auth.render()).unwrap_or_default()),
        resource: ResourceShape::Service,
        success_status: 200,
        anonymous: true,
        evidence: &[ROUTER],
    });
    rows.push(
        OVERLAY
            .row(PostV3SpeedtestClientDevnull::NAME)
            .copied()
            .ok_or(GatewayAssemblyError::AdminOverlayMissing)?,
    );
    rows.extend([
        ClientSpeedTest::row(),
        PeerSpeedTest::row(),
        ObjectPart::row(),
        ConsoleKv::row(),
        ConsoleVectors::row(),
    ]);
    rows.extend_from_slice(control_plane::ROWS);
    let record = RECORD.get_or_init(|| DialectOverlay {
        name: "rustfs-control-plane-object-lambda",
        vendor: OVERLAY.vendor,
        claims: CLAIMS,
        operations: ROWS.get_or_init(|| rows),
    });
    let builder = Dialect::assemble(record)
        .declare_claimed::<ControlPlane>(ROUTE)
        .declare_claimed::<PostV3SpeedtestClientDevnull>(ClaimedRoute {
            precedence: PostV3SpeedtestClientDevnull::PRECEDENCE,
            rows: PostV3SpeedtestClientDevnull::rows(),
            shadows: SPEEDTEST_SHADOWS,
            bucket_param: PostV3SpeedtestClientDevnull::BUCKET,
        })
        .declare_form::<StsForm>(STS_ROUTE)
        .declare_claimed::<ClientSpeedTest>(ClientSpeedTest::ROUTE)
        .declare_claimed::<PeerSpeedTest>(PeerSpeedTest::ROUTE)
        .declare_claimed::<ObjectPart>(ObjectPart::ROUTE)
        .declare_claimed::<ConsoleKv>(ConsoleKv::ROUTE)
        .declare_claimed::<ConsoleVectors>(ConsoleVectors::ROUTE);
    control_plane::declare(builder)
        .build()
        .map_err(GatewayAssemblyError::AdminDialect)
}

fn assemble_object_lambda_fallback(
    assembly: &GatewayAssembly,
    iam: Arc<dyn IamKeyLookup>,
    root: Arc<dyn RootSource>,
    router: Arc<S3Router<AdminOperation>>,
    host: Arc<Host>,
) -> Result<rustfs_gateway::S3Service, GatewayAssemblyError> {
    let gate = Admission {
        router,
        server_ctx: Arc::clone(&assembly.server_ctx),
    };
    let authenticator = |authenticator: SigV4Authenticator| {
        authenticator
            .hand_caller_secret_to_handlers()
            .verify_paths_double_encoded_under(TABLE_CATALOG_PREFIXES)
    };
    let (builder, _settings) = GatewayStack::configured_builder(assembly, iam, root, gate, authenticator)?
        .config(super::service_config(assembly.body_read_timeout, CLAIMED_ROUTE_BODY_BYTES));
    builder
        .hand_caller_secret_to_every_operation_after_listing_in_the_posture_report()
        .dialect(&object_lambda_dialect()?)
        .register::<ControlPlane, _>(Arc::clone(&host))
        .register::<PostV3SpeedtestClientDevnull, _>(Arc::clone(&host))
        .register::<ClientSpeedTest, _>(Arc::clone(&host))
        .register::<PeerSpeedTest, _>(Arc::clone(&host))
        .register::<ObjectPart, _>(Arc::clone(&host))
        .register::<ConsoleKv, _>(Arc::clone(&host))
        .register::<ConsoleVectors, _>(Arc::clone(&host))
        .register::<StsForm, _>(Arc::clone(&host))
        .register::<ResetBucketReplication, _>(Arc::clone(&host))
        .register::<GetReplicationResetStatus, _>(Arc::clone(&host))
        .register::<GetReplicationMetricsV2, _>(Arc::clone(&host))
        .register::<GetReplicationMetrics, _>(Arc::clone(&host))
        .register::<CheckReplication, _>(Arc::clone(&host))
        .register::<InvokeObjectLambda, _>(Arc::clone(&host))
        .register::<ListenNotification, _>(Arc::clone(&host))
        .register::<ListenBucketNotification, _>(host)
        .build()
        .map_err(GatewayAssemblyError::Service)
}

pub(super) fn audit_bucket_mutation(event: &RequestEvent<'_>) {
    use rustfs_gateway_dialect_rustfs_admin::native::ops;
    let (operation, template) = match event.operation {
        Some(ops::patch_v5_buckets_by_bucket_quota::NAME) => {
            ("UpdateBucketQuota", ops::patch_v5_buckets_by_bucket_quota::ROWS[0].template)
        }
        Some(ops::post_v5_buckets_by_bucket_quota_clear::NAME) => {
            ("ClearBucketQuota", ops::post_v5_buckets_by_bucket_quota_clear::ROWS[0].template)
        }
        Some(ops::patch_v5_buckets_by_bucket_settings::NAME) => {
            ("UpdateBucketSettings", ops::patch_v5_buckets_by_bucket_settings::ROWS[0].template)
        }
        Some(ops::post_v5_buckets_by_bucket_settings_clear::NAME) => {
            ("ClearBucketSetting", ops::post_v5_buckets_by_bucket_settings_clear::ROWS[0].template)
        }
        _ => return,
    };
    if !is_audit_module_enabled() {
        return;
    }
    let Some(identity) = event.identity else {
        return;
    };
    let access_key = identity.access_key_id();
    let success = (200..300).contains(&event.status);
    let entry = || {
        let api = ApiDetailsBuilder::new()
            .name(operation)
            .status(if success { "success" } else { "failure" })
            .status_code(i32::from(event.status))
            .build();
        AuditEntryBuilder::new("1.0", EventName::AuditS3Operation, operation, api)
            .request_id(event.request_id.as_str())
            .req_path(template)
            .access_key(MaskedAccessKey(access_key).to_string())
            .build()
    };
    if (400..500).contains(&event.status) {
        DenialAuditor::global().audit_if_admitted(false, Some(access_key), || (None, entry()));
    } else {
        let entry = entry();
        spawn_delivery(async move { AuditLogger::log(entry).await });
    }
}

/// Assembles the host over `router`, the admin router the legacy stack mounts.
pub(super) fn assemble(
    assembly: GatewayAssembly,
    iam: Arc<dyn IamKeyLookup>,
    root: Arc<dyn RootSource>,
    router: Arc<S3Router<AdminOperation>>,
) -> Result<GatewayStack, GatewayAssemblyError> {
    let gate = Admission {
        router: Arc::clone(&router),
        server_ctx: Arc::clone(&assembly.server_ctx),
    };
    // Admin handlers read the caller's secret as the legacy stack hands it to every custom route:
    // the MinIO alias seals bodies with it and Object Lambda presigns its source URL with it.
    let authenticator = |authenticator: SigV4Authenticator| {
        authenticator
            .hand_caller_secret_to_handlers()
            .verify_paths_double_encoded_under(TABLE_CATALOG_PREFIXES)
    };
    let host = Arc::new(Host {
        router: Arc::clone(&router),
        server_ctx: Arc::clone(&assembly.server_ctx),
    });
    let (builder, _settings) =
        GatewayStack::configured_builder(&assembly, Arc::clone(&iam), Arc::clone(&root), gate, authenticator)?
            .config(super::service_config(assembly.body_read_timeout, CLAIMED_ROUTE_BODY_BYTES));
    let builder = native_routes::register(builder, &host);
    let service = builder
        .hand_caller_secret_to_every_operation_after_listing_in_the_posture_report()
        .dialect(&dialect()?)
        .register::<ControlPlane, _>(Arc::clone(&host))
        .register::<PostV3SpeedtestClientDevnull, _>(Arc::clone(&host))
        .register::<ClientSpeedTest, _>(Arc::clone(&host))
        .register::<PeerSpeedTest, _>(Arc::clone(&host))
        .register::<ObjectPart, _>(Arc::clone(&host))
        .register::<ConsoleKv, _>(Arc::clone(&host))
        .register::<ConsoleVectors, _>(Arc::clone(&host))
        .register::<StsForm, _>(Arc::clone(&host))
        .register::<ResetBucketReplication, _>(Arc::clone(&host))
        .register::<GetReplicationResetStatus, _>(Arc::clone(&host))
        .register::<GetReplicationMetricsV2, _>(Arc::clone(&host))
        .register::<GetReplicationMetrics, _>(Arc::clone(&host))
        .register::<CheckReplication, _>(Arc::clone(&host))
        .register::<InvokeObjectLambda, _>(Arc::clone(&host))
        .register::<ListenNotification, _>(Arc::clone(&host))
        .register::<ListenBucketNotification, _>(Arc::clone(&host))
        .build()
        .map_err(GatewayAssemblyError::Service)?;
    let object_lambda_fallback = assemble_object_lambda_fallback(&assembly, iam, root, router, host)?;
    Ok(GatewayStack {
        service,
        keystone_auth: assembly.keystone_auth,
        control_plane: true,
        object_lambda_fallback: Some(object_lambda_fallback),
    })
}

/// The head of a claimed request as the transport handed it over, which the access rule reads.
#[derive(Clone)]
pub(super) struct ClaimedHead {
    pub(super) method: Method,
    pub(super) uri: Uri,
    pub(super) headers: HeaderMap,
    /// Whether the request carried more than one `Authorization` line, which [`attach_head`]
    /// removed before the gateway read the request.
    pub(super) repeated_authorization: bool,
    // Only a storage-unit PUT has a one-use permit, issued before body decoding.
    storage_units_update: Option<StorageUnitsUpdateSlot>,
}

impl ClaimedHead {
    pub(super) fn record_storage_units_update(&self, permit: AuthorizedStorageUnitsUpdate) -> rustfs_s3_types::S3Result<()> {
        self.storage_units_update
            .as_deref()
            .ok_or_else(|| s3_error!(InternalError, "storage units admission was not attached"))?
            .set(Mutex::new(Some(permit)))
            .map_err(|_| s3_error!(InternalError, "storage units update was already admitted"))
    }

    pub(super) fn take_storage_units_update(&self) -> rustfs_s3_types::S3Result<AuthorizedStorageUnitsUpdate> {
        self.storage_units_update
            .as_deref()
            .and_then(OnceLock::get)
            .ok_or_else(|| s3_error!(AccessDenied, "storage units update was not admitted"))?
            .lock()
            .map_err(|_| s3_error!(InternalError, "storage units admission is unavailable"))?
            .take()
            .ok_or_else(|| s3_error!(AccessDenied, "storage units update was not admitted"))
    }
}

/// Attaches the head of `request` for the access rule, before the gateway reads anything.
///
/// Legacy RustFS reads a request with more than one `Authorization` line as presenting no
/// signature, so its access rule answers it as an anonymous one; the gateway refuses such a head
/// at the wire before any rule runs. The lines are removed, so the gateway reads the request as
/// anonymous, and [`Admission`] refuses it in every case: with the rule's own refusal of an
/// anonymous caller, or, where the rule would admit one, without serving it as anonymous.
pub(super) fn attach_head<B>(request: &mut Request<B>) {
    let repeated_authorization = request.headers().get_all(http::header::AUTHORIZATION).iter().nth(1).is_some();
    let head = ClaimedHead {
        method: request.method().clone(),
        uri: request.uri().clone(),
        headers: request.headers().clone(),
        repeated_authorization,
        storage_units_update: (request.method() == Method::PUT
            && matches!(request.uri().path(), "/rustfs/admin/v3/storage-units" | "/minio/admin/v3/storage-units"))
        .then(|| Arc::new(OnceLock::new())),
    };
    if repeated_authorization {
        request.headers_mut().remove(http::header::AUTHORIZATION);
    }
    request.extensions_mut().insert(head);
}

/// Whether `request`'s signature fixes its body at zero bytes although neither its head nor its
/// transport states a length: an HTTP/1 SigV4 header signature over the SHA-256 of the empty
/// payload, sent without `Content-Length`.
///
/// MinIO's admin client sends every body-less `PUT` and `POST` so, as a chunked transfer holding
/// only the terminal chunk; a site-replication peer bucket operation is one. The RustFS profile
/// refuses a signed buffered body whose length it cannot know before reading it, so
/// [`GatewayStack::call`] hands such a request over as a [`SignedEmptyBody`], whose length is known.
pub(super) fn signs_the_empty_payload_without_a_length<B: http_body::Body>(request: &Request<B>) -> bool {
    let headers = request.headers();
    if request.version() >= http::Version::HTTP_2
        || headers.contains_key(http::header::CONTENT_LENGTH)
        || request.body().size_hint().exact().is_some()
    {
        return false;
    }
    let header_signed = headers
        .get(http::header::AUTHORIZATION)
        .is_some_and(|authorization| authorization.as_bytes().starts_with(b"AWS4-HMAC-SHA256"));
    let mut digests = headers.get_all("x-amz-content-sha256").iter();
    header_signed
        && matches!(
            (digests.next(), digests.next()),
            (Some(digest), None) if digest.as_bytes() == EMPTY_STRING_SHA256_HASH.as_bytes()
        )
}

pin_project! {
    /// A request body that [`signs_the_empty_payload_without_a_length`] holds for: it reports the
    /// zero length the signature states, and fails on the first byte the transport carries beyond
    /// it, so no byte the signature does not cover reaches the gateway.
    pub(super) struct SignedEmptyBody<B> {
        #[pin]
        body: B,
    }
}

impl<B> SignedEmptyBody<B> {
    pub(super) fn new(body: B) -> Self {
        Self { body }
    }
}

impl<B> http_body::Body for SignedEmptyBody<B>
where
    B: http_body::Body,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Data = B::Data;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        use bytes::Buf as _;

        match std::task::ready!(self.project().body.poll_frame(cx)) {
            Some(Ok(frame)) if frame.data_ref().is_some_and(|data| data.has_remaining()) => Poll::Ready(Some(Err(
                "the request body holds bytes although its signature is over the empty payload".into(),
            ))),
            Some(Ok(frame)) => Poll::Ready(Some(Ok(frame))),
            Some(Err(error)) => Poll::Ready(Some(Err(error.into()))),
            None => Poll::Ready(None),
        }
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        http_body::SizeHint::with_exact(0)
    }
}

/// The host's authorizer: `S3Router::admit` decides every operation the host serves at the route
/// stage, before the body is read. A claimed request no row of this host takes — a console path
/// while the console is off, a health path while the probe is off — routes to an operation with no
/// handler here: a signed one is answered `501`, as the legacy route table answers it, and an
/// anonymous one is refused.
struct Admission {
    router: Arc<S3Router<AdminOperation>>,
    server_ctx: Arc<ServerContextSlot>,
}

/// Whether this host has a handler for `operation`.
fn served(operation: &str) -> bool {
    [
        NAME,
        STS_NAME,
        ClientSpeedTest::NAME,
        PeerSpeedTest::NAME,
        ObjectPart::NAME,
        ConsoleKv::NAME,
        ConsoleVectors::NAME,
    ]
    .contains(&operation)
        || BORROWED.contains(&operation)
        || native_routes::contains(operation)
}

/// The decision once the rule has admitted a request: a served operation, or any signed request,
/// goes on to its handler.
fn routed(request: &AuthzRequest<'_>) -> Decision {
    if served(request.operation) || request.identity.is_some() {
        Decision::Allow
    } else {
        Decision::Deny
    }
}

impl Admission {
    async fn route(&self, context: &AuthzContext<'_>, request: &AuthzRequest<'_>) -> Result<Decision, HandlerError> {
        if !served(request.operation) {
            return Ok(routed(request));
        }
        let head = context
            .server_extensions()
            .get::<ClaimedHead>()
            .ok_or_else(|| handler_error(s3_error!(InternalError, "the claimed request head was not attached")))?;
        super::compatibility::observe(context, Some(head.uri.path()));
        let signed = request.identity.is_some() && !head.repeated_authorization;
        self.router
            .admit(&head.method, &head.uri, &head.headers, signed)
            .map_err(handler_error)?;
        if head.repeated_authorization {
            return Ok(Decision::Deny);
        }
        if native_routes::contains(request.operation) {
            if request.operation
                == rustfs_gateway_dialect_rustfs_admin::native::ops::delete_v3_target_by_target_type_by_target_name::NAME
            {
                self.router
                    .validate_notification_target_params(&head.method, &head.uri)
                    .map_err(handler_error)?;
            }
            if let Err(error) = native_authority::authorize(context, request, head, &self.server_ctx).await {
                if request.operation == write_upload::NAME {
                    return Err(upload_handler_error(error));
                }
                if error.code() == &rustfs_s3_types::S3ErrorCode::AccessDenied {
                    return Ok(Decision::Deny);
                }
                return Err(handler_error(error));
            }
        }
        Ok(Decision::Allow)
    }
}

impl Authorizer for Admission {
    fn authorize_route<'a>(&'a self, context: &'a AuthzContext<'a>, request: &'a AuthzRequest<'a>) -> BoxFuture<'a, Decision> {
        Box::pin(async move { self.route(context, request).await.unwrap_or(Decision::Deny) })
    }

    fn authorize_route_result<'a>(
        &'a self,
        context: &'a AuthzContext<'a>,
        request: &'a AuthzRequest<'a>,
    ) -> BoxFuture<'a, Result<Decision, HandlerError>> {
        Box::pin(self.route(context, request))
    }

    fn authorize_input<'a>(
        &'a self,
        _context: &'a AuthzContext<'a>,
        request: &'a InputAuthzRequest<'a>,
    ) -> BoxFuture<'a, InputDecisions> {
        let stage = routed(request.route());
        let decisions = request.decide_all(stage, |_| stage);
        Box::pin(async move { decisions })
    }
}

/// The admin router behind every operation of the host, and the server its requests run on.
struct Host {
    router: Arc<S3Router<AdminOperation>>,
    server_ctx: Arc<ServerContextSlot>,
}

/// The request body an operation's codec decoded, as the admin handlers read it.
trait AdminBody {
    fn into_admin_body(self) -> Body;
}

impl AdminBody for () {
    fn into_admin_body(self) -> Body {
        Body::empty()
    }
}

impl AdminBody for Bytes {
    fn into_admin_body(self) -> Body {
        Body::from(self)
    }
}

impl AdminBody for ByteStream {
    fn into_admin_body(self) -> Body {
        Body::from_stream(crate::app::object::BodyChunks::with_trailers(self.into_body(), None).0)
    }
}

impl<O> Handler<O> for Host
where
    O: Operation<Output = WireResponse>,
    O::Input: AdminBody,
{
    async fn call(&self, request: Req<O>) -> HandlerResult<O> {
        let router = &self.router;
        // Native vector admission needs the gateway's signature evidence for
        // index reads, bucket discovery and Console vector operations.
        let signature = if matches!(
            O::NAME,
            vector_keys::NAME | vector_query::NAME | bucket_summaries::NAME | ConsoleVectors::NAME
        ) {
            super::super::gateway_handlers::verified_signature(request.context())
        } else {
            VerifiedSignature::default()
        };
        let mut envelope =
            RequestEnvelope::from_gateway(request.context(), &self.server_ctx, signature).map_err(handler_error)?;
        if let Some(info) = request.context().transport_extensions().get::<ReqInfo>() {
            envelope.install_req_info(info.clone());
        }
        if O::NAME == rustfs_gateway_dialect_rustfs_admin::native::ops::put_v3_storage_units::NAME {
            let head = request
                .context()
                .transport_extensions()
                .get::<ClaimedHead>()
                .ok_or_else(|| handler_error(s3_error!(InternalError, "storage units request head is unavailable")))?;
            let update = head.take_storage_units_update().map_err(handler_error)?;
            let response = update
                .apply(request.into_input().into_admin_body(), envelope.headers().get("x-request-id"))
                .await
                .map_err(handler_error)?;
            return respond(response, false);
        }
        // `Admission` ran `S3Router::admit` on this request before its body was read.
        let body = request.into_input().into_admin_body();
        // These JSON operations can exceed the generic 1 MiB control-plane
        // limit. Finish the signed stream before dispatch so even a rejected
        // command receives the normal management error envelope.
        let body = match O::NAME {
            ConsoleVectors::NAME | ConsoleKv::NAME => {
                let limit = if O::NAME == ConsoleVectors::NAME {
                    crate::vector::protocol::MAX_REQUEST_BODY_BYTES
                } else {
                    crate::admin::handlers::CONSOLE_KV_BODY_LIMIT
                };
                let mut stream = body;
                let bytes = stream
                    .store_all_limited(limit)
                    .await
                    .map_err(|_| upload_handler_error(s3_error!(InvalidRequest)))?;
                Body::from(bytes)
            }
            _ => body,
        };
        if matches!(
            O::NAME,
            write_upload::NAME | ClientSpeedTest::NAME | PeerSpeedTest::NAME | ObjectPart::NAME
        ) {
            let response = dispatch_streamed_v5(router, envelope, body)
                .await
                .map_err(upload_handler_error)?;
            return respond(response, false);
        }
        let object_lambda = object_lambda_target(envelope.method(), envelope.uri());
        let protect_lambda = router.console_enabled() && object_lambda.is_some();
        let response = match object_lambda {
            Some((bucket, object)) => serve_object_lambda(envelope, &bucket, &object).await,
            None => dispatch(router, envelope, body).await,
        }
        .map_err(handler_error)?;
        respond(response, protect_lambda)
    }
}

fn upload_handler_error(error: rustfs_s3_types::S3Error) -> HandlerError {
    handler_error(crate::admin::handlers::admin_v5::pre_body_permission_error(error)).with_partial_body_refusal()
}

/// The handler's answer as the gateway writes it: its status, its headers except those the
/// gateway frames itself, and its body streamed with the length it declared.
fn respond<O: Operation<Output = WireResponse>>(response: AdminResponse, protect_lambda: bool) -> HandlerResult<O> {
    // Set-Cookie is reserved on the generic extra-header channel. Only the OIDC
    // handlers can supply it through the admin response encoder.
    let state_cookie = response
        .oidc_state_cookie()
        .map(|value| value.to_str().map(str::to_owned))
        .transpose()
        .map_err(|_| handler_error(s3_error!(InternalError, "invalid OIDC state cookie")))?;
    let (status, mut headers, body) = response.into_parts();
    if protect_lambda {
        // Filter the upstream headers before the gateway adds its own transport and CORS headers.
        crate::server::console_response::protect_lambda(status, &mut headers);
    }
    let declared = headers
        .get(http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    for name in OWNED_RESPONSE_HEADERS {
        headers.remove(*name);
    }
    let remaining = body.size_hint().exact().or(declared);
    let stream = ByteStream::new(Box::pin(AdminPayload { body, remaining }))
        .map_err(|_| handler_error(s3_error!(InternalError, "failed to stream admin response")))?;
    let mut output = WireResponse::stream("", stream);
    if let Some(cookie) = state_cookie {
        output = output.with_header("set-cookie", cookie);
    }
    Ok(Resp::with_status(output, status.as_u16()).with_extra_headers(headers))
}

/// An admin response body read as the gateway's payload.
struct AdminPayload {
    body: Body,
    remaining: Option<u64>,
}

impl PayloadStream for AdminPayload {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>> {
        loop {
            match Pin::new(&mut self.body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    return Poll::Ready(Ok(PayloadRead::Eof {
                        trailers: TrailingHeaders::empty(),
                    }));
                }
                Poll::Ready(Some(Err(error))) => return Poll::Ready(Err(StreamError::upstream(error))),
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(bytes) if !bytes.is_empty() => {
                        let read = bytes.len() as u64;
                        self.remaining = self.remaining.map(|remaining| remaining.saturating_sub(read));
                        return Poll::Ready(Ok(PayloadRead::Chunk(bytes)));
                    }
                    _ => {}
                },
            }
        }
    }

    fn caps(&self) -> PayloadCaps {
        match self.remaining {
            Some(_) => PayloadCaps::PUSH | PayloadCaps::KNOWN_LENGTH,
            None => PayloadCaps::PUSH,
        }
    }

    fn len_hint(&self) -> Option<u64> {
        self.remaining
    }
}
