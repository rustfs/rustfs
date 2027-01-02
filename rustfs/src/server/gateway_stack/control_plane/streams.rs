// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Streaming admin operations must precede the buffered control-plane route.
//! Each handler owns authorization and bounded consumption of the live stream.

use super::*;
use rustfs_gateway_core::route::Predicate;

macro_rules! streamed_admin {
    ($operation:ident, $name:literal, $method:ident, $path:literal, $action:literal, $status:literal, $precedence:literal) => {
        #[derive(Debug)]
        pub(super) struct $operation;

        impl $operation {
            pub(super) const ROUTE: ClaimedRoute = ClaimedRoute {
                precedence: $precedence,
                rows: &[ClaimedRow {
                    template: $path,
                    selector: &[Predicate::Method(Method::$method)],
                }],
                shadows: &[ShadowingDecl {
                    winner: Self::NAME,
                    shadowed: NAME,
                    reason: "This operation must receive a live stream ahead of the buffered control-plane route.",
                    evidence: &[ROUTER],
                }],
                bucket_param: None,
            };

            pub(super) fn row() -> OverlayRow {
                static SELECTOR: OnceLock<String> = OnceLock::new();
                static ACTION: OnceLock<String> = OnceLock::new();
                OverlayRow {
                    name: Self::NAME,
                    precedence: Self::ROUTE.precedence,
                    selector: SELECTOR.get_or_init(|| render_claimed_route(&Self::ROUTE)),
                    action: ACTION.get_or_init(|| Self::spec().auth.map(|auth| auth.render()).unwrap_or_default()),
                    resource: ResourceShape::Service,
                    success_status: $status,
                    anonymous: false,
                    evidence: &[ROUTER],
                }
            }
        }

        impl Operation for $operation {
            const NAME: &'static str = $name;
            type Input = ByteStream;
            type Output = WireResponse;
            type DerivedResources = NoDerived;

            fn derive_resources(_input: &Self::Input) -> Result<NoDerived, DerivedResourceError> {
                Ok(NoDerived)
            }

            fn seal_derived_input(_input: &mut Self::Input) {}

            fn spec() -> &'static OperationSpec {
                static SPEC: OperationSpec = OperationSpec::builder($name, $status, None)
                    .handler_deadline_class(HandlerDeadlineClass::Standard)
                    .required_params(&[])
                    .auth(AuthRequirement::new($action, ResourceShape::Service))
                    .build();
                &SPEC
            }

            fn floor() -> &'static OperationFloor {
                static FLOOR: OperationFloor = admin::floor($name);
                &FLOOR
            }
        }

        impl OperationCodec for $operation {
            const REQUEST_BODY: RequestBodyMode = RequestBodyMode::Streaming;

            fn decode(_request: &MetaView<'_>, body: RequestBody) -> Result<ByteStream, CodecError> {
                admin::streamed(body)
            }

            fn encode(output: WireResponse, _request: &MetaView<'_>, status: u16) -> Result<EncodedResponse, CodecError> {
                admin::encode(output, status)
            }
        }
    };
}

streamed_admin!(
    ClientSpeedTest,
    "rustfs:ClientSpeedTest",
    POST,
    "/rustfs/admin/media/v5/speedTest",
    "admin:OBDInfo",
    200,
    65533
);
streamed_admin!(
    PeerSpeedTest,
    "rustfs:PeerSpeedTest",
    POST,
    "/rustfs/admin/peer/v5/siteReplication/speedTest",
    "admin:SiteReplicationOperation",
    204,
    65534
);

streamed_admin!(
    ObjectPart,
    "rustfs:WriteObjectUploadPart",
    PUT,
    "/rustfs/admin/media/objectUploads/{upload}/parts/{part_number}",
    "s3:PutObject",
    200,
    65532
);

// Only the two signed JSON adapters need the larger, operation-specific
// bounds. The catch-all control plane and ordinary admin JSON stay at 1 MiB.
streamed_admin!(
    ConsoleKv,
    "rustfs:ConsoleKv",
    POST,
    "/rustfs/admin/consoleKv/{bucket}",
    "rustfs:ConsoleKv",
    200,
    65530
);
streamed_admin!(
    ConsoleVectors,
    "rustfs:ConsoleVectors",
    POST,
    "/rustfs/admin/consoleVectors/{operation}",
    "rustfs:ConsoleVectors",
    200,
    65531
);
