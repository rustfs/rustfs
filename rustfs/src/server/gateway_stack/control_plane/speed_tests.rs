// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Only the two POST bodies are byte streams. The admin handlers still own
//! permission checks, concurrency limits and measurement of the received bytes.

use super::*;
use rustfs_gateway_core::route::Predicate;

macro_rules! speed_test {
    ($operation:ident, $name:literal, $path:literal, $action:literal, $status:literal, $precedence:literal) => {
        #[derive(Debug)]
        pub(super) struct $operation;

        impl $operation {
            pub(super) const ROUTE: ClaimedRoute = ClaimedRoute {
                precedence: $precedence,
                rows: &[ClaimedRow {
                    template: $path,
                    selector: &[Predicate::Method(Method::POST)],
                }],
                shadows: &[ShadowingDecl {
                    winner: Self::NAME,
                    shadowed: NAME,
                    reason: "The speed test must receive a live stream ahead of the buffered control-plane route.",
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

speed_test!(
    ClientSpeedTest,
    "rustfs:ClientSpeedTest",
    "/rustfs/admin/media/v5/speedTest",
    "admin:OBDInfo",
    200,
    65533
);
speed_test!(
    PeerSpeedTest,
    "rustfs:PeerSpeedTest",
    "/rustfs/admin/peer/v5/siteReplication/speedTest",
    "admin:SiteReplicationOperation",
    204,
    65534
);
