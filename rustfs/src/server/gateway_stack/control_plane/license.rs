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

//! RustFS-owned operations in the host's admin dialect. Both require header
//! SigV4 and service-scoped IAM authorization before buffering the body.

use super::{NAME, ROUTER};
use bytes::Bytes;
use http::Method;
use rustfs_gateway::{Operation, OperationFloor};
use rustfs_gateway_core::codec::{CodecError, EncodedResponse, MetaView, OperationCodec, RequestBody, RequestBodyMode};
use rustfs_gateway_core::dialect::{ClaimedRoute, ClaimedRow, OverlayRow, render_claimed_route};
use rustfs_gateway_core::op::{AuthRequirement, ResourceShape};
use rustfs_gateway_core::registry::OperationSpec;
use rustfs_gateway_core::route::{Predicate, ShadowingDecl};
use rustfs_gateway_core::{DerivedResourceError, NoDerived};
use rustfs_gateway_dialect_rustfs_admin::{AdminResponse, admin};
use std::sync::OnceLock;

pub(super) const GET: &str = "rustfs:GetV3License";
pub(super) const PUT: &str = "rustfs:PutV3License";

#[derive(Debug)]
pub(super) struct License<const INSTALL: bool>;

impl<const INSTALL: bool> License<INSTALL> {
    const ACTION: &'static str = if INSTALL { "admin:ConfigUpdate" } else { "admin:ServerInfo" };
    const AUTH: AuthRequirement = AuthRequirement::new(Self::ACTION, ResourceShape::Service);
    const METHOD: &'static [Predicate] = if INSTALL {
        &[Predicate::Method(Method::PUT)]
    } else {
        &[Predicate::Method(Method::GET)]
    };
    pub(super) const ROUTE: ClaimedRoute = ClaimedRoute {
        precedence: if INSTALL { 61001 } else { 61000 },
        rows: &[
            ClaimedRow {
                template: "/rustfs/admin/v3/license",
                selector: Self::METHOD,
            },
            ClaimedRow {
                template: "/minio/admin/v3/license",
                selector: Self::METHOD,
            },
        ],
        shadows: &[ShadowingDecl {
            winner: Self::NAME,
            shadowed: NAME,
            reason: "Authorize server license operations before reading the request body.",
            evidence: &[ROUTER],
        }],
        bucket_param: None,
    };

    pub(super) fn overlay() -> OverlayRow {
        static SHOW: OnceLock<String> = OnceLock::new();
        static IMPORT: OnceLock<String> = OnceLock::new();
        let selector = if INSTALL { &IMPORT } else { &SHOW };
        OverlayRow {
            name: Self::NAME,
            precedence: Self::ROUTE.precedence,
            selector: selector.get_or_init(|| render_claimed_route(&Self::ROUTE)),
            action: Self::ACTION,
            resource: ResourceShape::Service,
            success_status: 200,
            anonymous: false,
            evidence: &[ROUTER],
        }
    }
}

impl<const INSTALL: bool> Operation for License<INSTALL> {
    const NAME: &'static str = if INSTALL { PUT } else { GET };
    type Input = Bytes;
    type Output = AdminResponse;
    type DerivedResources = NoDerived;

    fn derive_resources(_: &Bytes) -> Result<NoDerived, DerivedResourceError> {
        Ok(NoDerived)
    }
    fn seal_derived_input(_: &mut Bytes) {}
    fn spec() -> &'static OperationSpec {
        const { &admin::spec(Self::NAME, Self::AUTH, false) }
    }
    fn floor() -> &'static OperationFloor {
        const { &admin::floor(Self::NAME) }
    }
}

impl<const INSTALL: bool> OperationCodec for License<INSTALL> {
    const REQUEST_BODY: RequestBodyMode = RequestBodyMode::Full;
    fn decode(_: &MetaView<'_>, body: RequestBody) -> Result<Bytes, CodecError> {
        admin::buffered(body)
    }
    fn encode(output: AdminResponse, _: &MetaView<'_>, status: u16) -> Result<EncodedResponse, CodecError> {
        admin::encode(output, status)
    }
}
