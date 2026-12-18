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

//! RustFS configuration-only DELETE operations for bucket notifications and access logging.

use super::{GatewayBackend, Served, access::authorize_bucket_config_mutation};
use crate::app::{RequestEnvelope, bucket_usecase::DefaultBucketUsecase};
use crate::runtime_sources::AppContext;
use rustfs_gateway::{Operation, OperationFloor, Req, Resp, ServiceBuilder};
use rustfs_gateway_core::codec::{CodecError, EncodedResponse, MetaView, OperationCodec, RequestBody, RequestBodyMode};
use rustfs_gateway_core::dialect::{Dialect, DialectError, DialectOverlay, DialectRoute, OverlayRow};
use rustfs_gateway_core::op::{AuthRequirement, ResourceShape};
use rustfs_gateway_core::registry::{HandlerDeadlineClass, OperationSpec};
use rustfs_gateway_core::route::{Predicate, ShadowingDecl, TargetKind};
use rustfs_gateway_core::{DerivedResourceError, NoDerived};
use rustfs_gateway_dialect_rustfs_admin::admin::presigned_floor;
use rustfs_gateway_types::BucketName;
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::S3Result;
use std::sync::Arc;

const ISSUE: &str = "https://github.com/rustfs/backlog/issues/3424";

macro_rules! config_delete {
    ($type:ident, $subresource:literal, $other:literal, $precedence:literal, $action:ident, $iam:literal, $execute:ident) => {
        config_delete!(@define $type, $subresource, $precedence, $action, $iam, $execute;
            $other, "accelerate", "analytics", "cors", "encryption", "intelligent-tiering", "inventory",
            "lifecycle", "metadataConfiguration", "metadataTable", "metrics", "ownershipControls",
            "policy", "publicAccessBlock", "replication", "requestPayment", "tagging", "website"
        );
    };
    (@define $type:ident, $subresource:literal, $precedence:literal, $action:ident, $iam:literal, $execute:ident;
        $($excluded:literal),+ $(,)?) => {
        pub(crate) struct $type;

        impl $type {
            const AUTH: AuthRequirement = AuthRequirement::new($iam, ResourceShape::Bucket);
            const ROUTE: DialectRoute = DialectRoute {
                precedence: $precedence,
                path_shape: "/{Bucket}",
                selector: &[
                    Predicate::Method(http::Method::DELETE),
                    Predicate::Target(TargetKind::Bucket),
                    Predicate::QueryPresent($subresource),
                    $(Predicate::QueryAbsent($excluded),)+
                ],
                shadows: &[ShadowingDecl {
                    winner: Self::NAME,
                    shadowed: "DeleteBucket",
                    reason: "A bucket configuration DELETE must select the configuration instead of the bucket.",
                    evidence: &[ISSUE],
                }],
            };
            const OVERLAY: OverlayRow = OverlayRow {
                name: Self::NAME,
                precedence: $precedence,
                selector: concat!(
                    "Method(DELETE) ∧ Target(Bucket) ∧ QueryPresent(\"", $subresource, "\")"
                    $(, " ∧ QueryAbsent(\"", $excluded, "\")")+
                ),
                action: $iam,
                resource: ResourceShape::Bucket,
                success_status: 204,
                anonymous: false,
                evidence: &[ISSUE],
            };
        }

        impl Operation for $type {
            const NAME: &'static str = concat!("rustfs:", stringify!($type));

            type Input = BucketName;
            type Output = ();
            type DerivedResources = NoDerived;

            fn derive_resources(_input: &Self::Input) -> Result<Self::DerivedResources, DerivedResourceError> {
                Ok(NoDerived)
            }

            fn seal_derived_input(_input: &mut Self::Input) {}

            fn spec() -> &'static OperationSpec {
                static SPEC: OperationSpec = OperationSpec::builder($type::NAME, 204, None)
                    .handler_deadline_class(HandlerDeadlineClass::Standard)
                    .auth($type::AUTH)
                    .build();
                &SPEC
            }

            fn floor() -> &'static OperationFloor {
                static FLOOR: OperationFloor = presigned_floor($type::NAME);
                &FLOOR
            }
        }

        impl OperationCodec for $type {
            const REQUEST_BODY: RequestBodyMode = RequestBodyMode::None;

            fn decode(request: &MetaView<'_>, _body: RequestBody) -> Result<Self::Input, CodecError> {
                request.bucket().cloned().ok_or_else(|| CodecError::invalid_request("A bucket is required"))
            }

            fn encode(_: Self::Output, _: &MetaView<'_>, status: u16) -> Result<EncodedResponse, CodecError> {
                Ok(EncodedResponse::of(status))
            }
        }

        impl Served for $type {
            const METRIC: S3Operation = S3Operation::$type;

            fn authorize<'a>(
                envelope: &'a mut RequestEnvelope,
                request: &'a Req<Self>,
            ) -> futures::future::BoxFuture<'a, S3Result<()>> {
                Box::pin(async move {
                    authorize_bucket_config_mutation(envelope, request.input().as_str(), Action::S3Action(S3Action::$action))
                        .await
                })
            }

            fn execute(
                context: Option<Arc<AppContext>>,
                envelope: RequestEnvelope,
                request: Req<Self>,
            ) -> futures::future::BoxFuture<'static, S3Result<Resp<Self>>> {
                Box::pin(async move {
                    DefaultBucketUsecase::with_context(context).$execute(envelope, request.input().as_str()).await?;
                    Ok(Resp::new(()))
                })
            }
        }
    };
}

config_delete!(
    DeleteBucketNotificationConfiguration,
    "notification",
    "logging",
    718,
    PutBucketNotificationAction,
    "s3:PutBucketNotification",
    execute_delete_bucket_notification_configuration
);
config_delete!(
    DeleteBucketLogging,
    "logging",
    "notification",
    719,
    PutBucketLoggingAction,
    "s3:PutBucketLogging",
    execute_delete_bucket_logging
);

pub(crate) const NAMES: [&str; 2] = [DeleteBucketNotificationConfiguration::NAME, DeleteBucketLogging::NAME];

pub(crate) fn register(builder: ServiceBuilder, backend: &Arc<GatewayBackend>) -> ServiceBuilder {
    builder
        .register::<DeleteBucketNotificationConfiguration, _>(Arc::clone(backend))
        .register::<DeleteBucketLogging, _>(Arc::clone(backend))
}

pub(crate) fn dialect() -> Result<Dialect, Vec<DialectError>> {
    static OVERLAY: DialectOverlay = DialectOverlay {
        name: "rustfs-bucket-configuration-deletes",
        vendor: "rustfs",
        operations: &[DeleteBucketNotificationConfiguration::OVERLAY, DeleteBucketLogging::OVERLAY],
        claims: &[],
    };

    Dialect::assemble(&OVERLAY)
        .declare::<DeleteBucketNotificationConfiguration>(DeleteBucketNotificationConfiguration::ROUTE)
        .declare::<DeleteBucketLogging>(DeleteBucketLogging::ROUTE)
        .build()
}
