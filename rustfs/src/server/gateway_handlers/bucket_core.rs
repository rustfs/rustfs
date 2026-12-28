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

//! The gateway operations of migration batch A4 (rustfs/backlog#2765): bucket create, delete,
//! head and location, website, accelerate, logging and request payment; and ListBuckets.

use super::{
    OpRow, Served,
    access::authorize_bucket_config_mutation,
    listing_multipart::{EXPECTED_DEPLOYMENT_ID, listing_deployment_headers},
    row,
};
use crate::app::bucket_usecase::{DefaultBucketUsecase, requested_location_constraint};
use crate::app::{RequestEnvelope, dto_values};
use crate::runtime_sources::AppContext;
use crate::storage_api::server::http::access::access_owned::bucket_core::{authorize_create_bucket, authorize_delete_bucket};
use crate::storage_api::server::http::access::authorize_bucket_request;
use futures::future::BoxFuture;
use rustfs_gateway::sig::SigV4Authorization;
use rustfs_gateway::{Req, Resp, dto, validate_accelerate, validate_request_payment};
use rustfs_gateway_types::persistence::{
    parse_accelerate, parse_bucket_logging_dto, parse_request_payment, parse_website, parse_website_dto,
    serialize_accelerate_dto, serialize_bucket_logging_dto, serialize_request_payment_dto, serialize_website_dto,
};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::{S3Result, s3_error};
use std::sync::Arc;

pub(super) const ROWS: &[OpRow] = &[
    row::<dto::ListBuckets>(),
    row::<dto::HeadBucket>(),
    row::<dto::CreateBucket>(),
    row::<dto::DeleteBucket>(),
    row::<dto::GetBucketLocation>(),
    row::<dto::GetBucketAccelerateConfiguration>(),
    row::<dto::GetBucketRequestPayment>(),
    row::<dto::GetBucketWebsite>(),
    row::<dto::GetBucketLogging>(),
    row::<dto::PutBucketLogging>(),
    row::<dto::PutBucketAccelerateConfiguration>(),
    row::<dto::PutBucketRequestPayment>(),
    row::<dto::PutBucketWebsite>(),
    row::<dto::DeleteBucketWebsite>(),
];

impl Served for dto::ListBuckets {
    const METRIC: S3Operation = S3Operation::ListBuckets;

    /// The use case still decides per caller which buckets it sees.
    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            if request.context().express_endpoint().is_some() {
                return Err(s3_error!(
                    InvalidRequest,
                    "ListBuckets is not supported on S3 Express One Zone endpoints; use ListDirectoryBuckets"
                ));
            }
            require_signed_list_buckets_deployment(envelope)
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            // The decoder fills an omitted `max-buckets` with its wire default, so an
            // unparameterized listing would otherwise look paginated. Only a parameter
            // present on the wire may select the parameterized listing shape.
            let max_buckets_requested = max_buckets_was_requested(request.context().raw_query());
            let mut input = request.into_input();
            if !max_buckets_requested {
                input.max_buckets = None;
            }
            // Keep the identity verdict behind the existing ListBuckets IAM decision.
            let deployment_headers = listing_deployment_headers(envelope.headers(), || {
                context.as_ref().and_then(|context| context.deployment_id().get())
            });
            let output = DefaultBucketUsecase::with_context(context)
                .execute_list_buckets(envelope, input)
                .await?;
            Ok(Resp::new(output).with_extra_headers(deployment_headers?))
        })
    }
}

fn require_signed_list_buckets_deployment(envelope: &RequestEnvelope) -> S3Result<()> {
    let headers = envelope.headers();
    if !headers.contains_key(EXPECTED_DEPLOYMENT_ID) {
        return Ok(());
    }
    let covered = envelope.verified_sigv4().is_some()
        && envelope.verified_presigned().is_none()
        && headers
            .get(http::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| SigV4Authorization::parse(value).ok())
            .is_some_and(|auth| auth.signed_headers().split(';').any(|name| name == EXPECTED_DEPLOYMENT_ID));
    if !covered {
        return Err(s3_error!(AccessDenied, "expected deployment ID requires a signed SigV4 header"));
    }
    Ok(())
}

/// Whether the request carried `max-buckets` on the wire.
///
/// The gateway decoder applies the wire default (`10000`) to an omitted parameter,
/// which is indistinguishable from a client explicitly asking for the maximum. The
/// raw query is the only place the two can be told apart.
fn max_buckets_was_requested(raw_query: &str) -> bool {
    url::form_urlencoded::parse(raw_query.as_bytes()).any(|(name, _)| name == "max-buckets")
}

impl Served for dto::HeadBucket {
    const METRIC: S3Operation = S3Operation::HeadBucket;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::ListBucketAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            if let Some(target) = super::resolve_directory_target(context.as_deref(), input.bucket.as_str()).await? {
                return super::s3_express::execute_head_bucket(context.as_deref(), &target).await;
            }
            let output = DefaultBucketUsecase::with_context(context).execute_head_bucket(input).await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::CreateBucket {
    const METRIC: S3Operation = S3Operation::CreateBucket;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let input = request.input();
            if super::s3_express::is_directory_create_request(input) {
                return super::s3_express::authorize_create_directory_bucket(envelope, input).await;
            }
            let location_constraint = requested_location_constraint(input).map(str::to_owned);
            let object_lock_enabled = input.object_lock_enabled_for_bucket.is_some_and(|enabled| enabled);
            authorize_create_bucket(envelope, input.bucket.as_str(), location_constraint, object_lock_enabled).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let express_ep = request.context().express_endpoint().cloned();
            let input = request.into_input();
            if super::s3_express::is_directory_create_request(&input) {
                return super::s3_express::execute_create_directory_bucket(context.as_deref(), express_ep.as_ref(), input).await;
            }
            if express_ep.is_some() {
                return Err(s3_error!(
                    InvalidRequest,
                    "CreateBucket on an S3 Express endpoint requires a Directory BucketConfiguration"
                ));
            }
            if super::ExpressUsecase::is_directory_bucket(context.as_deref(), input.bucket.as_str())
                .await
                .map_err(super::express_err_to_s3_error)?
            {
                return Err(s3_error!(
                    BucketAlreadyExists,
                    "Bucket name is already owned by an active S3 Express directory bucket"
                ));
            }
            if rustfs_s3express::naming::has_reserved_directory_suffix(input.bucket.as_str()) {
                return Err(s3_error!(
                    InvalidBucketName,
                    "General-purpose bucket names cannot end with reserved S3 Express suffixes '--x-s3' or '--xa-s3'"
                ));
            }
            let served_in_default_region = context.as_ref().is_some_and(|context| {
                context
                    .region()
                    .get()
                    .is_none_or(|region| region.as_str() == rustfs_config::RUSTFS_REGION)
            });
            // RustFS also accepts historical names and additional location constraints.
            // Only ordinary buckets in us-east-1 have a documented path-only Location.
            let location = (served_in_default_region
                && requested_location_constraint(&input).is_none()
                && rustfs_gateway_types::validate_bucket_name(input.bucket.as_str()).is_ok())
            .then(|| format!("/{}", input.bucket.as_str()));
            let mut output = DefaultBucketUsecase::with_context(context)
                .execute_create_bucket(envelope, input)
                .await?;
            output.location = output.location.or(location);
            Ok(Resp::new(output))
        })
    }
}

/// Returns `true` when `key` is a transport, SDK routing, or presigned-auth query parameter
/// permitted on an ordinary `DeleteBucket` request.
fn is_allowed_delete_bucket_query_param(key: &str) -> bool {
    key == "x-id"
        || key.eq_ignore_ascii_case("X-Amz-Algorithm")
        || key.eq_ignore_ascii_case("X-Amz-Credential")
        || key.eq_ignore_ascii_case("X-Amz-Date")
        || key.eq_ignore_ascii_case("X-Amz-Expires")
        || key.eq_ignore_ascii_case("X-Amz-SignedHeaders")
        || key.eq_ignore_ascii_case("X-Amz-Signature")
        || key.eq_ignore_ascii_case("X-Amz-Security-Token")
        || key.eq_ignore_ascii_case("X-Amz-Content-Sha256")
        || key.eq_ignore_ascii_case("X-Amz-Region-Set")
        || key.eq_ignore_ascii_case("X-Amz-S3session-Token")
        || key.eq_ignore_ascii_case("X-Amz-Expected-Bucket-Owner")
        || matches!(key, "AWSAccessKeyId" | "Expires" | "Signature" | "security-token")
}

/// Rejects any unsupported bucket-DELETE query subresource before `DeleteBucket` runs.
///
/// The pinned `rustfs-gateway` legacy selector (`DELETE_BUCKET` in
/// `crates/core/src/route/legacy_rustfs.rs`) falls back to `DeleteBucket` whenever a
/// bucket `DELETE` carries a query parameter outside its explicit `DeleteBucket*`
/// candidates (and outside the configuration-only `?notification` / `?logging` overlays).
/// Allowing that fallback would delete an empty bucket (or return `409 BucketNotEmpty` on a
/// non-empty bucket) for unsupported subresources such as `?requestPayment`, `?accelerate`,
/// `?notification&logging`, `?versioning`, `?acl`, `?location`, `?object-lock`, or unknown keys.
fn reject_unsupported_delete_bucket_query(raw_query: &str) -> S3Result<()> {
    let mut unsupported_subresource = false;
    for (key, value) in url::form_urlencoded::parse(raw_query.as_bytes()) {
        if key.is_empty() && value.is_empty() {
            continue;
        }
        if matches!(key.as_ref(), "notification" | "logging" | "requestPayment" | "accelerate") {
            return Err(s3_error!(NotImplemented, "Use PUT to update this bucket configuration"));
        }
        if !is_allowed_delete_bucket_query_param(key.as_ref()) {
            unsupported_subresource = true;
        }
    }
    if unsupported_subresource {
        return Err(s3_error!(NotImplemented, "DELETE is not implemented for this bucket subresource"));
    }
    Ok(())
}

impl Served for dto::DeleteBucket {
    const METRIC: S3Operation = S3Operation::DeleteBucket;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move { authorize_delete_bucket(envelope, request.input().bucket.as_str()).await })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            reject_unsupported_delete_bucket_query(request.context().raw_query())?;
            let input = request.into_input();
            if let Some(target) = super::resolve_directory_target(context.as_deref(), input.bucket.as_str()).await? {
                return super::s3_express::execute_delete_bucket(context.as_deref(), &target).await;
            }
            let output = DefaultBucketUsecase::with_context(context)
                .execute_delete_bucket(envelope, input)
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::GetBucketLocation {
    const METRIC: S3Operation = S3Operation::GetBucketLocation;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketLocationAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let output = DefaultBucketUsecase::with_context(context)
                .execute_get_bucket_location(request.into_input())
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::GetBucketAccelerateConfiguration {
    const METRIC: S3Operation = S3Operation::GetBucketAccelerateConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketAccelerateConfigurationAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let config = DefaultBucketUsecase::with_context(context)
                .execute_get_bucket_accelerate_configuration(request.input().bucket.as_str())
                .await?;
            Ok(Resp::new(dto::GetBucketAccelerateConfigurationOutput {
                status: config.status.map(dto::Status::custom),
                ..Default::default()
            }))
        })
    }
}

impl Served for dto::GetBucketRequestPayment {
    const METRIC: S3Operation = S3Operation::GetBucketRequestPayment;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketRequestPaymentAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let config = DefaultBucketUsecase::with_context(context)
                .execute_get_bucket_request_payment(request.input().bucket.as_str())
                .await?;
            Ok(Resp::new(dto::GetBucketRequestPaymentOutput {
                payer: Some(dto::Payer::custom(config.payer)),
            }))
        })
    }
}

impl Served for dto::GetBucketWebsite {
    const METRIC: S3Operation = S3Operation::GetBucketWebsite;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketWebsiteAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let config = DefaultBucketUsecase::with_context(context)
                .execute_get_bucket_website(request.input().bucket.as_str())
                .await?;
            let config = dto_values::stored_config(&config, parse_website_dto)?;
            Ok(Resp::new(dto::GetBucketWebsiteOutput {
                error_document: config.error_document,
                index_document: config.index_document,
                redirect_all_requests_to: config.redirect_all_requests_to,
                routing_rules: config.routing_rules,
            }))
        })
    }
}

impl Served for dto::GetBucketLogging {
    const METRIC: S3Operation = S3Operation::GetBucketLogging;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketLoggingAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        _envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let config = DefaultBucketUsecase::with_context(context)
                .execute_get_bucket_logging(request.input().bucket.as_str())
                .await?;
            let config = dto_values::stored_config(&config, parse_bucket_logging_dto)?;
            Ok(Resp::new(dto::GetBucketLoggingOutput {
                logging_enabled: config.logging_enabled,
            }))
        })
    }
}

impl Served for dto::PutBucketLogging {
    const METRIC: S3Operation = S3Operation::PutBucketLogging;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::PutBucketLoggingAction);
            authorize_bucket_config_mutation(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            DefaultBucketUsecase::with_context(context)
                .execute_put_bucket_logging(envelope, input.bucket.as_str(), || {
                    serialize_bucket_logging_dto(&input.bucket_logging_status)
                        .map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{err}"))
                })
                .await?;
            Ok(Resp::new(dto::PutBucketLoggingOutput::default()))
        })
    }
}

impl Served for dto::PutBucketAccelerateConfiguration {
    const METRIC: S3Operation = S3Operation::PutBucketAccelerateConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::PutBucketAccelerateConfigurationAction);
            authorize_bucket_config_mutation(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            DefaultBucketUsecase::with_context(context)
                .execute_put_bucket_accelerate_configuration(envelope, input.bucket.as_str(), || {
                    let configuration = &input.accelerate_configuration;
                    validate_accelerate(configuration)
                        .map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{}", err.reason()))?;
                    parse_accelerate(&serialize_accelerate_dto(configuration))
                        .map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{err}"))
                })
                .await?;
            Ok(Resp::new(dto::PutBucketAccelerateConfigurationOutput::default()))
        })
    }
}

impl Served for dto::PutBucketRequestPayment {
    const METRIC: S3Operation = S3Operation::PutBucketRequestPayment;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::PutBucketRequestPaymentAction);
            authorize_bucket_config_mutation(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            DefaultBucketUsecase::with_context(context)
                .execute_put_bucket_request_payment(envelope, input.bucket.as_str(), || {
                    let configuration = &input.request_payment_configuration;
                    validate_request_payment(configuration)
                        .map_err(|err| rustfs_s3_types::s3_error!(InvalidArgument, "{}", err.reason()))?;
                    parse_request_payment(&serialize_request_payment_dto(configuration))
                        .map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{err}"))
                })
                .await?;
            Ok(Resp::new(dto::PutBucketRequestPaymentOutput::default()))
        })
    }
}

impl Served for dto::PutBucketWebsite {
    const METRIC: S3Operation = S3Operation::PutBucketWebsite;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::PutBucketWebsiteAction);
            authorize_bucket_config_mutation(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            DefaultBucketUsecase::with_context(context)
                .execute_put_bucket_website(envelope, input.bucket.as_str(), || {
                    parse_website(&serialize_website_dto(&input.website_configuration))
                        .map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{err}"))
                })
                .await?;
            Ok(Resp::new(dto::PutBucketWebsiteOutput::default()))
        })
    }
}

impl Served for dto::DeleteBucketWebsite {
    const METRIC: S3Operation = S3Operation::DeleteBucketWebsite;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::DeleteBucketWebsiteAction);
            authorize_bucket_config_mutation(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let input = request.into_input();
            DefaultBucketUsecase::with_context(context)
                .execute_delete_bucket_website(envelope, input.bucket.as_str())
                .await?;
            Ok(Resp::new(dto::DeleteBucketWebsiteOutput::default()))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_sources::ServerContextSlot;
    use crate::server::gateway_handlers::test_support::{Signed, signed_request, signed_request_with_headers};
    use crate::server::gateway_handlers::{handler_error, verified_signature};
    use http::{HeaderMap, HeaderValue, Method, Request, StatusCode};
    use http_body_util::Empty;
    use rustfs_gateway::{
        Credentials, Handler, HandlerResult, RegionSet, ServiceBuilder, SigV4Authenticator, StaticCredentials, allow_when,
    };
    use rustfs_s3_types::S3ErrorCode;

    const DEPLOYMENT_ID: &str = "00000000-0000-0000-0000-000000000011";

    struct ListBucketsDeploymentProbe(Arc<ServerContextSlot>);

    impl Handler<dto::ListBuckets> for ListBucketsDeploymentProbe {
        async fn call(&self, request: Req<dto::ListBuckets>) -> HandlerResult<dto::ListBuckets> {
            let context = request.context();
            let mut envelope =
                RequestEnvelope::from_gateway(context, &self.0, verified_signature(context)).map_err(handler_error)?;
            <dto::ListBuckets as Served>::authorize(&mut envelope, &request)
                .await
                .map_err(handler_error)?;
            let headers =
                listing_deployment_headers(envelope.headers(), || Some(DEPLOYMENT_ID.to_owned())).map_err(handler_error)?;
            Ok(Resp::new(dto::ListBucketsOutput::default()).with_extra_headers(headers))
        }
    }

    #[tokio::test]
    async fn list_buckets_deployment_probe_requires_signed_header_and_confirms_empty_site() {
        const ACCESS_KEY: &str = "site-deployment-probe";
        const SECRET_KEY: &str = "site-deployment-probe-secret";
        const QUERY: &str = "max-buckets=1";
        const RESPONSE_HEADER: &str = "x-rustfs-source-deployment-id";

        let credentials =
            StaticCredentials::new().with(Credentials::new(ACCESS_KEY, SECRET_KEY.as_bytes()).expect("credentials"));
        let regions = RegionSet::new(["us-east-1"]).expect("region");
        let service = ServiceBuilder::new()
            .rustfs_profile()
            .authenticator(SigV4Authenticator::new(Arc::new(credentials), regions).rustfs_profile())
            .authorizer(allow_when(|request| request.operation == "ListBuckets"))
            .register::<dto::ListBuckets, _>(Arc::new(ListBucketsDeploymentProbe(ServerContextSlot::new())))
            .build()
            .expect("probe gateway");

        let signed_probe = |id: &'static str| {
            let headers =
                HeaderMap::from_iter([(http::HeaderName::from_static(EXPECTED_DEPLOYMENT_ID), HeaderValue::from_static(id))]);
            signed_request_with_headers(Signed::Header, Method::GET, "/", QUERY, ACCESS_KEY, SECRET_KEY, headers)
        };
        let explicit_anonymous = Request::builder()
            .uri("/?max-buckets=1")
            .header("host", "localhost")
            .header(EXPECTED_DEPLOYMENT_ID, DEPLOYMENT_ID)
            .body(Empty::new())
            .expect("anonymous probe");
        let plain = || signed_request(Signed::Header, Method::GET, "/", QUERY, ACCESS_KEY, SECRET_KEY);
        let mut unsigned_header = plain();
        unsigned_header
            .headers_mut()
            .insert(EXPECTED_DEPLOYMENT_ID, HeaderValue::from_static(DEPLOYMENT_ID));

        for (request, status, confirmation) in [
            (signed_probe(DEPLOYMENT_ID), StatusCode::OK, Some(DEPLOYMENT_ID)),
            (
                signed_probe("00000000-0000-0000-0000-000000000022"),
                StatusCode::PRECONDITION_FAILED,
                None,
            ),
            (explicit_anonymous, StatusCode::FORBIDDEN, None),
            (unsigned_header, StatusCode::FORBIDDEN, None),
            (plain(), StatusCode::OK, None),
        ] {
            let response = service.call(request).await;
            assert_eq!(response.status(), status);
            assert_eq!(
                response
                    .headers()
                    .get(RESPONSE_HEADER)
                    .and_then(|header| header.to_str().ok()),
                confirmation
            );
        }
    }

    #[test]
    fn list_buckets_is_parameterized_only_when_max_buckets_is_on_the_wire() {
        for query in ["", "prefix=team", "continuation-token=abc", "bucket-region=us-east-1"] {
            assert!(!max_buckets_was_requested(query), "{query}");
        }
        for query in [
            "max-buckets=1",
            "prefix=team&max-buckets=1",
            "max-buckets=",
            "max%2Dbuckets=5",
        ] {
            assert!(max_buckets_was_requested(query), "{query}");
        }
    }

    #[test]
    fn delete_bucket_query_guard_permits_plain_sdk_and_presigned_queries() {
        for query in [
            "",
            "x-id=DeleteBucket",
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=ak%2F20261205%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date=20261205T000000Z&X-Amz-Expires=60&X-Amz-SignedHeaders=host&X-Amz-Signature=deadbeef",
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Security-Token=tok&X-Amz-Expected-Bucket-Owner=owner&x-id=DeleteBucket",
            "AWSAccessKeyId=ak&Expires=1900000000&Signature=sig",
        ] {
            assert!(
                reject_unsupported_delete_bucket_query(query).is_ok(),
                "expected allowed DeleteBucket query: {query}"
            );
        }
    }

    #[test]
    fn delete_bucket_query_guard_rejects_unsupported_bucket_subresources() {
        for query in [
            "notification",
            "notification=",
            "logging",
            "logging=",
            "notification&logging",
            "requestPayment",
            "accelerate",
            "x-id=DeleteBucket&notification",
            "%6e%6f%74%69%66%69%63%61%74%69%6f%6e",
        ] {
            let err = reject_unsupported_delete_bucket_query(query).expect_err(query);
            assert_eq!(*err.code(), S3ErrorCode::NotImplemented, "{query}");
            assert_eq!(err.message(), Some("Use PUT to update this bucket configuration"), "{query}");
        }

        for query in [
            "versioning",
            "acl",
            "location",
            "object-lock",
            "policyStatus",
            "abac",
            "uploads",
            "versions",
            "events",
            "session",
            "delete",
            "unknown-subresource",
            "x-id=DeleteBucket&versioning",
            "=value",
        ] {
            let err = reject_unsupported_delete_bucket_query(query).expect_err(query);
            assert_eq!(*err.code(), S3ErrorCode::NotImplemented, "{query}");
        }
    }
}
