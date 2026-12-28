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

//! The gateway operations of migration batch A2 (rustfs/backlog#2765): bucket policy, policy status, versioning, notification and ACL.

use super::access::authorize_bucket_config_mutation;
use super::{OpRow, Served, row};
use crate::app::RequestEnvelope;
use crate::app::bucket_usecase::{DefaultBucketUsecase, NotificationDestination};
use crate::runtime_sources::AppContext;
use crate::storage_api::server::http::access::{REPLICA_REPAIR_DEPLOYMENT_HEADER, authorize_bucket_request};
use futures::future::BoxFuture;
use rustfs_gateway::{Req, Resp, dto, validate_versioning};
use rustfs_gateway_types::persistence::{
    PersistedNotificationConfiguration, parse_notification, parse_versioning, serialize_notification_dto,
    serialize_versioning_dto,
};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::S3Result;
use std::sync::Arc;

pub(super) const ROWS: &[OpRow] = &[
    row::<dto::GetBucketVersioning>(),
    row::<dto::PutBucketVersioning>(),
    row::<dto::GetBucketPolicy>(),
    row::<dto::PutBucketPolicy>(),
    row::<dto::DeleteBucketPolicy>(),
    row::<dto::GetBucketPolicyStatus>(),
    row::<dto::GetBucketAcl>(),
    row::<dto::PutBucketAcl>(),
    row::<dto::GetBucketNotificationConfiguration>(),
    row::<dto::PutBucketNotificationConfiguration>(),
];

impl Served for dto::GetBucketVersioning {
    const METRIC: S3Operation = S3Operation::GetBucketVersioning;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketVersioningAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let deployment_id = if envelope.credentials().is_some()
                && envelope
                    .headers()
                    .get(REPLICA_REPAIR_DEPLOYMENT_HEADER)
                    .is_some_and(|value| value == "true")
            {
                context.as_ref().and_then(|context| context.deployment_id().get())
            } else {
                None
            };
            let mut response = DefaultBucketUsecase::with_context(context)
                .execute_get_bucket_versioning(request.into_input())
                .await?;
            if let Some(value) = deployment_id.and_then(|id| http::HeaderValue::from_str(&id).ok()) {
                response.headers.insert(REPLICA_REPAIR_DEPLOYMENT_HEADER, value);
            }
            Ok(super::resp::<Self>(response))
        })
    }
}

impl Served for dto::PutBucketVersioning {
    const METRIC: S3Operation = S3Operation::PutBucketVersioning;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::PutBucketVersioningAction);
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
            let configuration = &input.versioning_configuration;
            let prepared = validate_versioning(configuration)
                .map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{}", err.reason()))
                .and_then(|()| {
                    parse_versioning(&serialize_versioning_dto(configuration))
                        .map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{err}"))
                });
            let output = DefaultBucketUsecase::with_context(context)
                .execute_put_bucket_versioning(envelope, input.bucket.as_str(), prepared)
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::DeleteBucketPolicy {
    const METRIC: S3Operation = S3Operation::DeleteBucketPolicy;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::DeleteBucketPolicyAction);
            authorize_bucket_config_mutation(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let bucket = request.input().bucket.as_str();
            if let Some(target) = super::resolve_directory_target(context.as_deref(), bucket).await? {
                return super::s3_express::execute_delete_bucket_policy(context.as_deref(), &target).await;
            }
            DefaultBucketUsecase::with_context(context)
                .execute_delete_bucket_policy(envelope, bucket)
                .await?;
            Ok(Resp::new(dto::DeleteBucketPolicyOutput::default()))
        })
    }
}

impl Served for dto::PutBucketPolicy {
    const METRIC: S3Operation = S3Operation::PutBucketPolicy;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::PutBucketPolicyAction);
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
            if let Some(target) = super::resolve_directory_target(context.as_deref(), input.bucket.as_str()).await? {
                return super::s3_express::execute_put_bucket_policy(context.as_deref(), &target, &input.policy).await;
            }
            DefaultBucketUsecase::with_context(context)
                .execute_put_bucket_policy(envelope, input.bucket.as_str(), &input.policy)
                .await?;
            Ok(Resp::new(dto::PutBucketPolicyOutput::default()))
        })
    }
}

impl Served for dto::GetBucketPolicy {
    const METRIC: S3Operation = S3Operation::GetBucketPolicy;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketPolicyAction);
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
                return super::s3_express::execute_get_bucket_policy(context.as_deref(), &target).await;
            }
            let output = DefaultBucketUsecase::with_context(context)
                .execute_get_bucket_policy(input)
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::GetBucketPolicyStatus {
    const METRIC: S3Operation = S3Operation::GetBucketPolicyStatus;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketPolicyStatusAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
        })
    }

    fn execute(
        context: Option<Arc<AppContext>>,
        envelope: RequestEnvelope,
        request: Req<Self>,
    ) -> BoxFuture<'static, S3Result<Resp<Self>>> {
        Box::pin(async move {
            let output = DefaultBucketUsecase::with_context(context)
                .execute_get_bucket_policy_status(envelope, request.into_input())
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::GetBucketAcl {
    const METRIC: S3Operation = S3Operation::GetBucketAcl;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketAclAction);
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
                .execute_get_bucket_acl(request.into_input())
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::PutBucketAcl {
    const METRIC: S3Operation = S3Operation::PutBucketAcl;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::PutBucketAclAction);
            authorize_bucket_request(envelope, request.input().bucket.as_str(), action).await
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
                .execute_put_bucket_acl(envelope, input.bucket.as_str(), input.access_control_policy.is_some())
                .await?;
            Ok(Resp::new(dto::PutBucketAclOutput::default()))
        })
    }
}

impl Served for dto::GetBucketNotificationConfiguration {
    const METRIC: S3Operation = S3Operation::GetBucketNotificationConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::GetBucketNotificationAction);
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
                .execute_get_bucket_notification_configuration(request.into_input())
                .await?;
            Ok(Resp::new(output))
        })
    }
}

impl Served for dto::PutBucketNotificationConfiguration {
    const METRIC: S3Operation = S3Operation::PutBucketNotificationConfiguration;

    fn authorize<'a>(envelope: &'a mut RequestEnvelope, request: &'a Req<Self>) -> BoxFuture<'a, S3Result<()>> {
        Box::pin(async move {
            let action = Action::S3Action(S3Action::PutBucketNotificationAction);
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
            let (destinations, prepared) = prepare_notification_configuration(input.notification_configuration);
            let output = DefaultBucketUsecase::with_context(context)
                .execute_put_bucket_notification_configuration(envelope, input.bucket.as_str(), destinations, prepared)
                .await?;
            Ok(Resp::new(output))
        })
    }
}

pub(crate) fn prepare_notification_configuration(
    configuration: dto::NotificationConfiguration,
) -> (Vec<NotificationDestination>, S3Result<PersistedNotificationConfiguration>) {
    let prepared = parse_notification(&serialize_notification_dto(&configuration))
        .map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{err}"));
    (notification_destinations(configuration), prepared)
}

fn notification_destinations(configuration: dto::NotificationConfiguration) -> Vec<NotificationDestination> {
    let mut destinations = Vec::new();
    for cfg in configuration.queue_configurations {
        destinations.push(NotificationDestination {
            kind: "QueueConfiguration",
            id: cfg.id,
            events: cfg.events.into_iter().map(|event| event.as_str().to_owned()).collect(),
            target_arn: cfg.queue_arn,
            filters: notification_filters(cfg.filter),
        });
    }
    for cfg in configuration.topic_configurations {
        destinations.push(NotificationDestination {
            kind: "TopicConfiguration",
            id: cfg.id,
            events: cfg.events.into_iter().map(|event| event.as_str().to_owned()).collect(),
            target_arn: cfg.topic_arn,
            filters: notification_filters(cfg.filter),
        });
    }
    for cfg in configuration.lambda_function_configurations {
        destinations.push(NotificationDestination {
            kind: "LambdaFunctionConfiguration",
            id: cfg.id,
            events: cfg.events.into_iter().map(|event| event.as_str().to_owned()).collect(),
            target_arn: cfg.lambda_function_arn,
            filters: notification_filters(cfg.filter),
        });
    }
    destinations
}

fn notification_filters(filter: Option<dto::NotificationConfigurationFilter>) -> Vec<(Option<String>, Option<String>)> {
    filter
        .and_then(|filter| filter.key)
        .into_iter()
        .flat_map(|key| key.filter_rules)
        .map(|rule| (rule.name.map(|name| name.as_str().to_owned()), rule.value))
        .collect()
}
