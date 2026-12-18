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

//! Store and callback observations through the legacy Put entrypoint and shared use case.

use super::*;
use crate::app::RequestHead;
use crate::app::gating_test_env::{app_context_from_current_environment, run_large_stack_test, shared_gating_ambient};
use crate::app::storage_api::bucket_usecase::access::ReqInfo;
use crate::app::storage_api::bucket_usecase::helper::MutationCompletionProbe;
use crate::runtime_sources::{NotifyInterface, ServerContextSlot};
use http::{Extensions, HeaderMap, Method};
use rustfs_gateway_types::dto::{
    Events, FilterRule, LambdaFunctionConfiguration, Name, NotificationConfiguration, NotificationConfigurationFilter,
    QueueConfiguration, S3KeyFilter, TopicConfiguration,
};
use rustfs_notify::{EventArgs, NotificationError};
use rustfs_s3_types::S3ErrorCode;
use std::sync::Mutex;

const EMPTY_XML: &[u8] = b"<NotificationConfiguration></NotificationConfiguration>";
const OLD_XML: &[u8] =
    b"<NotificationConfiguration><EventBridgeConfiguration></EventBridgeConfiguration></NotificationConfiguration>";
const NEW_XML: &[u8] = concat!(
    "<NotificationConfiguration>",
    "<CloudFunctionConfiguration><Event>s3:Future:Unrecognized</Event><Id>lambda</Id><CloudFunction>arn:rustfs:sqs:us-east-1:3:webhook</CloudFunction></CloudFunctionConfiguration>",
    "<QueueConfiguration><Event>s3:ObjectCreated:*</Event><Event>s3:Future:Unrecognized</Event>",
    "<Filter><S3Key><FilterRule><Name>Prefix</Name><Value>logs/%2F</Value></FilterRule>",
    "<FilterRule><Name>Suffix</Name><Value>.csv</Value></FilterRule></S3Key></Filter>",
    "<Id>queue</Id><Queue>arn:rustfs:sqs:us-east-1:1:webhook</Queue></QueueConfiguration>",
    "<TopicConfiguration><Event>s3:ObjectRemoved:*</Event><Id>topic</Id><Topic>arn:rustfs:sqs:us-east-1:2:webhook</Topic></TopicConfiguration>",
    "</NotificationConfiguration>"
).as_bytes();

type RuntimeRule = (Vec<EventName>, String, String, Vec<TargetID>);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Callback {
    Validate,
    ReloadStarted,
    ReloadCompleted,
}

#[derive(Debug, PartialEq, Eq)]
enum Observation {
    Rules(Callback, String, Vec<RuntimeRule>, Vec<u8>),
    Reload(Callback, &'static str, bool),
}

struct RecordingNotify {
    bucket: String,
    fail_at: Option<Callback>,
    calls: Arc<Mutex<Vec<Observation>>>,
}

async fn read_notification_xml(bucket: &str) -> Vec<u8> {
    crate::app::storage_api::test::get_global_bucket_metadata_sys()
        .expect("test bucket metadata")
        .read()
        .await
        .get_config_from_disk(bucket)
        .await
        .expect("load notification bytes from disk")
        .notification_config_xml
}

impl RecordingNotify {
    fn maybe_fail(&self, callback: Callback) -> Result<(), NotificationError> {
        if self.fail_at == Some(callback) {
            return Err(NotificationError::RuleConfiguration("fixture failure".into()));
        }
        Ok(())
    }

    async fn record_rules(&self, callback: Callback, bucket: &str, region: &str, rules: &[RuntimeRule]) {
        assert_eq!(bucket, self.bucket);
        let xml = read_notification_xml(bucket).await;
        self.calls
            .lock()
            .unwrap()
            .push(Observation::Rules(callback, region.to_owned(), rules.to_vec(), xml));
    }
}

#[async_trait::async_trait]
impl NotifyInterface for RecordingNotify {
    async fn notify(&self, _args: EventArgs) {
        panic!("bucket notification configuration must not emit an object event");
    }

    async fn validate_event_specific_rules(
        &self,
        bucket: &str,
        region: &str,
        rules: &[RuntimeRule],
    ) -> Result<(), NotificationError> {
        self.record_rules(Callback::Validate, bucket, region, rules).await;
        self.maybe_fail(Callback::Validate)
    }
}

fn configuration() -> NotificationConfiguration {
    NotificationConfiguration {
        queue_configurations: vec![QueueConfiguration {
            id: Some("queue".into()),
            events: vec![Events::custom("s3:ObjectCreated:*"), Events::custom("s3:Future:Unrecognized")],
            queue_arn: "arn:rustfs:sqs:us-east-1:1:webhook".into(),
            filter: Some(NotificationConfigurationFilter {
                key: Some(S3KeyFilter {
                    filter_rules: vec![
                        FilterRule {
                            name: Some(Name::custom("Prefix")),
                            value: Some("logs/%2F".into()),
                        },
                        FilterRule {
                            name: Some(Name::custom("Suffix")),
                            value: Some(".csv".into()),
                        },
                    ],
                }),
            }),
        }],
        topic_configurations: vec![TopicConfiguration {
            id: Some("topic".into()),
            events: vec![Events::custom("s3:ObjectRemoved:*")],
            topic_arn: "arn:rustfs:sqs:us-east-1:2:webhook".into(),
            filter: None,
        }],
        lambda_function_configurations: vec![LambdaFunctionConfiguration {
            id: Some("lambda".into()),
            events: vec![Events::custom("s3:Future:Unrecognized")],
            lambda_function_arn: "arn:rustfs:sqs:us-east-1:3:webhook".into(),
            filter: None,
        }],
        ..Default::default()
    }
}

fn expected_rules() -> Vec<RuntimeRule> {
    [
        (vec![EventName::parse("s3:ObjectCreated:*").unwrap()], "logs/%2F", ".csv", "1"),
        (vec![EventName::parse("s3:ObjectRemoved:*").unwrap()], "", "", "2"),
        (Vec::new(), "", "", "3"),
    ]
    .map(|(events, prefix, suffix, id)| {
        (
            events,
            prefix.to_owned(),
            suffix.to_owned(),
            vec![TargetID {
                id: id.to_owned(),
                name: "webhook".into(),
            }],
        )
    })
    .into()
}

fn notification_envelope(bucket: &str, slot: &Arc<ServerContextSlot>, method: Method) -> RequestEnvelope {
    let mut extensions = Extensions::new();
    extensions.insert(ReqInfo {
        bucket: Some(bucket.to_owned()),
        ..Default::default()
    });
    extensions.insert(slot.clone());
    RequestEnvelope::from_parts(
        RequestHead {
            method,
            uri: format!("/{bucket}?notification").parse().unwrap(),
            headers: HeaderMap::new(),
            credentials: None,
            region: Some("eu-west-2".to_owned()),
            service: None,
        },
        extensions,
    )
}

async fn authorize_notification_write(
    slot: &Arc<ServerContextSlot>,
    envelope: &mut RequestEnvelope,
    bucket: &str,
) -> rustfs_s3_types::S3Result<()> {
    use rustfs_policy::policy::action::{Action, S3Action};
    crate::app::storage_api::owned_parity::authorize_bucket_config_mutation(
        slot,
        envelope,
        bucket,
        Action::S3Action(S3Action::PutBucketNotificationAction),
    )
    .await
}

async fn put_notification(
    slot: &Arc<ServerContextSlot>,
    bucket: &str,
    configuration: NotificationConfiguration,
) -> rustfs_s3_types::S3Result<gateway_dto::PutBucketNotificationConfigurationOutput> {
    let mut envelope = notification_envelope(bucket, slot, Method::PUT);
    authorize_notification_write(slot, &mut envelope, bucket).await?;
    let (destinations, prepared) = crate::server::prepare_notification_configuration(configuration);
    DefaultBucketUsecase::with_context(slot.app_context())
        .execute_put_bucket_notification_configuration(envelope, bucket, destinations, prepared)
        .await
}

fn check_notification_write_order() {
    run_large_stack_test("notification-write-order", || async {
        let ambient = shared_gating_ambient().await;
        let store = ambient.object_store();
        for fail_at in [None, Some(Callback::Validate)] {
            let bucket = format!("notify-order-{}", uuid::Uuid::new_v4().simple());
            store.make_bucket(&bucket, &MakeBucketOptions::default()).await.unwrap();
            store
                .update_bucket_metadata_config(&bucket, BUCKET_NOTIFICATION_CONFIG, OLD_XML.to_vec())
                .await
                .unwrap();
            let policy = serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [{"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": ["s3:PutBucketNotification"],
                    "Resource": [format!("arn:aws:s3:::{bucket}")]}]
            });
            store
                .update_bucket_metadata_config(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).unwrap())
                .await
                .unwrap();

            let calls = Arc::new(Mutex::new(Vec::new()));
            let recorder = Arc::new(RecordingNotify {
                bucket: bucket.clone(),
                fail_at,
                calls: calls.clone(),
            });
            let context = Arc::new(app_context_from_current_environment(&ambient).with_test_notify_interface(recorder));
            let region = context
                .region()
                .get()
                .map_or_else(|| "eu-west-2".to_owned(), |region| region.to_string());
            let slot = ServerContextSlot::new();
            assert!(slot.install(context.clone()));
            let audit = MutationCompletionProbe::install(&bucket);
            let result = observe_reload(&bucket, calls.clone(), put_notification(&slot, &bucket, configuration())).await;
            let expected = expected_rules();
            let mut timeline = vec![Observation::Rules(
                Callback::Validate,
                region.clone(),
                expected,
                OLD_XML.to_vec(),
            )];
            if fail_at != Some(Callback::Validate) {
                timeline.extend([
                    Observation::Reload(Callback::ReloadStarted, "put bucket notification", false),
                    Observation::Reload(Callback::ReloadCompleted, "put bucket notification", false),
                ]);
            }
            assert_eq!(*calls.lock().unwrap(), timeline);
            let stored = if fail_at == Some(Callback::Validate) {
                OLD_XML
            } else {
                NEW_XML
            };
            assert_eq!(read_notification_xml(&bucket).await, stored);
            let error_message = fail_at.map(|_| "Failed to add rules: Rule configuration error: fixture failure");
            if let Some(message) = error_message {
                let error = result.expect_err("injected callback failure");
                assert_eq!(error.code(), &S3ErrorCode::InternalError);
                assert_eq!(error.message(), Some(message));
            } else {
                result.expect("configuration written");
            }
            {
                let audits = audit.audits.lock().unwrap();
                let [entry] = audits.as_slice() else { panic!("one notification audit: {audits:?}") };
                assert_eq!(entry.api.name.as_deref(), Some(S3Operation::PutBucketNotificationConfiguration.as_str()));
                assert_eq!(entry.api.bucket.as_deref(), Some(bucket.as_str()));
                assert_eq!(entry.api.status_code, Some(if fail_at.is_some() { 500 } else { 200 }));
                assert_eq!(entry.error.as_deref().filter(|message| !message.is_empty()), error_message);
            }
            assert!(audit.events.lock().unwrap().is_empty());

            if fail_at.is_none() {
                let mut invalid = configuration();
                invalid.lambda_function_configurations[0].lambda_function_arn = "invalid-arn".into();
                calls.lock().unwrap().clear();
                let err = observe_reload(&bucket, calls.clone(), put_notification(&slot, &bucket, invalid))
                    .await
                    .expect_err("the last destination has an invalid ARN");
                assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
                assert!(
                    err.message()
                        .unwrap()
                        .starts_with("Invalid ARN in notification configuration: ")
                );
                assert!(
                    calls.lock().unwrap().is_empty(),
                    "validation happens after all destinations have been built"
                );
                assert_eq!(read_notification_xml(&bucket).await, NEW_XML);
                let usecase = DefaultBucketUsecase::with_context(Some(context));
                let output = usecase
                    .execute_get_bucket_notification_configuration(gateway_dto::GetBucketNotificationConfigurationInput {
                        bucket: super::super::test_support::gateway_bucket(&bucket),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                assert_eq!(output.queue_configurations[0].events[1].as_str(), "s3:Future:Unrecognized");

                calls.lock().unwrap().clear();
                observe_reload(
                    &bucket,
                    calls.clone(),
                    put_notification(&slot, &bucket, NotificationConfiguration::default()),
                )
                .await
                .unwrap();
                assert_eq!(
                    *calls.lock().unwrap(),
                    [
                        Observation::Reload(Callback::ReloadStarted, "put bucket notification", false),
                        Observation::Reload(Callback::ReloadCompleted, "put bucket notification", false),
                    ]
                );
                assert_eq!(read_notification_xml(&bucket).await, EMPTY_XML);
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn put_notification_keeps_callback_order_and_durable_bytes() {
    temp_env::with_var(rustfs_config::ENV_AUDIT_ENABLE, Some("true"), || {
        crate::server::refresh_audit_module_enabled();
        check_notification_write_order();
    });
    crate::server::refresh_audit_module_enabled();
}

async fn observe_reload<T>(bucket: &str, calls: Arc<Mutex<Vec<Observation>>>, operation: impl Future<Output = T>) -> T {
    super::super::BUCKET_METADATA_RELOAD_PROBE
        .scope(
            (
                bucket.to_owned(),
                Box::new(move |completed, operation, scanner| {
                    let callback = if completed {
                        Callback::ReloadCompleted
                    } else {
                        Callback::ReloadStarted
                    };
                    calls.lock().unwrap().push(Observation::Reload(callback, operation, scanner));
                }),
            ),
            operation,
        )
        .await
}

#[test]
fn put_notification_does_not_write_after_the_bucket_is_recreated() {
    run_large_stack_test("notification-stale-incarnation", || async {
        let ambient = shared_gating_ambient().await;
        let store = ambient.object_store();
        let bucket = format!("notify-stale-{}", uuid::Uuid::new_v4().simple());
        store.make_bucket(&bucket, &MakeBucketOptions::default()).await.unwrap();
        let first = store.bucket_incarnation_id(&bucket).await.unwrap();
        let policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": ["s3:PutBucketNotification"],
                "Resource": [format!("arn:aws:s3:::{bucket}")]}]
        });
        store
            .update_bucket_metadata_config(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).unwrap())
            .await
            .unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::new(RecordingNotify {
            bucket: bucket.clone(),
            fail_at: None,
            calls: calls.clone(),
        });
        let context = Arc::new(app_context_from_current_environment(&ambient).with_test_notify_interface(recorder));
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let mut envelope = notification_envelope(&bucket, &slot, Method::PUT);
        authorize_notification_write(&slot, &mut envelope, &bucket).await.unwrap();
        assert_eq!(bucket_config_mutation_incarnation(&envelope, &bucket).unwrap(), Some(first));

        let mismatch = DefaultBucketUsecase::without_context()
            .execute_put_bucket_notification_configuration(
                envelope.fork_for_authorization(),
                "other-bucket",
                vec![NotificationDestination {
                    kind: "QueueConfiguration",
                    id: None,
                    events: Vec::new(),
                    target_arn: String::new(),
                    filters: vec![(None, None)],
                }],
                Err(rustfs_s3_types::s3_error!(MalformedXML, "persistence conversion")),
            )
            .await
            .unwrap_err();
        assert_eq!(mismatch.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(mismatch.message(), Some("bucket config mutation snapshot does not match request bucket"));
        store.delete_bucket(&bucket, &DeleteBucketOptions::default()).await.unwrap();
        store.make_bucket(&bucket, &MakeBucketOptions::default()).await.unwrap();
        assert_ne!(first, store.bucket_incarnation_id(&bucket).await.unwrap());
        store
            .update_bucket_metadata_config(&bucket, BUCKET_NOTIFICATION_CONFIG, OLD_XML.to_vec())
            .await
            .unwrap();

        let (destinations, prepared) = crate::server::prepare_notification_configuration(configuration());
        let result = observe_reload(
            &bucket,
            calls.clone(),
            DefaultBucketUsecase::with_context(slot.app_context()).execute_put_bucket_notification_configuration(
                envelope,
                &bucket,
                destinations,
                prepared,
            ),
        )
        .await;
        assert_eq!(read_notification_xml(&bucket).await, OLD_XML);
        assert_eq!(result.unwrap_err().code(), &S3ErrorCode::NoSuchBucket);
        assert!(
            matches!(calls.lock().unwrap().as_slice(), [Observation::Rules(Callback::Validate, _, _, xml)] if xml == OLD_XML)
        );
    });
}

#[test]
fn notification_dispatch_follows_peer_reload_delete_and_recreation() {
    run_large_stack_test("notification-metadata-authority", || async {
        let ambient = shared_gating_ambient().await;
        let store = ambient.object_store();
        let bucket = format!("notify-authority-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let xml = |event: &str| {
            format!(
                "<NotificationConfiguration><QueueConfiguration><Event>{event}</Event>\
                 <Queue>arn:rustfs:sqs:us-east-1:inert:webhook</Queue></QueueConfiguration></NotificationConfiguration>"
            )
            .into_bytes()
        };
        store
            .update_bucket_metadata_config(&bucket, BUCKET_NOTIFICATION_CONFIG, xml("s3:ObjectCreated:Put"))
            .await
            .expect("persist initial subscription");
        let old = store.get_bucket_metadata(&bucket).await.expect("initial cached metadata");
        let system = rustfs_notify::NotificationSystem::new(Default::default());
        system.bind_bucket_metadata_source(&store);
        let engine = rustfs_notify::NotifyRuleEngine::new();
        engine.bind_bucket_metadata_source(&store);
        let inert_target = TargetID::new("inert".into(), "webhook".into());
        assert!(system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        assert!(engine.is_target_bound_to_any_bucket(&inert_target).await);

        let policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{"Effect": "Allow", "Principal": {"AWS": "*"}, "Action": ["s3:PutBucketNotification"],
                "Resource": [format!("arn:aws:s3:::{bucket}")]}]
        });
        store
            .update_bucket_metadata_config(&bucket, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).unwrap())
            .await
            .expect("allow the notification configuration write");
        let slot = ServerContextSlot::new();
        assert!(slot.install(Arc::new(app_context_from_current_environment(&ambient))));
        let mut envelope = notification_envelope(&bucket, &slot, Method::DELETE);
        authorize_notification_write(&slot, &mut envelope, &bucket)
            .await
            .expect("authorize DELETE");
        DefaultBucketUsecase::with_context(slot.app_context())
            .execute_delete_bucket_notification_configuration(envelope, &bucket)
            .await
            .expect("delete the notification configuration");

        assert!(read_notification_xml(&bucket).await.is_empty());
        assert!(!system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        assert!(
            engine
                .match_targets(&bucket, EventName::ObjectCreatedPut, "object")
                .await
                .is_empty()
        );
        assert!(!engine.is_target_bound_to_any_bucket(&inert_target).await);
        // Stand in for a peer whose cache has not received the reload yet.
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), (*old).clone())
            .await
            .expect("install stale peer cache");
        assert!(system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        crate::storage::storage_api::reload_bucket_metadata(store.clone(), &bucket)
            .await
            .expect("peer reload");
        assert!(!system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        assert!(
            engine
                .match_targets(&bucket, EventName::ObjectCreatedPut, "object")
                .await
                .is_empty()
        );
        assert!(!engine.is_target_bound_to_any_bucket(&inert_target).await);

        store
            .update_bucket_metadata_config(&bucket, BUCKET_NOTIFICATION_CONFIG, xml("s3:ObjectCreated:Put"))
            .await
            .expect("restore initial subscription");
        assert!(system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        store
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete bucket");
        assert!(!system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        // A peer may still have the deleted incarnation cached until its delete
        // callback (or the periodic metadata refresh) establishes absence.
        crate::storage::storage_api::set_bucket_metadata(bucket.clone(), (*old).clone())
            .await
            .expect("install deleted peer snapshot");
        assert!(system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        assert!(
            crate::storage::storage_api::remove_bucket_metadata_if_absent(store.clone(), &bucket)
                .await
                .expect("peer deletion")
        );
        assert!(!system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        assert!(
            engine
                .match_targets(&bucket, EventName::ObjectCreatedPut, "object")
                .await
                .is_empty()
        );
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("recreate bucket");
        assert_ne!(
            old.bucket_incarnation_id,
            store.bucket_incarnation_id(&bucket).await.expect("replacement identity")
        );
        assert!(!system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        store
            .update_bucket_metadata_config(&bucket, BUCKET_NOTIFICATION_CONFIG, xml("s3:ObjectRemoved:Delete"))
            .await
            .expect("replacement subscription");
        assert!(system.has_subscriber(&bucket, &EventName::ObjectRemovedDelete).await);
        assert!(engine.has_subscriber(&bucket, &EventName::ObjectRemovedDelete).await);

        assert!(
            !crate::storage::storage_api::remove_bucket_metadata_if_absent(store.clone(), &bucket)
                .await
                .expect("delayed peer deletion")
        );
        let mut stale = rustfs_notify::BucketNotificationConfig::new("us-east-1");
        stale.add_rule(&[EventName::ObjectCreatedPut], "*".into(), TargetID::new("old".into(), "webhook".into()));
        // No runtime targets are activated: all assertions inspect inert rules.
        system.remove_bucket_notification_config(&bucket).await;
        // Applying already-validated rules models a delayed PUT completion.
        engine.set_bucket_rules(&bucket, stale.get_rules_map().clone()).await;
        assert!(engine.has_subscriber(&bucket, &EventName::ObjectRemovedDelete).await);
        assert!(!engine.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
        assert!(
            engine
                .match_targets(&bucket, EventName::ObjectCreatedPut, "object")
                .await
                .is_empty()
        );
        assert_eq!(
            engine
                .match_targets(&bucket, EventName::ObjectRemovedDelete, "object")
                .await
                .into_iter()
                .collect::<Vec<_>>(),
            vec![std::sync::Arc::new(inert_target)]
        );
        assert!(system.has_subscriber(&bucket, &EventName::ObjectRemovedDelete).await);
        assert!(!system.has_subscriber(&bucket, &EventName::ObjectCreatedPut).await);
    });
}
