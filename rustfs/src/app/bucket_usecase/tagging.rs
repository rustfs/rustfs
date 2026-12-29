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

//! Bucket tagging use-case operations.

use super::*;
use crate::app::storage_api::bucket_usecase::bucket::metadata::{MAX_BUCKET_TAGS, validate_tag_set_entries};
use rustfs_s3_types::s3_error;

impl DefaultBucketUsecase {
    #[instrument(level = "debug", skip(self, envelope))]
    pub(crate) async fn execute_delete_bucket_tagging(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
    ) -> rustfs_s3_types::S3Result<()> {
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::DeleteBucketTagging, StatusCode::OK, |envelope| {
                async move {
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    let updated = metadata_sys::update_s3_tagging_config(bucket, None, expected_incarnation_id)
                        .await
                        .map_err(ApiError::from)?;
                    publish_bucket_tagging(bucket, None, updated, request_context).await;
                    Ok(())
                }
                .boxed()
            })
            .await
        }
        .boxed()
        .await
    }

    /// Returns the stored bucket tagging configuration after checking the bucket exists.
    ///
    /// # Errors
    ///
    /// Returns `InternalError` if the store is uninitialized, `NoSuchTagSet`
    /// if the configuration is absent, or the storage error from either lookup.
    pub fn execute_get_bucket_tagging<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<PersistedTagging>> {
        tracing::Instrument::instrument(
            async move {
                let Some(store) = self.object_store() else {
                    return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                };

                store
                    .get_bucket_info(bucket, &BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?;

                let tagging = match metadata_sys::get_tagging_config(bucket).await {
                    Ok((tags, _)) => tags,
                    Err(err) => {
                        if err == StorageError::ConfigNotFound {
                            return Err(rustfs_s3_types::s3_error!(NoSuchTagSet, "The TagSet does not exist"));
                        }
                        warn!(
                            component = LOG_COMPONENT_APP,
                            subsystem = LOG_SUBSYSTEM_BUCKET,
                            event = "bucket_tagging_config_load_failed",
                            bucket = %bucket,
                            error = ?err,
                            "Failed to load bucket tagging configuration"
                        );
                        return Err(ApiError::from(err).into());
                    }
                };

                Ok(tagging)
            },
            tracing::debug_span!("execute_get_bucket_tagging"),
        )
        .boxed()
    }

    #[instrument(level = "debug", skip(self, envelope, tagging))]
    pub(crate) async fn execute_put_bucket_tagging(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
        tagging: PersistedTagging,
    ) -> rustfs_s3_types::S3Result<()> {
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::PutBucketTagging, StatusCode::OK, |envelope| {
                async move {
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    if tagging.tag_set.len() > MAX_BUCKET_TAGS {
                        return Err(s3_error!(InvalidTag, "Cannot have more than 50 tags per bucket"));
                    }
                    validate_tag_set_entries(&tagging.tag_set).map_err(|err| s3_error!(InvalidTag, "{err}"))?;

                    let Some(store) = self.object_store() else {
                        return Err(s3_error!(InternalError, "Not init"));
                    };

                    store
                        .get_bucket_info(bucket, &BucketOptions::default())
                        .await
                        .map_err(ApiError::from)?;

                    let tags = serialize_tagging(&tagging)?;
                    let updated = metadata_sys::update_s3_tagging_config(bucket, Some(tagging), expected_incarnation_id)
                        .await
                        .map_err(ApiError::from)?;
                    publish_bucket_tagging(bucket, Some(tags), updated, request_context).await;
                    Ok(())
                }
                .boxed()
            })
            .await
        }
        .boxed()
        .await
    }
}

pub(crate) async fn replace_bucket_tags(
    envelope: &RequestEnvelope,
    bucket: &str,
    snapshot: &metadata_sys::BucketSettingsSnapshot,
    tagging: Option<PersistedTagging>,
) -> rustfs_s3_types::S3Result<time::OffsetDateTime> {
    let tags = tagging.as_ref().map(serialize_tagging).transpose()?;
    let updated = snapshot.replace_s3_tags(tagging).await.map_err(|error| match error {
        StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => {
            let mut error = S3Error::new(S3ErrorCode::Custom("EtagMismatch".into()));
            error.set_status_code(StatusCode::CONFLICT);
            error
        }
        StorageError::InvalidArgument(_, _, message) => s3_error!(InvalidTag, "{message}"),
        _ => s3_error!(ServiceUnavailable, "bucket tag update could not be confirmed"),
    })?;
    publish_bucket_tagging(bucket, tags, updated, envelope.request_context().cloned()).await;
    Ok(updated)
}

fn serialize_tagging(tagging: &PersistedTagging) -> rustfs_s3_types::S3Result<String> {
    serialize_config(tagging).and_then(|data| String::from_utf8(data).map_err(to_internal_error))
}

async fn publish_bucket_tagging(
    bucket: &str,
    tags: Option<String>,
    updated: time::OffsetDateTime,
    request_context: Option<request_context::RequestContext>,
) {
    let operation = if tags.is_some() {
        "put bucket tagging"
    } else {
        "delete bucket tagging"
    };
    notify_bucket_metadata_reload(bucket.to_owned(), operation, request_context, false).await;

    let mut item = sr_bucket_meta_item(bucket.to_owned(), "tags");
    item.tags = tags;
    item.updated_at = Some(updated);
    if site_replication_bucket_meta_hook(item).await.is_err() {
        warn!(
            event = "site_replication_bucket_tagging_hook_failed",
            component = LOG_COMPONENT_APP,
            subsystem = LOG_SUBSYSTEM_BUCKET,
            bucket = %bucket,
            "Site replication bucket tagging hook failed"
        );
    }

    rustfs_scanner::record_dirty_usage_bucket_from_producer(
        bucket,
        rustfs_scanner::SegmentInvalidationProducerIdentity::BucketMetadata,
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::bucket_usecase::test_support::owned_envelope;
    use http::Method;
    use rustfs_gateway_types::cors_tagging::PersistedTag;
    use rustfs_s3_types::S3ErrorCode;

    #[tokio::test]
    async fn execute_get_bucket_tagging_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase.execute_get_bucket_tagging("test-bucket").await.unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    #[test]
    #[serial_test::serial]
    fn put_bucket_tagging_rejects_invalid_shapes_before_storage_mutation() {
        crate::app::gating_test_env::run_large_stack_test("bucket-tag-validation", || async {
            use crate::app::runtime_sources::{AppContext, ServerContextSlot};
            use crate::app::storage_api::owned_parity::authorize_bucket_config_mutation;
            use crate::app::storage_api::test::ReqInfo;
            use rustfs_policy::policy::action::{Action, S3Action};
            let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
            let store = crate::app::gating_test_env::shared_gating_ecstore().await;
            let context = Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()));
            let slot = ServerContextSlot::new();
            assert!(slot.install(context.clone()));
            let usecase = DefaultBucketUsecase::with_context(Some(context));
            let bucket = format!("tag-validation-{}", uuid::Uuid::new_v4().simple());
            store.make_bucket(&bucket, &MakeBucketOptions::default()).await.unwrap();
            store
                .update_bucket_metadata_config(
                    &bucket,
                    BUCKET_POLICY_CONFIG,
                    serde_json::to_vec(
                        &serde_json::json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"*"},
                    "Action":"s3:PutBucketTagging","Resource":format!("arn:aws:s3:::{bucket}")}]}),
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
            let tag = PersistedTag {
                key: Some("team".to_owned()),
                value: Some("storage".to_owned()),
            };
            for (tag_set, valid) in [
                (vec![tag.clone()], true),
                (
                    vec![PersistedTag {
                        key: Some("team".to_owned()),
                        value: None,
                    }],
                    false,
                ),
                (vec![tag.clone(), tag], false),
            ] {
                let mut extensions = http::Extensions::new();
                extensions.insert(ReqInfo::default());
                extensions.insert(slot.clone());
                let mut envelope = RequestEnvelope::from_parts(
                    crate::app::RequestHead {
                        method: Method::PUT,
                        uri: http::Uri::from_static("/"),
                        headers: http::HeaderMap::new(),
                        credentials: None,
                        region: None,
                        service: None,
                    },
                    extensions,
                );
                authorize_bucket_config_mutation(
                    &slot,
                    &mut envelope,
                    &bucket,
                    Action::S3Action(S3Action::PutBucketTaggingAction),
                )
                .await
                .expect("permission allows tag updates");
                let result = usecase
                    .execute_put_bucket_tagging(envelope, &bucket, PersistedTagging { tag_set })
                    .await;
                if valid {
                    result.expect("valid tags are persisted");
                } else {
                    assert_eq!(result.unwrap_err().code(), &S3ErrorCode::InvalidTag);
                }
                assert_eq!(
                    store.get_bucket_tags_for_policy(&bucket).await.unwrap(),
                    HashMap::from([("team".to_owned(), "storage".to_owned())])
                );
            }
        });
    }

    #[tokio::test]
    async fn execute_put_bucket_tagging_returns_internal_error_when_store_uninitialized() {
        let bucket = "test-bucket";
        let tagging = PersistedTagging {
            tag_set: vec![PersistedTag {
                key: Some("env".to_owned()),
                value: Some("prod".to_owned()),
            }],
        };
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_put_bucket_tagging(owned_envelope(Method::PUT), bucket, tagging)
            .await
            .unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::InternalError);

        let tag = PersistedTag {
            key: Some("team".to_owned()),
            value: Some("storage".to_owned()),
        };
        for (tag_set, message) in [
            (vec![tag.clone(), tag.clone()], "Cannot provide multiple Tags with the same key"),
            (vec![tag; MAX_BUCKET_TAGS + 1], "Cannot have more than 50 tags per bucket"),
        ] {
            let err = usecase
                .execute_put_bucket_tagging(owned_envelope(Method::PUT), bucket, PersistedTagging { tag_set })
                .await
                .unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::InvalidTag);
            assert_eq!(err.message(), Some(message));
        }
    }
}
