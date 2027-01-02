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

//! Bucket versioning use-case operations.

use super::*;
use crate::app::Answered;
use crate::app::storage_api::bucket_usecase::bucket::{ObjectLockConfigExt as _, VersioningConfigExt as _};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};

/// Maximum number of excluded prefixes accepted in a bucket versioning configuration.
const MAX_EXCLUDED_PREFIXES: usize = 100;
/// Maximum byte length of a single excluded prefix (matches the S3 object key limit).
const MAX_EXCLUDED_PREFIX_BYTES: usize = 1024;

fn versioning_configuration_has_object_lock_incompatible_settings(config: &PersistedVersioningConfiguration) -> bool {
    config.suspended() || versioning_configuration_excludes_keys(config)
}

pub(crate) fn versioning_configuration_excludes_keys(config: &PersistedVersioningConfiguration) -> bool {
    config.exclude_folders.unwrap_or(false)
        || config
            .excluded_prefixes
            .as_ref()
            .is_some_and(|excluded_prefixes| !excluded_prefixes.is_empty())
}

pub(crate) fn validate_versioning_configuration_shape(config: &PersistedVersioningConfiguration) -> S3Result<()> {
    if config
        .status
        .as_ref()
        .is_some_and(|status| !matches!(status.as_str(), "Enabled" | "Suspended"))
    {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "bucket versioning configuration has an invalid status",
        ));
    }
    if let Some(excluded_prefixes) = config.excluded_prefixes.as_ref() {
        if excluded_prefixes.len() > MAX_EXCLUDED_PREFIXES {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                format!("bucket versioning configuration cannot exceed {MAX_EXCLUDED_PREFIXES} excluded prefixes"),
            ));
        }
        if excluded_prefixes
            .iter()
            .flatten()
            .any(|prefix| prefix.len() > MAX_EXCLUDED_PREFIX_BYTES)
        {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                format!("bucket versioning excluded prefix cannot exceed {MAX_EXCLUDED_PREFIX_BYTES} bytes"),
            ));
        }
    }
    Ok(())
}

fn validate_bucket_versioning_update<'a>(
    bucket: &'a str,
    config: &'a PersistedVersioningConfiguration,
) -> BoxFuture<'a, S3Result<()>> {
    async move {
        validate_versioning_configuration_shape(config)?;
        match metadata_sys::get_object_lock_config(bucket).await {
            Ok((object_lock_config, _)) => {
                if object_lock_config.enabled() && versioning_configuration_has_object_lock_incompatible_settings(config) {
                    return Err(S3Error::with_message(
                        S3ErrorCode::InvalidBucketState,
                        "An Object Lock configuration is present on this bucket, versioning cannot be suspended.".to_string(),
                    ));
                }
            }
            Err(StorageError::ConfigNotFound) => {}
            Err(err) => return Err(ApiError::from(err).into()),
        }
        // AWS S3 and MinIO both refuse to suspend versioning while a replication
        // configuration exists: suspension would start minting null versions that
        // the replication engine (versioned by contract) can never converge.
        if config.suspended() {
            match metadata_sys::get_replication_config(bucket).await {
                Ok(_) => {
                    return Err(S3Error::with_message(
                        S3ErrorCode::InvalidBucketState,
                        "A replication configuration is present on this bucket, bucket wide versioning cannot be suspended."
                            .to_string(),
                    ));
                }
                Err(StorageError::ConfigNotFound) => {}
                Err(err) => return Err(ApiError::from(err).into()),
            }
        }

        Ok(())
    }
    .boxed()
}

pub(crate) async fn replace_bucket_versioning_status(
    envelope: &RequestEnvelope,
    bucket: &str,
    snapshot: &metadata_sys::BucketSettingsSnapshot,
    status: &str,
) -> S3Result<time::OffsetDateTime> {
    let (updated, xml) = snapshot.replace_versioning_status(status).await.map_err(|error| {
        let code = match error {
            StorageError::ConfigNotFound => "VersioningPrecondition",
            StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => "EtagMismatch",
            _ => return s3_error!(ServiceUnavailable, "Versioning update could not be confirmed"),
        };
        let mut error = S3Error::new(S3ErrorCode::Custom(code.into()));
        error.set_status_code(StatusCode::CONFLICT);
        error
    })?;

    let mut item = sr_bucket_meta_item(bucket.to_owned(), "version-config", updated);
    item.versioning = Some(xml);
    let context = envelope.server_context().and_then(|context| context.installed_app_context());
    publish_versioning_configuration(bucket, item, envelope.request_context().cloned(), context).await;
    Ok(updated)
}

async fn publish_versioning_configuration(
    bucket: &str,
    item: SRBucketMeta,
    request_context: Option<request_context::RequestContext>,
    context: Option<Arc<AppContext>>,
) {
    notify_bucket_metadata_reload_with_context(bucket.to_owned(), "put bucket versioning", request_context, false, context).await;
    if let Err(err) = site_replication_bucket_meta_hook(item).await {
        warn!(bucket = %bucket, error = ?err, "site replication bucket versioning hook failed");
    }
    rustfs_scanner::record_dirty_usage_bucket_from_producer(
        bucket,
        rustfs_scanner::SegmentInvalidationProducerIdentity::BucketMetadata,
    );
}

impl DefaultBucketUsecase {
    /// The bucket's versioning status. A bucket that never configured versioning answers no status.
    pub(crate) fn execute_get_bucket_versioning<'a>(
        &'a self,
        input: gateway_dto::GetBucketVersioningInput,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<Answered<gateway_dto::GetBucketVersioningOutput>>> {
        tracing::Instrument::instrument(
            async move {
                let Some(store) = self.object_store() else {
                    return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                };

                store
                    .get_bucket_info(input.bucket.as_str(), &BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?;

                let config = BucketVersioningSys::get(input.bucket.as_str())
                    .await
                    .map_err(ApiError::from)?;
                let supports_native_versions = config.enabled() && !versioning_configuration_excludes_keys(&config);
                let mut response = Answered::new(gateway_dto::GetBucketVersioningOutput {
                    status: config.status.map(gateway_dto::Status::custom),
                    ..Default::default()
                });
                if supports_native_versions {
                    response.headers.insert(
                        rustfs_utils::http::REPLICA_VERSION_ADOPTION_HEADER,
                        http::HeaderValue::from_static(rustfs_utils::http::REPLICA_VERSION_ADOPTION_VALUE),
                    );
                }
                Ok(response)
            },
            tracing::debug_span!("execute_get_bucket_versioning"),
        )
        .boxed()
    }

    /// Stores the versioning configuration prepared by the request edge.
    #[instrument(level = "debug", skip(self, envelope, prepared))]
    pub(crate) async fn execute_put_bucket_versioning(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
        prepared: S3Result<PersistedVersioningConfiguration>,
    ) -> S3Result<gateway_dto::PutBucketVersioningOutput> {
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::PutBucketVersioning, StatusCode::OK, |envelope| {
                async move {
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    let versioning_configuration = prepared?;
                    validate_bucket_versioning_update(bucket, &versioning_configuration).await?;

                    let data = serialize_config(&versioning_configuration)?;
                    let updated_at =
                        update_bucket_config_for_incarnation(bucket, BUCKET_VERSIONING_CONFIG, data, expected_incarnation_id)
                            .await
                            .map_err(ApiError::from)?;

                    let mut item = sr_bucket_meta_item(bucket.to_owned(), "version-config", updated_at);
                    item.versioning = Some(
                        serialize_config(&versioning_configuration)
                            .and_then(|bytes| String::from_utf8(bytes).map_err(to_internal_error))?,
                    );
                    publish_versioning_configuration(bucket, item, request_context, None).await;
                    Ok(gateway_dto::PutBucketVersioningOutput::default())
                }
                .boxed()
            })
            .await
        }
        .boxed()
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn validate_bucket_versioning_update_rejects_invalid_status_before_metadata_lookup() {
        let config = PersistedVersioningConfiguration {
            status: Some("Invalid".to_owned()),
            ..Default::default()
        };

        let err = validate_bucket_versioning_update("unregistered-test-bucket", &config)
            .await
            .expect_err("an invalid string-backed versioning status must be rejected before persistence");

        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    async fn validate_bucket_versioning_update_rejects_excessive_excluded_prefix_count() {
        let prefixes = (0..=MAX_EXCLUDED_PREFIXES)
            .map(|i| Some(format!("tmp-{i}/")))
            .collect::<Vec<_>>();
        let config = PersistedVersioningConfiguration {
            status: Some("Enabled".to_owned()),
            excluded_prefixes: Some(prefixes),
            ..Default::default()
        };

        let err = validate_bucket_versioning_update("unregistered-test-bucket", &config)
            .await
            .expect_err("excessive excluded prefix count must be rejected before persistence");

        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    }

    #[tokio::test]
    async fn validate_bucket_versioning_update_rejects_oversized_excluded_prefix() {
        let config = PersistedVersioningConfiguration {
            status: Some("Enabled".to_owned()),
            excluded_prefixes: Some(vec![Some("*".repeat(MAX_EXCLUDED_PREFIX_BYTES + 1))]),
            ..Default::default()
        };

        let err = validate_bucket_versioning_update("unregistered-test-bucket", &config)
            .await
            .expect_err("oversized excluded prefix must be rejected before persistence");

        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    }

    #[test]
    fn validate_versioning_configuration_shape_accepts_bounded_excluded_prefixes() {
        let at_limit_count = PersistedVersioningConfiguration {
            status: Some("Enabled".to_owned()),
            excluded_prefixes: Some((0..MAX_EXCLUDED_PREFIXES).map(|i| Some(format!("tmp-{i}/"))).collect()),
            ..Default::default()
        };
        validate_versioning_configuration_shape(&at_limit_count).expect("max allowed excluded prefix count should pass");

        let at_limit_len = PersistedVersioningConfiguration {
            status: Some("Enabled".to_owned()),
            excluded_prefixes: Some(vec![Some("a".repeat(MAX_EXCLUDED_PREFIX_BYTES))]),
            ..Default::default()
        };
        validate_versioning_configuration_shape(&at_limit_len).expect("max allowed excluded prefix length should pass");
    }

    #[test]
    fn versioning_configuration_has_object_lock_incompatible_settings_rejects_suspended() {
        let config = PersistedVersioningConfiguration {
            status: Some("Suspended".to_owned()),
            ..Default::default()
        };

        assert!(versioning_configuration_has_object_lock_incompatible_settings(&config));
    }

    #[test]
    fn versioning_configuration_has_object_lock_incompatible_settings_rejects_exclude_folders() {
        let config = PersistedVersioningConfiguration {
            exclude_folders: Some(true),
            ..Default::default()
        };

        assert!(versioning_configuration_has_object_lock_incompatible_settings(&config));
    }

    #[test]
    fn versioning_configuration_has_object_lock_incompatible_settings_rejects_excluded_prefixes() {
        let config = PersistedVersioningConfiguration {
            excluded_prefixes: Some(vec![Some("archive/".to_string())]),
            ..Default::default()
        };

        assert!(versioning_configuration_has_object_lock_incompatible_settings(&config));
    }

    #[tokio::test]
    async fn execute_get_bucket_versioning_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::GetBucketVersioningInput {
            bucket: rustfs_gateway_types::BucketName::new("test-bucket").expect("valid bucket name"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase.execute_get_bucket_versioning(input).await.unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }
}
