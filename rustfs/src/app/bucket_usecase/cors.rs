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

//! Bucket CORS configuration use-case operations.

use super::*;
use rustfs_gateway_types::cors_tagging::parse_cors;
use rustfs_gateway_types::persistence::serialize_cors_dto;

const EVENT_SITE_REPLICATION_BUCKET_CORS_HOOK_FAILED: &str = "site_replication_bucket_cors_hook_failed";

impl DefaultBucketUsecase {
    /// Removes the CORS document of `input.bucket`; audited as an audit-only operation.
    ///
    /// # Errors
    ///
    /// `InternalError` when the store is not initialized or the access phase left no mutation
    /// snapshot; the storage error of the bucket lookup or of the write.
    #[instrument(level = "debug", skip(self, envelope, input))]
    pub async fn execute_delete_bucket_cors(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::DeleteBucketCorsInput,
    ) -> rustfs_s3_types::S3Result<gateway_dto::DeleteBucketCorsOutput> {
        // The audit entry records 200, as on main; the wire answer is the operation's 204.
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::DeleteBucketCors, StatusCode::OK, |envelope| {
                async move {
                    let bucket = input.bucket.as_str();
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    let Some(store) = self.object_store() else {
                        return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                    };

                    store
                        .get_bucket_info(bucket, &BucketOptions::default())
                        .await
                        .map_err(ApiError::from)?;

                    let updated = delete_bucket_config_for_incarnation(bucket, BUCKET_CORS_CONFIG, expected_incarnation_id)
                        .await
                        .map_err(ApiError::from)?;
                    publish_bucket_cors(bucket, None, updated, request_context).await;

                    Ok(gateway_dto::DeleteBucketCorsOutput::default())
                }
                .boxed()
            })
            .await
        }
        .boxed()
        .await
    }

    /// Returns the stored bucket CORS configuration after checking the bucket exists.
    ///
    /// # Errors
    ///
    /// Returns `InternalError` if the store is uninitialized, `NoSuchCORSConfiguration`
    /// if the configuration is absent, or the storage error from either lookup.
    pub fn execute_get_bucket_cors<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<PersistedCorsConfiguration>> {
        tracing::Instrument::instrument(
            async move {
                let Some(store) = self.object_store() else {
                    return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                };

                store
                    .get_bucket_info(bucket, &BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?;

                let cors_configuration = match metadata_sys::get_cors_config(bucket).await {
                    Ok((config, _)) => config,
                    Err(err) => {
                        if err == StorageError::ConfigNotFound {
                            return Err(rustfs_s3_types::s3_error!(
                                NoSuchCORSConfiguration,
                                "The CORS configuration does not exist"
                            ));
                        }
                        warn!(
                            component = LOG_COMPONENT_APP,
                            subsystem = LOG_SUBSYSTEM_BUCKET,
                            event = "bucket_cors_config_load_failed",
                            bucket = %bucket,
                            error = ?err,
                            "Failed to load bucket CORS configuration"
                        );
                        return Err(ApiError::from(err).into());
                    }
                };

                Ok(cors_configuration)
            },
            tracing::debug_span!("execute_get_bucket_cors"),
        )
        .boxed()
    }

    /// Stores the CORS document of `input.bucket` with the persisted writer; audited as an
    /// audit-only operation.
    ///
    /// # Errors
    ///
    /// `InternalError` when the store is not initialized or the access phase left no mutation
    /// snapshot; the storage error of the bucket lookup; `InvalidRequest` or `InvalidArgument` for
    /// invalid CORS rules; `MalformedXML` for missing rule members or an unreadable document.
    #[instrument(level = "debug", skip(self, envelope, input))]
    pub async fn execute_put_bucket_cors(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::PutBucketCorsInput,
    ) -> rustfs_s3_types::S3Result<gateway_dto::PutBucketCorsOutput> {
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::PutBucketCors, StatusCode::OK, |envelope| {
                async move {
                    let bucket = input.bucket.as_str();
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    let Some(store) = self.object_store() else {
                        return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                    };

                    store
                        .get_bucket_info(bucket, &BucketOptions::default())
                        .await
                        .map_err(ApiError::from)?;

                    let document = encode_bucket_cors(&input.cors_configuration)?;
                    let updated = update_bucket_config_for_incarnation(
                        bucket,
                        BUCKET_CORS_CONFIG,
                        document.as_bytes().to_vec(),
                        expected_incarnation_id,
                    )
                    .await
                    .map_err(ApiError::from)?;
                    publish_bucket_cors(bucket, Some(document), updated, request_context).await;

                    Ok(gateway_dto::PutBucketCorsOutput::default())
                }
                .boxed()
            })
            .await
        }
        .boxed()
        .await
    }
}

fn encode_bucket_cors(configuration: &gateway_dto::CorsConfiguration) -> rustfs_s3_types::S3Result<String> {
    rustfs_gateway::validate_cors(configuration).map_err(|rejection| {
        let Ok(code) = rejection.code().as_str().parse::<S3ErrorCode>();
        S3Error::with_message(code, rejection.reason())
    })?;
    let configuration =
        parse_cors(&serialize_cors_dto(configuration)).map_err(|err| rustfs_s3_types::s3_error!(MalformedXML, "{err}"))?;
    String::from_utf8(serialize_config(&configuration)?).map_err(to_internal_error)
}

pub(crate) async fn replace_bucket_cors(
    envelope: &RequestEnvelope,
    bucket: &str,
    snapshot: &metadata_sys::BucketSettingsSnapshot,
    configuration: Option<gateway_dto::CorsConfiguration>,
) -> rustfs_s3_types::S3Result<time::OffsetDateTime> {
    let document = configuration.as_ref().map(encode_bucket_cors).transpose()?;
    let data = document.as_deref().unwrap_or_default().as_bytes().to_vec();
    let updated = snapshot.replace_cors(data).await.map_err(|error| match error {
        StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => {
            let mut error = S3Error::new(S3ErrorCode::Custom("EtagMismatch".into()));
            error.set_status_code(StatusCode::CONFLICT);
            error
        }
        StorageError::InvalidArgument(_, _, message) => rustfs_s3_types::s3_error!(InvalidArgument, "{message}"),
        _ => rustfs_s3_types::s3_error!(ServiceUnavailable, "bucket CORS update could not be confirmed"),
    })?;
    publish_bucket_cors(bucket, document, updated, envelope.request_context().cloned()).await;
    Ok(updated)
}

async fn publish_bucket_cors(
    bucket: &str,
    document: Option<String>,
    updated: time::OffsetDateTime,
    request_context: Option<request_context::RequestContext>,
) {
    let operation = if document.is_some() {
        "put bucket cors"
    } else {
        "delete bucket cors"
    };
    notify_bucket_metadata_reload(bucket.to_owned(), operation, request_context, false).await;
    let mut item = sr_bucket_meta_item(bucket.to_owned(), "cors-config");
    item.cors = document;
    item.updated_at = Some(updated);
    if site_replication_bucket_meta_hook(item).await.is_err() {
        warn!(
            event = EVENT_SITE_REPLICATION_BUCKET_CORS_HOOK_FAILED,
            component = LOG_COMPONENT_APP,
            subsystem = LOG_SUBSYSTEM_BUCKET,
            bucket = %bucket,
            "Site replication bucket CORS hook failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::bucket_usecase::test_support::{gateway_bucket, owned_envelope};
    use http::Method;

    #[tokio::test]
    async fn execute_delete_bucket_cors_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::DeleteBucketCorsInput {
            bucket: gateway_bucket("test-bucket"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_delete_bucket_cors(owned_envelope(Method::DELETE), input)
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_get_bucket_cors_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase.execute_get_bucket_cors("test-bucket").await.unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_put_bucket_cors_returns_internal_error_when_store_uninitialized() {
        let input = gateway_dto::PutBucketCorsInput {
            bucket: gateway_bucket("test-bucket"),
            ..Default::default()
        };
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_put_bucket_cors(owned_envelope(Method::PUT), input)
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }
}
