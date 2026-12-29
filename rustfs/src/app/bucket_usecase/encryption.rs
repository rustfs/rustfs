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

//! Bucket default-encryption use-case operations.

use super::*;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};

const EVENT_SITE_REPLICATION_BUCKET_ENCRYPTION_HOOK_FAILED: &str = "site_replication_bucket_encryption_hook_failed";

/// Refuse a default-encryption configuration the write path could not honour
/// as written. `bucket_default_write_sse` falls back to AES256 for an unknown algorithm,
/// which would make GetBucketEncryption advertise a scheme the write path cannot use.
fn validate_bucket_encryption_configuration(config: &PersistedBucketEncryptionConfiguration) -> S3Result<()> {
    if config.rules.is_empty() {
        return Err(S3Error::with_message(
            S3ErrorCode::MalformedXML,
            "ServerSideEncryptionConfiguration must contain at least one Rule".to_string(),
        ));
    }
    for rule in &config.rules {
        let Some(by_default) = rule.apply_server_side_encryption_by_default.as_ref() else {
            return Err(S3Error::with_message(
                S3ErrorCode::MalformedXML,
                "Rule must contain ApplyServerSideEncryptionByDefault".to_string(),
            ));
        };
        let names_kms_key = by_default.kms_master_key_id.as_deref().is_some_and(|id| !id.is_empty());
        match by_default.sse_algorithm.as_str() {
            "aws:kms" => {}
            "AES256" if names_kms_key => {
                return Err(S3Error::with_message(
                    S3ErrorCode::InvalidArgument,
                    "KMSMasterKeyID can only be specified when SSEAlgorithm is aws:kms".to_string(),
                ));
            }
            "AES256" => {}
            other => {
                return Err(S3Error::with_message(
                    S3ErrorCode::MalformedXML,
                    format!("SSEAlgorithm {other} is not supported; expected AES256 or aws:kms"),
                ));
            }
        }
    }
    Ok(())
}

async fn prepare_bucket_encryption(config: &mut PersistedBucketEncryptionConfiguration) -> S3Result<()> {
    validate_bucket_encryption_configuration(config)?;

    // Keep the resolved default key visible to S3 clients that use its presence to distinguish SSE-KMS.
    if let Some(rule) = config.rules.first_mut()
        && let Some(by_default) = rule.apply_server_side_encryption_by_default.as_mut()
        && by_default.sse_algorithm == "aws:kms"
        && by_default.kms_master_key_id.as_deref().is_none_or(str::is_empty)
    {
        let service = current_encryption_service()
            .await
            .ok_or_else(|| s3_error!(InternalError, "KMS service not initialized"))?;
        let key = service
            .get_default_key_id()
            .filter(|key| !key.is_empty())
            .ok_or_else(|| s3_error!(InternalError, "KMS default key not configured"))?;
        by_default.kms_master_key_id = Some(key.clone());
    }
    Ok(())
}

pub(crate) async fn replace_bucket_encryption(
    envelope: &RequestEnvelope,
    bucket: &str,
    snapshot: &metadata_sys::BucketSettingsSnapshot,
    mut config: Option<PersistedBucketEncryptionConfiguration>,
) -> S3Result<time::OffsetDateTime> {
    let document = if let Some(config) = config.as_mut() {
        if snapshot.metadata().is_some_and(|row| row.engine_config().is_some()) {
            return Err(s3_error!(
                InvalidRequest,
                "buckets bound to an engine do not support server-side encryption"
            ));
        }
        prepare_bucket_encryption(config).await?;
        Some(String::from_utf8(serialize_config(config)?).map_err(to_internal_error)?)
    } else {
        None
    };
    let updated = snapshot
        .replace_encryption(document.as_deref().unwrap_or_default().as_bytes().to_vec())
        .await
        .map_err(|error| match error {
            StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => {
                let mut error = S3Error::new(S3ErrorCode::Custom("EtagMismatch".into()));
                error.set_status_code(StatusCode::CONFLICT);
                error
            }
            _ => s3_error!(ServiceUnavailable, "bucket encryption update could not be confirmed"),
        })?;

    let operation = if document.is_some() {
        "put bucket encryption"
    } else {
        "delete bucket encryption"
    };
    notify_bucket_metadata_reload(bucket.to_owned(), operation, envelope.request_context().cloned(), false).await;
    let mut item = sr_bucket_meta_item(bucket.to_owned(), "sse-config", updated);
    item.sse_config = document;
    if site_replication_bucket_meta_hook(item).await.is_err() {
        warn!(
            event = EVENT_SITE_REPLICATION_BUCKET_ENCRYPTION_HOOK_FAILED,
            component = LOG_COMPONENT_APP,
            subsystem = LOG_SUBSYSTEM_BUCKET,
            bucket = %bucket,
            "Site replication bucket encryption hook failed"
        );
    }
    Ok(updated)
}

impl DefaultBucketUsecase {
    pub(crate) async fn execute_delete_bucket_encryption(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
    ) -> rustfs_s3_types::S3Result<()> {
        RequestEnvelope::audit_only_operation(envelope, S3Operation::DeleteBucketEncryption, StatusCode::NO_CONTENT, |envelope| {
            async move {
                let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                let request_context = envelope.request_context().cloned();

                let Some(store) = self.object_store() else {
                    return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
                };

                store
                    .get_bucket_info(bucket, &BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?;

                let updated_at = delete_bucket_config_for_incarnation(bucket, BUCKET_SSECONFIG, expected_incarnation_id)
                    .await
                    .map_err(ApiError::from)?;

                notify_bucket_metadata_reload(bucket.to_owned(), "delete bucket encryption", request_context, false).await;

                let item = sr_bucket_meta_item(bucket.to_owned(), "sse-config", updated_at);
                if let Err(err) = site_replication_bucket_meta_hook(item).await {
                    warn!(bucket = %bucket, error = ?err, "site replication bucket encryption delete hook failed");
                }

                Ok(())
            }
            .boxed()
        })
        .await
    }

    /// Returns the stored bucket encryption configuration after checking the bucket exists.
    ///
    /// # Errors
    ///
    /// Returns `InternalError` if the store is uninitialized, `ServerSideEncryptionConfigurationNotFoundError`
    /// if the configuration is absent, or the storage error from either lookup.
    pub fn execute_get_bucket_encryption<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<PersistedBucketEncryptionConfiguration>> {
        async move {
            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };

            store
                .get_bucket_info(bucket, &BucketOptions::default())
                .await
                .map_err(ApiError::from)?;

            let server_side_encryption_configuration = match metadata_sys::get_sse_config(bucket).await {
                Ok((cfg, _)) => cfg,
                Err(err) => {
                    if err == StorageError::ConfigNotFound {
                        return Err(rustfs_s3_types::s3_error!(
                            ServerSideEncryptionConfigurationNotFoundError,
                            "The server-side encryption configuration was not found."
                        ));
                    }
                    warn!(
                        component = LOG_COMPONENT_APP,
                        subsystem = LOG_SUBSYSTEM_BUCKET,
                        event = "bucket_sse_config_load_failed",
                        bucket = %bucket,
                        error = ?err,
                        "Failed to load bucket SSE configuration"
                    );
                    return Err(ApiError::from(err).into());
                }
            };

            Ok(server_side_encryption_configuration)
        }
        .boxed()
    }

    pub(crate) async fn execute_put_bucket_encryption(
        &self,
        envelope: RequestEnvelope,
        bucket: &str,
        prepared: rustfs_s3_types::S3Result<PersistedBucketEncryptionConfiguration>,
    ) -> rustfs_s3_types::S3Result<()> {
        async move {
            RequestEnvelope::audit_only_operation(envelope, S3Operation::PutBucketEncryption, StatusCode::OK, |envelope| {
                async move {
                    let expected_incarnation_id = bucket_config_mutation_incarnation(&envelope, bucket)?;
                    let request_context = envelope.request_context().cloned();

                    let mut server_side_encryption_configuration = prepared?;
                    prepare_bucket_encryption(&mut server_side_encryption_configuration).await?;

                    let Some(store) = self.object_store() else {
                        return Err(s3_error!(InternalError, "Not init"));
                    };

                    store
                        .get_bucket_info(bucket, &BucketOptions::default())
                        .await
                        .map_err(ApiError::from)?;

                    let data = serialize_config(&server_side_encryption_configuration)?;
                    let updated_at =
                        update_bucket_config_for_incarnation(bucket, BUCKET_SSECONFIG, data, expected_incarnation_id)
                            .await
                            .map_err(ApiError::from)?;

                    notify_bucket_metadata_reload(bucket.to_owned(), "put bucket encryption", request_context, false).await;

                    let mut item = sr_bucket_meta_item(bucket.to_owned(), "sse-config", updated_at);
                    item.sse_config = Some(
                        serialize_config(&server_side_encryption_configuration)
                            .and_then(|bytes| String::from_utf8(bytes).map_err(to_internal_error))?,
                    );
                    if let Err(err) = site_replication_bucket_meta_hook(item).await {
                        warn!(bucket = %bucket, error = ?err, "site replication bucket encryption hook failed");
                    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::bucket_usecase::test_support::owned_envelope;
    use http::Method;
    use rustfs_gateway_types::persistence::{
        PersistedBucketEncryptionConfiguration as ServerSideEncryptionConfiguration,
        PersistedBucketEncryptionRule as ServerSideEncryptionRule, PersistedEncryptionByDefault as ServerSideEncryptionByDefault,
    };

    fn sse_config(rules: Vec<ServerSideEncryptionRule>) -> ServerSideEncryptionConfiguration {
        ServerSideEncryptionConfiguration { rules }
    }

    fn sse_rule(algorithm: &str, kms_key_id: Option<&str>) -> ServerSideEncryptionRule {
        ServerSideEncryptionRule {
            apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                sse_algorithm: algorithm.to_string(),
                kms_master_key_id: kms_key_id.map(|id| id.to_string()),
            }),
            blocked_encryption_types: None,
            bucket_key_enabled: None,
        }
    }

    /// The stored configuration must be one the write path honours as written:
    /// only AES256 and aws:kms exist, and a key id belongs to aws:kms alone.

    #[test]
    fn put_bucket_encryption_refuses_configurations_the_write_path_cannot_honour() {
        validate_bucket_encryption_configuration(&sse_config(vec![sse_rule("AES256", None)])).expect("AES256 is valid");
        validate_bucket_encryption_configuration(&sse_config(vec![sse_rule("aws:kms", Some("bucket-key"))]))
            .expect("aws:kms with a key is valid");
        validate_bucket_encryption_configuration(&sse_config(vec![sse_rule("aws:kms", None)]))
            .expect("aws:kms without a key is valid (the default key is filled in)");
        validate_bucket_encryption_configuration(&sse_config(vec![sse_rule("AES256", Some(""))]))
            .expect("an empty key id on AES256 is how some clients spell 'none'");

        let unknown = validate_bucket_encryption_configuration(&sse_config(vec![sse_rule("AES128", None)]))
            .expect_err("AES128 is not an algorithm this server encrypts with");
        assert_eq!(*unknown.code(), S3ErrorCode::MalformedXML);

        let misplaced = validate_bucket_encryption_configuration(&sse_config(vec![sse_rule("AES256", Some("bucket-key"))]))
            .expect_err("a key id only makes sense for aws:kms");
        assert_eq!(*misplaced.code(), S3ErrorCode::InvalidArgument);

        let empty = validate_bucket_encryption_configuration(&sse_config(Vec::new())).expect_err("no rule, no default");
        assert_eq!(*empty.code(), S3ErrorCode::MalformedXML);

        let bare_rule = validate_bucket_encryption_configuration(&sse_config(vec![ServerSideEncryptionRule {
            apply_server_side_encryption_by_default: None,
            blocked_encryption_types: None,
            bucket_key_enabled: None,
        }]))
        .expect_err("a rule without ApplyServerSideEncryptionByDefault configures nothing");
        assert_eq!(*bare_rule.code(), S3ErrorCode::MalformedXML);

        // A second rule is checked too, so a malformed one cannot hide behind a valid first rule.
        let second_bad =
            validate_bucket_encryption_configuration(&sse_config(vec![sse_rule("AES256", None), sse_rule("garbage", None)]))
                .expect_err("every rule is validated");
        assert_eq!(*second_bad.code(), S3ErrorCode::MalformedXML);
    }

    #[tokio::test]
    async fn execute_get_bucket_encryption_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase.execute_get_bucket_encryption("test-bucket").await.unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_put_bucket_encryption_returns_internal_error_when_store_uninitialized() {
        // A well-formed rule, so the request reaches the store lookup instead
        // of being refused by configuration validation first.
        let bucket = "test-bucket";
        let configuration = gateway_dto::ServerSideEncryptionConfiguration {
            rules: vec![gateway_dto::ServerSideEncryptionRule {
                apply_server_side_encryption_by_default: Some(gateway_dto::ServerSideEncryptionByDefault {
                    sse_algorithm: gateway_dto::SseAlgorithm::AES256,
                    kms_master_key_id: None,
                }),
                ..Default::default()
            }],
        };
        let xml = rustfs_gateway_types::persistence::serialize_bucket_encryption_dto(&configuration).expect("encode SSE-S3");
        let prepared = rustfs_gateway_types::persistence::parse_bucket_encryption(&xml).expect("parse SSE-S3");
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_put_bucket_encryption(owned_envelope(Method::PUT), bucket, Ok(prepared))
            .await
            .unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::InternalError);

        let err = usecase
            .execute_put_bucket_encryption(
                owned_envelope(Method::PUT),
                bucket,
                Ok(PersistedBucketEncryptionConfiguration { rules: vec![] }),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::MalformedXML);
    }
}
