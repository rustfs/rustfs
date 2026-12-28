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

//! Browser uploads on the gateway's authorization-before-success-control registration.
//! The gateway owns the form and its response; the owned PutObject use case owns the write.

use super::{GatewayBackend, OpRow, access, handler_error, object_write::retain_until_with_offset};
use crate::app::RequestEnvelope;
use crate::app::object::post_body::{
    PostBodyIntegrity, VerifiedPostArchivePolicy, post_archive_admission_closed, stage_post_archive, stage_post_body,
};
use crate::app::object::post_headers::{
    install_post_archive_form_metadata, post_archive_checksum_headers, post_archive_content_md5, post_checksum_headers,
    post_metadata_headers,
};
use crate::app::object_usecase::{DefaultObjectUsecase, PutObjectWriteInput};
use crate::bucket_engine::dispatch::refuse_unrouted;
use crate::server::ssec_transport::report_plaintext_ssec_form_fields;
use crate::storage_api::server::http::access::access_owned::object_write::{
    PostObjectFormPolicy, PostObjectPolicyFields, PutObjectAuthorization, authorize_post_object, authorize_put_object,
    invalid_post_form_field,
};
use http::HeaderValue;
use rustfs_gateway::{BoxFuture, HandlerError, HandlerResult, Operation, PostObjectHandler, Req, Resp, ServiceBuilder, dto};
use rustfs_io_metrics::record_s3_op;
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::{S3Result, s3_error};
use std::sync::Arc;

pub(super) const ROW: OpRow = OpRow {
    name: dto::PostObject::NAME,
    register,
};

fn register(builder: ServiceBuilder, backend: &Arc<GatewayBackend>) -> ServiceBuilder {
    builder.register_post_object_after_authorization(Arc::clone(backend))
}

pub(crate) struct PostAuthorization {
    envelope: RequestEnvelope,
    archive_policy: Option<VerifiedPostArchivePolicy>,
}

impl PostObjectHandler for GatewayBackend {
    type Authorization = PostAuthorization;

    fn authorize(&self, request: &Req<dto::PostObject>) -> BoxFuture<'_, Result<PostAuthorization, HandlerError>> {
        let admission = access::admit(&self.server_ctx, request.context());
        let archive_policy = if post_archive_admission_closed() {
            None
        } else {
            VerifiedPostArchivePolicy::from_request(request)
        };
        let input = request.input();
        let bucket = input.bucket.as_str().to_owned();
        let key = input.key.as_str().to_owned();
        let expected_owner = input.fields.expected_bucket_owner.clone();
        let form = post_retain_until(request).map(|date| (date, form_policy(&input.fields, date)));
        let form_if_match = is_specific_etag(input.fields.if_match.as_deref());
        let legal_hold = input.fields.object_lock_legal_hold_status.is_some();
        let retention = input.fields.object_lock_mode.is_some() || input.fields.object_lock_retain_until_date.is_some();
        let ssec_form_fields = has_ssec_form_fields(&input.fields);
        Box::pin(async move {
            let mut envelope = admission.await.map_err(handler_error)?;
            let app_ctx = self.server_ctx.app_context();
            if super::resolve_directory_target(app_ctx.as_deref(), &bucket)
                .await
                .map_err(handler_error)?
                .is_some()
            {
                return Err(handler_error(s3_error!(
                    NotImplemented,
                    "PostObject is not supported on S3 Express One Zone directory buckets"
                )));
            }
            if ssec_form_fields {
                report_post_object_plaintext_ssec(&envelope);
            }
            let (retain_until, policy) = form.map_err(handler_error)?;
            // The write evaluates a wire If-Match even when IAM sees the form's projection.
            let wire_if_match = envelope
                .headers()
                .get_all(http::header::IF_MATCH)
                .iter()
                .any(|value| value.to_str().map_or(true, |value| value.trim() != "*"));
            let facts = PutObjectAuthorization {
                bucket: &bucket,
                key: &key,
                version_id: None,
                retain_until,
                specific_etag: form_if_match || wire_if_match,
                legal_hold,
                retention,
                post: true,
            };
            authorize_put_object(&mut envelope, &self.server_ctx, facts, |envelope| {
                policy?.install_gateway(envelope);
                Ok(())
            })
            .await
            .map_err(handler_error)?;
            if let Some(expected) = expected_owner.as_deref()
                && (expected.is_empty() || crate::app::dto_values::owner().id.as_deref() != Some(expected))
            {
                return Err(handler_error(s3_error!(AccessDenied)));
            }
            Ok(PostAuthorization {
                envelope,
                archive_policy,
            })
        })
    }

    fn execute(
        &self,
        authorization: PostAuthorization,
        request: Req<dto::PostObject>,
    ) -> BoxFuture<'_, HandlerResult<dto::PostObject>> {
        Box::pin(async move {
            let PostAuthorization {
                mut envelope,
                archive_policy,
            } = authorization;
            let retain_until = post_retain_until(&request).map_err(handler_error)?;
            let input = request.into_input();
            // The legacy POST hook checks the same form resource after success-control validation.
            authorize_post_object(&mut envelope, input.bucket.as_str(), input.key.as_str(), None)
                .await
                .map_err(handler_error)?;
            record_s3_op(S3Operation::PostObject);
            // A browser upload is never routed to a bucket engine.
            refuse_unrouted(input.bucket.as_str(), dto::PostObject::NAME).map_err(handler_error)?;

            validate_post_kms_fields(&input.fields).map_err(handler_error)?;
            install_post_archive_form_metadata(&mut envelope, &input.metadata).map_err(handler_error)?;
            let extract = crate::app::object::is_put_object_extract_requested(envelope.headers());
            let archive_open = extract && !post_archive_admission_closed();
            let checksum_headers = if archive_open {
                post_archive_checksum_headers(&envelope, &input.fields)
            } else {
                post_checksum_headers(&envelope, &input.fields)
            }
            .map_err(handler_error)?;
            if extract && !archive_open {
                return Err(handler_error(s3_error!(NotImplemented, "POST archive extraction is not supported")));
            }
            let archive_policy = if extract {
                Some(archive_policy.ok_or_else(|| {
                    handler_error(s3_error!(AccessDenied, "A verified POST key policy is required for archive extraction"))
                })?)
            } else {
                None
            };
            if extract && envelope.bind_gateway_post_archive_identity().is_none() {
                return Err(handler_error(s3_error!(InternalError, "The POST archive request identity is missing")));
            }
            let metadata_headers =
                post_metadata_headers(&envelope, input.content_type.as_deref(), input.fields.content_encoding.as_deref())
                    .map_err(handler_error)?;
            let original_generation = envelope
                .take_bucket_generation()
                .ok_or_else(|| handler_error(s3_error!(InternalError, "The POST bucket generation is missing")))?;
            let bucket = input.bucket.as_str().to_owned();
            let key = input.key.as_str().to_owned();
            let policy = form_policy(&input.fields, retain_until).map_err(handler_error)?;
            let specific_etag = is_specific_etag(input.fields.if_match.as_deref())
                || envelope
                    .headers()
                    .get_all(http::header::IF_MATCH)
                    .iter()
                    .any(|value| value.to_str().map_or(true, |value| value.trim() != "*"));
            let legal_hold = input.fields.object_lock_legal_hold_status.is_some();
            let retention = input.fields.object_lock_mode.is_some() || input.fields.object_lock_retain_until_date.is_some();
            // Preflight guards must not hold table publication locks while the
            // client streams. Reauthorize under fresh guards before publication.
            envelope.release_table_publication_guards();
            let mut input = write_input(&envelope, input, retain_until, archive_policy, checksum_headers.as_ref())
                .await
                .map_err(handler_error)?;
            input.metadata_headers = Some(metadata_headers);
            input.checksum_headers = checksum_headers;
            let facts = PutObjectAuthorization {
                bucket: &bucket,
                key: &key,
                version_id: None,
                retain_until,
                specific_etag,
                legal_hold,
                retention,
                post: true,
            };
            authorize_put_object(&mut envelope, &self.server_ctx, facts, |envelope| {
                policy.install_gateway(envelope);
                Ok(())
            })
            .await
            .map_err(handler_error)?;
            // A recreated bucket must not inherit the preflight authorization.
            let generation = envelope
                .bucket_generation()
                .ok_or_else(|| handler_error(s3_error!(InternalError, "The POST bucket generation is missing")))?;
            if generation != &original_generation {
                return Err(handler_error(s3_error!(NoSuchBucket)));
            }
            authorize_post_object(&mut envelope, &bucket, &key, None)
                .await
                .map_err(handler_error)?;
            let output = DefaultObjectUsecase::with_context(self.server_ctx.app_context())
                .execute_put_object(envelope, input)
                .await
                .map_err(handler_error)?;
            let dto = dto::PostObjectOutput {
                e_tag: output.e_tag.as_deref().map(crate::app::dto_values::stored_etag),
                version_id: output.version_id,
            };
            Ok(Resp::new(dto).with_extra_headers(output.headers))
        })
    }
}

fn is_specific_etag(value: Option<&str>) -> bool {
    value.is_some_and(|value| value != "*")
}

// The legacy form grammar preserves raw KMS qualifiers, and the PUT input drops
// the KMS encryption context. Validate every projected qualifier first so an
// unsupported KMS combination cannot fall through to execution.
fn validate_post_kms_fields(fields: &dto::PostObjectFields) -> S3Result<()> {
    let algorithm = fields.server_side_encryption.as_ref().map(|algorithm| algorithm.as_str());
    if matches!(algorithm, None | Some("AES256"))
        && fields.ssekms_key_id.is_none()
        && fields.ssekms_encryption_context.is_none()
        && fields.bucket_key_enabled.is_none()
    {
        return Ok(());
    }
    if fields.ssekms_key_id.as_deref().is_some_and(str::is_empty) {
        return Err(s3_error!(InvalidArgument, "The KMS key ID must not be empty"));
    }

    let channel = rustfs_gateway_core::sse::headers::ManagedChannel {
        algorithm: algorithm.map(Into::into),
        kms_key_id: fields.ssekms_key_id.as_deref().map(Into::into),
        context: fields.ssekms_encryption_context.as_deref().map(Into::into),
        bucket_key_enabled: fields
            .bucket_key_enabled
            .map(|enabled| if enabled { "true" } else { "false" }.into()),
    };
    channel
        .validate()
        .map_err(|_| s3_error!(InvalidArgument, "Invalid server-side encryption parameters for POST Object"))?;
    Ok(())
}

fn has_ssec_form_fields(fields: &dto::PostObjectFields) -> bool {
    fields.sse_customer_algorithm.is_some() || fields.sse_customer_key.is_some() || fields.sse_customer_key_md5.is_some()
}

fn report_post_object_plaintext_ssec(envelope: &RequestEnvelope) -> bool {
    report_plaintext_ssec_form_fields(
        envelope.headers(),
        envelope.native_tls_transport().unwrap_or(false),
        envelope.client_info(),
    )
}

fn post_retain_until(request: &Req<dto::PostObject>) -> S3Result<Option<time::OffsetDateTime>> {
    let Some(date) = request.input().fields.object_lock_retain_until_date.as_ref() else {
        return Ok(None);
    };
    let offset = request
        .context()
        .object_lock_retain_until_offset_seconds()
        .ok_or_else(|| s3_error!(InternalError, "The POST retain-until date is missing its validated offset"))?;
    retain_until_with_offset(Some(date), Some(offset))
}

fn form_policy(fields: &dto::PostObjectFields, retain_until: Option<time::OffsetDateTime>) -> S3Result<PostObjectFormPolicy> {
    PostObjectFormPolicy::new(PostObjectPolicyFields {
        lock_mode: fields.object_lock_mode.as_ref().map(|value| value.as_str()),
        legal_hold: fields.object_lock_legal_hold_status.as_ref().map(|value| value.as_str()),
        retain_until,
        tagging: fields.tagging.as_deref(),
        acl: fields.acl.as_ref().map(|value| value.as_str()),
        storage_class: fields.storage_class.as_ref().map(|value| value.as_str()),
        encryption: fields.server_side_encryption.as_ref().map(|value| value.as_str()),
        kms_key_id: fields.ssekms_key_id.as_deref(),
        bucket_key_enabled: fields
            .bucket_key_enabled
            .map(|enabled| if enabled { "true" } else { "false" }),
        customer_algorithm: fields.sse_customer_algorithm.as_deref(),
        grant_full_control: fields.grant_full_control.as_deref(),
        grant_read: fields.grant_read.as_deref(),
        grant_read_acp: fields.grant_read_acp.as_deref(),
        grant_write_acp: fields.grant_write_acp.as_deref(),
        if_match: fields.if_match.as_deref().map(form_condition).transpose()?,
        if_none_match: fields.if_none_match.as_deref().map(form_condition).transpose()?,
    })
}

fn form_condition(value: &str) -> S3Result<HeaderValue> {
    // The form decoder has already validated its legacy entity-tag grammar.
    let header = if value == "*" || value.starts_with('"') || value.starts_with("W/\"") {
        HeaderValue::from_str(value)
    } else {
        HeaderValue::from_str(&format!("\"{value}\""))
    };
    header.map_err(|_| invalid_post_form_field())
}

fn write_input<'a>(
    envelope: &'a RequestEnvelope,
    input: dto::PostObjectInput,
    retain_until: Option<time::OffsetDateTime>,
    archive_policy: Option<VerifiedPostArchivePolicy>,
    checksum_headers: Option<&'a http::HeaderMap>,
) -> BoxFuture<'a, S3Result<PutObjectWriteInput>> {
    Box::pin(async move {
        let dto::PostObjectInput {
            bucket,
            key,
            body,
            content_length,
            content_type,
            metadata,
            fields,
        } = input;
        let body = body.into_body();
        let (body, length, post_archive) = if let Some(policy) = archive_policy {
            let content_md5 = post_archive_content_md5(envelope, &fields)?;
            let integrity = PostBodyIntegrity::for_archive(
                checksum_headers.cloned().unwrap_or_else(|| envelope.headers().clone()),
                content_md5,
                crate::app::storage_api::object_usecase::options::get_content_sha256_with_query(
                    envelope.headers(),
                    envelope.uri().query(),
                ),
            );
            let archive = stage_post_archive(envelope, bucket.as_str(), key.as_str(), body, integrity, policy).await?;
            (None, None, Some(archive))
        } else {
            let (body, length) = match content_length {
                Some(length) => {
                    let length = i64::try_from(length).map_err(|_| s3_error!(EntityTooLarge, "The object is too large"))?;
                    (body, length)
                }
                None => {
                    // An empty object writer can complete without polling the replay. Verify
                    // claims on the original file stream before publication in that case too.
                    let md5 = post_archive_content_md5(envelope, &fields)?;
                    let headers = checksum_headers.unwrap_or_else(|| envelope.headers());
                    let checked = if md5.is_some() || headers.keys().any(|name| name.as_str().starts_with("x-amz-checksum-")) {
                        Some(PostBodyIntegrity::for_archive(headers.clone(), md5, None))
                    } else {
                        None
                    };
                    stage_post_body(envelope, bucket.as_str(), key.as_str(), body, checked).await?
                }
            };
            (Some(body), Some(length), None)
        };

        Ok(PutObjectWriteInput {
            bucket: bucket.as_str().to_owned(),
            key: key.as_str().to_owned(),
            body,
            post_archive,
            content_length: length,
            metadata: Some(metadata.into_iter().collect()),
            specific_if_none_match: is_specific_etag(fields.if_none_match.as_deref()),
            object_lock_retain_until_date: retain_until,
            cache_control: fields.cache_control,
            content_disposition: fields.content_disposition,
            content_encoding: fields.content_encoding,
            content_language: fields.content_language,
            content_type,
            expires: fields.expires.map(|value| value.as_str().to_owned()),
            tagging: fields.tagging,
            server_side_encryption: fields.server_side_encryption.map(|value| value.as_str().to_owned()),
            sse_customer_algorithm: fields.sse_customer_algorithm,
            sse_customer_key: fields.sse_customer_key.map(|value| value.expose_secret().to_owned()),
            sse_customer_key_md5: fields.sse_customer_key_md5,
            ssekms_key_id: fields.ssekms_key_id,
            bucket_key_enabled: fields.bucket_key_enabled,
            content_md5: fields.content_md5,
            object_lock_legal_hold_status: fields.object_lock_legal_hold_status.map(|value| value.as_str().to_owned()),
            object_lock_mode: fields.object_lock_mode.map(|value| value.as_str().to_owned()),
            storage_class: fields.storage_class.map(|value| value.as_str().to_owned()),
            website_redirect_location: fields.website_redirect_location,
            checksum_algorithm: fields.checksum_algorithm.map(|value| value.as_str().to_owned()),
            checksum_crc32: fields.checksum_crc32,
            checksum_crc32c: fields.checksum_crc32c,
            checksum_crc64nvme: fields.checksum_crc64nvme,
            checksum_sha1: fields.checksum_sha1,
            checksum_sha256: fields.checksum_sha256,
            ..Default::default()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::RequestHead;
    use crate::server::ssec_transport::METRIC_SSEC_PLAINTEXT_REQUESTS_TOTAL;
    use crate::shared_types::NativeTlsTransport;
    use http::{Extensions, HeaderMap, Method};
    use rustfs_trusted_proxies::{ClientInfo, ValidationMode};
    use std::net::IpAddr;

    fn envelope(headers: HeaderMap, native_tls: Option<bool>, client_info: Option<ClientInfo>) -> RequestEnvelope {
        let mut extensions = Extensions::new();
        if let Some(tls) = native_tls {
            extensions.insert(NativeTlsTransport(tls));
        }
        if let Some(info) = client_info {
            extensions.insert(info);
        }
        RequestEnvelope::from_parts(
            RequestHead {
                method: Method::POST,
                uri: "/bucket".parse().expect("POST URI"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        )
    }

    fn proxied(proto: &str) -> ClientInfo {
        ClientInfo::from_trusted_proxy(
            IpAddr::from([203, 0, 113, 10]),
            None,
            Some(proto.to_owned()),
            IpAddr::from([10, 0, 0, 1]),
            1,
            ValidationMode::Lenient,
            Vec::new(),
        )
    }

    #[test]
    fn has_ssec_form_fields_detects_any_customer_key_field() {
        assert!(!has_ssec_form_fields(&dto::PostObjectFields::default()));

        let with_algo = dto::PostObjectFields {
            sse_customer_algorithm: Some("AES256".to_owned()),
            ..Default::default()
        };
        assert!(has_ssec_form_fields(&with_algo));

        let with_key = dto::PostObjectFields {
            sse_customer_key: Some(rustfs_gateway_types::SseCustomerKey::from_wire("a2V5")),
            ..Default::default()
        };
        assert!(has_ssec_form_fields(&with_key));

        let with_md5 = dto::PostObjectFields {
            sse_customer_key_md5: Some("bWQ1".to_owned()),
            ..Default::default()
        };
        assert!(has_ssec_form_fields(&with_md5));
    }

    #[test]
    fn form_policy_projects_bucket_key_form_field_without_wire_bleed() {
        for (value, expected) in [(Some(true), Some("true")), (Some(false), Some("false")), (None, None)] {
            let mut headers = HeaderMap::new();
            headers.insert("x-amz-server-side-encryption-bucket-key-enabled", http::HeaderValue::from_static("true"));
            let mut req = envelope(headers, Some(false), None);
            let fields = dto::PostObjectFields {
                bucket_key_enabled: value,
                ..Default::default()
            };
            form_policy(&fields, None)
                .expect("form policy should project")
                .install_gateway(&mut req);
            let projected = &req.post_object_policy_headers().expect("projected headers").0;
            assert_eq!(
                projected
                    .get("x-amz-server-side-encryption-bucket-key-enabled")
                    .and_then(|value| value.to_str().ok()),
                expected,
                "form bucket_key_enabled={value:?}"
            );
        }
    }

    #[test]
    fn post_object_plaintext_ssec_reports_only_plaintext_form_uploads() {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            let plain = envelope(HeaderMap::new(), Some(false), None);
            assert!(report_post_object_plaintext_ssec(&plain));

            let tls = envelope(HeaderMap::new(), Some(true), None);
            assert!(!report_post_object_plaintext_ssec(&tls));

            let proxy_https = envelope(HeaderMap::new(), Some(false), Some(proxied("https")));
            assert!(!report_post_object_plaintext_ssec(&proxy_https));

            let mut with_header = HeaderMap::new();
            with_header.insert(
                rustfs_utils::http::headers::AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM,
                HeaderValue::from_static("AES256"),
            );
            let header_and_form = envelope(with_header, Some(false), None);
            assert!(!report_post_object_plaintext_ssec(&header_and_form));
        });

        let count = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .find(|(key, _, _, _)| key.key().name() == METRIC_SSEC_PLAINTEXT_REQUESTS_TOTAL)
            .map_or(0, |(_, _, _, value)| match value {
                metrics_util::debugging::DebugValue::Counter(count) => count,
                other => panic!("unexpected metric value: {other:?}"),
            });
        assert_eq!(count, 1, "only the single plaintext form upload without SSE-C headers must be counted");
    }
}
