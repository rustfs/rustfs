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

//! ListMultipartUploads and ListParts.

use super::*;
use crate::app::RequestEnvelope;
use crate::app::dto_values;
use crate::app::storage_api::multipart_usecase::contract::multipart::ListMultipartsInfo;
pub(crate) use crate::app::storage_api::multipart_usecase::contract::multipart::ListPartsInfo;
use crate::app::storage_api::multipart_usecase::contract::multipart::ListPartsOwner;
use crate::app::storage_api::multipart_usecase::storage_class::effective_class;
use futures::{FutureExt as _, future::BoxFuture};
use rustfs_gateway_types::dto as gateway_dto;
use rustfs_gateway_types::{BucketName, ObjectKey, RecordedUpload, UploadIdClaim, resolve_upload_async};
use rustfs_s3_types::S3Result;
use rustfs_s3_types::{S3Error, S3ErrorCode};

pub(crate) enum ListPartsTarget {
    #[allow(dead_code)]
    Legacy { bucket: String, key: String, upload_id: String },
    Gateway {
        bucket: BucketName,
        key: ObjectKey,
        upload_id: UploadIdClaim,
    },
}

impl ListPartsTarget {
    fn resource(&self) -> (&str, &str) {
        match self {
            Self::Legacy { bucket, key, .. } => (bucket, key),
            Self::Gateway { bucket, key, .. } => (bucket.as_str(), key.as_str()),
        }
    }
}

pub(crate) struct ListPartsFields {
    pub(crate) target: ListPartsTarget,
    pub(crate) part_number_marker: Option<String>,
    pub(crate) max_parts: Option<i32>,
}

struct RecordedListParts {
    owner: ListPartsOwner,
    page: ListPartsInfo,
}

impl RecordedUpload for RecordedListParts {
    fn bucket(&self) -> &str {
        &self.owner.bucket
    }

    fn key(&self) -> &str {
        &self.owner.object
    }
}

fn resolve_list_parts<'a, F>(
    upload_id: &'a UploadIdClaim,
    bucket: &'a BucketName,
    key: &'a ObjectKey,
    lookup: impl FnOnce(&'a str) -> F + Send + 'a,
) -> BoxFuture<'a, S3Result<ListPartsInfo>>
where
    F: Future<Output = Result<ListPartsInfo, StorageError>> + Send + 'a,
{
    async move {
        let (_, record) = resolve_upload_async(upload_id, bucket, key, |id| async move {
            let mut page = lookup(id).await?;
            Ok::<_, StorageError>(page.recorded_owner.take().map(|owner| RecordedListParts { owner, page }))
        })
        .await
        .map_err(multipart_upload_api_error)?
        .map_err(|refusal| S3Error::with_message(S3ErrorCode::NoSuchUpload, refusal.reason()))?;
        Ok(record.page)
    }
    .boxed()
}

impl DefaultMultipartUsecase {
    /// One page of ListMultipartUploads: the uploads of the bucket's current incarnation.
    ///
    /// # Errors
    ///
    /// `InvalidRequest` for an upload capability query on this operation; `InvalidArgument` for a
    /// key marker outside the prefix or a page size outside `1..=1000`; `InternalError` when the
    /// bucket generation captured at authorization does not match or the store is not
    /// initialized; otherwise the store's error.
    pub fn execute_list_multipart_uploads<'a>(
        &'a self,
        envelope: RequestEnvelope,
        input: gateway_dto::ListMultipartUploadsInput,
    ) -> BoxFuture<'a, rustfs_s3_types::S3Result<gateway_dto::ListMultipartUploadsOutput>> {
        async move {
            reject_presigned_multipart_max_total_object_size_for_other_operation(
                envelope.headers(),
                envelope.uri().query(),
                envelope.verified_sigv4().is_some(),
            )?;
            reject_presigned_put_max_content_length_for_other_operation(
                envelope.headers(),
                envelope.uri().query(),
                envelope.verified_presigned().is_some(),
            )?;
            let bucket = input.bucket.as_str();
            let mut opts = ObjectOptions::default();
            apply_bucket_generation_guard(&envelope, bucket, &mut opts)?;
            let ListMultipartUploadsParams {
                prefix,
                key_marker,
                max_uploads,
            } = parse_list_multipart_uploads_params(input.prefix, input.key_marker, input.max_uploads)?;
            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };

            // `apply_bucket_generation_guard` tolerates a missing guard (only the access phase
            // installs one), so resolve the current generation rather than failing the request.
            // Listing is filtered by this value, so a stale one simply hides foreign-incarnation
            // uploads, as intended.
            let expected_incarnation_id = match opts.expected_bucket_incarnation_id {
                Some(incarnation_id) => incarnation_id,
                None => store.bucket_incarnation_id_from_disk(bucket).await.map_err(ApiError::from)?,
            };

            let result = match envelope.table_list_access() {
                Some(access) => {
                    table_list_isolation::list_multipart_uploads(
                        store.clone(),
                        access,
                        table_list_isolation::ListMultipartUploadsRequest {
                            bucket,
                            prefix: &prefix,
                            key_marker: key_marker.as_deref(),
                            upload_id_marker: input.upload_id_marker.as_deref(),
                            delimiter: input.delimiter.as_deref(),
                            max_uploads,
                            expected_incarnation_id,
                        },
                    )
                    .await?
                }
                None => store
                    .list_multipart_uploads_for_bucket_incarnation(
                        bucket,
                        &prefix,
                        key_marker,
                        input.upload_id_marker,
                        input.delimiter,
                        max_uploads,
                        expected_incarnation_id,
                    )
                    .await
                    .map_err(ApiError::from)?,
            };

            list_multipart_uploads_output(bucket, prefix, result, input.encoding_type)
        }
        .boxed()
    }

    pub(crate) fn execute_list_parts<'a>(
        &'a self,
        envelope: RequestEnvelope,
        fields: ListPartsFields,
    ) -> BoxFuture<'a, S3Result<ListPartsInfo>> {
        async move {
            reject_presigned_multipart_max_total_object_size_for_other_operation(
                envelope.headers(),
                envelope.uri().query(),
                envelope.verified_sigv4().is_some(),
            )?;
            reject_presigned_put_max_content_length_for_other_operation(
                envelope.headers(),
                envelope.uri().query(),
                envelope.verified_presigned().is_some(),
            )?;
            let (bucket, key) = fields.target.resource();
            let mut opts = ObjectOptions::default();
            apply_bucket_generation_guard(&envelope, bucket, &mut opts)?;
            reject_veeam_sosapi_mutation(|| self.object_store(), bucket, key).await?;

            let marker = fields
                .part_number_marker
                .as_deref()
                .map(|marker| {
                    marker
                        .parse::<i32>()
                        .map_err(|_| rustfs_s3_types::s3_error!(InvalidArgument, "invalid query: part-number-marker: {marker}"))
                })
                .transpose()?;
            let params = parse_list_parts_params_with_aws_bounds(marker, fields.max_parts)?;

            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };

            match &fields.target {
                ListPartsTarget::Legacy { upload_id, .. } => store
                    .list_object_parts(bucket, key, upload_id, params.part_number_marker, params.max_parts, &opts)
                    .await
                    .map_err(multipart_upload_api_error),
                ListPartsTarget::Gateway {
                    bucket: bucket_name,
                    key: object_key,
                    upload_id,
                } => {
                    let store = &store;
                    let opts = &opts;
                    resolve_list_parts(upload_id, bucket_name, object_key, |id| async move {
                        store
                            .list_object_parts(bucket, key, id, params.part_number_marker, params.max_parts, opts)
                            .await
                    })
                    .await
                }
            }
        }
        .boxed()
    }
}

/// The ListMultipartUploads answer for one page the store returned, raw: `encoding-type=url` is
/// the writing edge's.
///
/// # Errors
///
/// `InternalError` for a stored bucket name or key the answer cannot carry.
fn list_multipart_uploads_output(
    bucket: &str,
    prefix: String,
    result: ListMultipartsInfo,
    encoding_type: Option<gateway_dto::EncodingType>,
) -> rustfs_s3_types::S3Result<gateway_dto::ListMultipartUploadsOutput> {
    let mut uploads = Vec::with_capacity(result.uploads.len());
    if !result.uploads.is_empty() {
        let owner = dto_values::owner();
        let initiator = gateway_dto::Initiator {
            id: owner.id.clone(),
            display_name: owner.display_name.clone(),
        };
        for mut upload in result.uploads {
            let key = rustfs_gateway_types::ObjectKey::new(upload.object).map_err(|rejection| {
                rustfs_s3_types::S3Error::with_message(
                    rustfs_s3_types::S3ErrorCode::InternalError,
                    format!("a stored object key the gateway cannot represent: {rejection}"),
                )
            })?;
            uploads.push(gateway_dto::MultipartUpload {
                key: Some(key),
                upload_id: Some(upload.upload_id),
                version_id: None,
                initiated: upload.initiated.map(dto_values::timestamp),
                checksum_algorithm: upload
                    .user_defined
                    .remove(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM)
                    .filter(|value| !value.is_empty())
                    .map(gateway_dto::ChecksumAlgorithm::custom),
                checksum_type: upload
                    .user_defined
                    .remove(rustfs_rio::RUSTFS_MULTIPART_CHECKSUM_TYPE)
                    .filter(|value| !value.is_empty())
                    .map(gateway_dto::ChecksumType::custom),
                storage_class: Some(gateway_dto::StorageClass::custom(
                    effective_class(upload.user_defined.get(AMZ_STORAGE_CLASS).map(String::as_str), None).to_owned(),
                )),
                owner: Some(owner.clone()),
                initiator: Some(initiator.clone()),
            });
        }
    }
    Ok(gateway_dto::ListMultipartUploadsOutput {
        bucket: dto_values::stored_bucket_name(bucket)?,
        prefix: Some(prefix),
        delimiter: result.delimiter.filter(|value| !value.is_empty()),
        key_marker: result.key_marker,
        upload_id_marker: result.upload_id_marker,
        next_key_marker: result.next_key_marker,
        next_upload_id_marker: result.next_upload_id_marker,
        // The parser clamps max-uploads to 1000 before the store sees it, so the echo and page agree.
        max_uploads: i32::try_from(result.max_uploads).unwrap_or(i32::MAX),
        is_truncated: result.is_truncated,
        uploads,
        common_prefixes: result
            .common_prefixes
            .into_iter()
            .map(|prefix| gateway_dto::CommonPrefix { prefix })
            .collect(),
        encoding_type,
        ..Default::default()
    })
}

#[cfg(test)]
mod parts_tests;

#[cfg(test)]
mod tests {
    use super::super::test_support::*;
    use super::*;
    use crate::app::storage_api::multipart_usecase::contract::multipart::MultipartInfo;

    fn uploads_input(
        prefix: Option<&str>,
        key_marker: Option<&str>,
        max_uploads: Option<i32>,
    ) -> gateway_dto::ListMultipartUploadsInput {
        gateway_dto::ListMultipartUploadsInput {
            bucket: rustfs_gateway_types::BucketName::new("bucket").expect("bucket"),
            prefix: prefix.map(str::to_owned),
            key_marker: key_marker.map(str::to_owned),
            max_uploads,
            ..Default::default()
        }
    }

    async fn list_uploads(input: gateway_dto::ListMultipartUploadsInput) -> rustfs_s3_types::S3Error {
        make_usecase()
            .execute_list_multipart_uploads(owned_envelope(Method::GET), input)
            .await
            .expect_err("refused")
    }

    #[tokio::test]
    async fn execute_list_multipart_uploads_returns_internal_error_when_store_uninitialized() {
        let err = list_uploads(uploads_input(None, None, None)).await;
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_list_multipart_uploads_rejects_invalid_key_marker_before_store_lookup() {
        let err = list_uploads(uploads_input(Some("prefix/"), Some("other/key"), None)).await;
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("Invalid key marker"));
    }

    #[tokio::test]
    async fn execute_list_multipart_uploads_rejects_negative_max_uploads_before_store_lookup() {
        let err = list_uploads(uploads_input(None, None, Some(-1))).await;
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("Argument max-uploads must be an integer between 0 and 2147483647"));
    }

    /// The answer carries stored values raw; `encoding-type=url` is the writing edge's.
    #[test]
    fn list_multipart_uploads_output_maps_uploads_and_prefixes_raw() {
        let raw = "dir a/file+b%\u{e9}";
        let result = ListMultipartsInfo {
            delimiter: Some("/".to_owned()),
            key_marker: Some(raw.to_owned()),
            upload_id_marker: Some("upload+id%".to_owned()),
            next_key_marker: Some(raw.to_owned()),
            next_upload_id_marker: Some("next+id%".to_owned()),
            max_uploads: 1000,
            is_truncated: true,
            uploads: vec![MultipartInfo {
                object: raw.to_owned(),
                upload_id: "upload+id%".to_owned(),
                initiated: Some(time::OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            }],
            common_prefixes: vec!["prefix-a/".to_owned(), raw.to_owned()],
            ..Default::default()
        };

        let output = list_multipart_uploads_output("bucket-a", raw.to_owned(), result, Some(gateway_dto::EncodingType::URL))
            .expect("a representable page");

        assert_eq!(output.bucket.as_str(), "bucket-a");
        assert_eq!(output.prefix.as_deref(), Some(raw));
        assert_eq!(output.delimiter.as_deref(), Some("/"));
        assert_eq!(output.key_marker.as_deref(), Some(raw));
        assert_eq!(output.next_key_marker.as_deref(), Some(raw));
        assert_eq!(output.upload_id_marker.as_deref(), Some("upload+id%"));
        assert_eq!(output.next_upload_id_marker.as_deref(), Some("next+id%"));
        assert_eq!(output.max_uploads, 1000);
        assert!(output.is_truncated);
        assert_eq!(output.encoding_type.as_ref().map(|encoding| encoding.as_str()), Some("url"));
        let upload = &output.uploads[0];
        assert!(upload.checksum_algorithm.is_none());
        assert!(upload.checksum_type.is_none());
        assert_eq!(upload.key.as_ref().map(rustfs_gateway_types::ObjectKey::as_str), Some(raw));
        assert_eq!(upload.upload_id.as_deref(), Some("upload+id%"));
        assert!(upload.version_id.is_none());
        assert_eq!(upload.initiated, Some(dto_values::timestamp(time::OffsetDateTime::UNIX_EPOCH)));
        assert_eq!(
            upload.owner.as_ref().and_then(|owner| owner.id.as_deref()),
            dto_values::owner().id.as_deref()
        );
        assert_eq!(
            upload.initiator.as_ref().and_then(|initiator| initiator.id.as_deref()),
            dto_values::owner().id.as_deref()
        );
        let prefixes: Vec<_> = output.common_prefixes.iter().map(|prefix| prefix.prefix.as_str()).collect();
        assert_eq!(prefixes, ["prefix-a/", raw]);
    }

    #[test]
    fn an_empty_upload_delimiter_is_omitted() {
        let info = ListMultipartsInfo {
            delimiter: Some(String::new()),
            ..Default::default()
        };
        let output = list_multipart_uploads_output("bucket-a", String::new(), info, None).expect("a flat page");
        assert_eq!(output.delimiter, None);
    }

    #[test]
    fn list_multipart_uploads_output_keeps_absent_markers_absent() {
        let output = list_multipart_uploads_output("bucket-a", String::new(), ListMultipartsInfo::default(), None)
            .expect("a representable page");

        assert_eq!(output.prefix.as_deref(), Some(""));
        assert_eq!((output.delimiter, output.key_marker, output.next_key_marker), (None, None, None));
        assert!(output.uploads.is_empty());
        assert!(output.common_prefixes.is_empty());
    }

    async fn list_parts_refusal(marker: Option<&str>, max_parts: Option<i32>) -> S3Error {
        let fields = ListPartsFields {
            target: ListPartsTarget::Legacy {
                bucket: "bucket".to_owned(),
                key: "object".to_owned(),
                upload_id: "upload-id".to_owned(),
            },
            part_number_marker: marker.map(str::to_owned),
            max_parts,
        };
        make_usecase()
            .execute_list_parts(owned_envelope(Method::GET), fields)
            .await
            .expect_err("refused")
    }

    #[tokio::test]
    async fn execute_list_parts_returns_internal_error_when_store_uninitialized() {
        let err = list_parts_refusal(None, None).await;
        assert_eq!(err.code(), &S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn execute_list_parts_rejects_negative_part_number_marker_before_store_lookup() {
        let err = list_parts_refusal(Some("-1"), Some(0)).await;
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(
            err.message(),
            Some("Argument part-number-marker must be an integer between 0 and 2147483647")
        );
    }

    #[tokio::test]
    async fn execute_list_parts_rejects_negative_max_parts_before_store_lookup() {
        let err = list_parts_refusal(None, Some(-1)).await;
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("Argument max-parts must be an integer between 0 and 2147483647"));
    }

    #[tokio::test]
    async fn execute_list_parts_accepts_aws_max_parts_boundaries() {
        for max_parts in [0, 1001, i32::MAX] {
            let err = list_parts_refusal(None, Some(max_parts)).await;
            assert_eq!(
                err.code(),
                &S3ErrorCode::InternalError,
                "max-parts {max_parts} must reach the store lookup"
            );
        }
    }
}
