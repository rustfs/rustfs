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

//! GetPart execution against real active and completed multipart state.

use super::*;
use crate::app::RequestEnvelope;
use crate::app::gating_test_env::{run_large_stack_test, shared_gating_ambient, shared_gating_ecstore};
use crate::app::multipart_usecase::get_part::map_active_part_error;
use crate::app::multipart_usecase::test_support::{Method, owned_envelope};
use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
use http::{HeaderMap, HeaderValue, StatusCode};
use http_body_util::BodyExt as _;
use rustfs_gateway_stream::ByteStream;
use rustfs_gateway_types::dto as gateway_dto;
use rustfs_gateway_types::{BucketName, ObjectKey, RangeSpec, UploadIdClaim};

fn get_part_input(bucket: &str, key: &str, upload_id: &str, part_number: i32, range: Option<&str>) -> gateway_dto::GetPartInput {
    gateway_dto::GetPartInput {
        bucket: BucketName::new(bucket).expect("fixture bucket"),
        key: ObjectKey::new(key).expect("fixture key"),
        range: range.map(RangeSpec::new),
        upload_id: UploadIdClaim::from_wire(upload_id),
        part_number,
        ..Default::default()
    }
}

async fn body_bytes(body: ByteStream) -> Vec<u8> {
    let mut body = body.into_body();
    let mut bytes = Vec::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.expect("part body frame");
        if let Ok(data) = frame.into_data() {
            bytes.extend_from_slice(&data);
        }
    }
    bytes
}

async fn get_part(
    usecase: &DefaultMultipartUsecase,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: i32,
    range: Option<&str>,
) -> S3Result<crate::app::Answered<gateway_dto::GetPartOutput>> {
    get_part_with_headers(usecase, bucket, key, upload_id, part_number, range, HeaderMap::new()).await
}

async fn get_part_with_headers(
    usecase: &DefaultMultipartUsecase,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: i32,
    range: Option<&str>,
    headers: HeaderMap,
) -> S3Result<crate::app::Answered<gateway_dto::GetPartOutput>> {
    usecase
        .execute_get_part(
            path_envelope_with_headers(Method::GET, bucket, key, headers),
            get_part_input(bucket, key, upload_id, part_number, range),
        )
        .await
}

async fn get_part_with_checksum_mode(
    usecase: &DefaultMultipartUsecase,
    bucket: &str,
    key: &str,
    upload_id: &str,
    range: Option<&str>,
) -> S3Result<crate::app::Answered<gateway_dto::GetPartOutput>> {
    get_part_with_checksum_mode_for_part(usecase, bucket, key, upload_id, 1, range).await
}

async fn get_part_with_checksum_mode_for_part(
    usecase: &DefaultMultipartUsecase,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: i32,
    range: Option<&str>,
) -> S3Result<crate::app::Answered<gateway_dto::GetPartOutput>> {
    let mut input = get_part_input(bucket, key, upload_id, part_number, range);
    input.checksum_mode = Some(gateway_dto::ChecksumMode::ENABLED);
    usecase.execute_get_part(path_envelope(Method::GET, bucket, key), input).await
}

fn path_envelope(method: Method, bucket: &str, key: &str) -> RequestEnvelope {
    path_envelope_with_headers(method, bucket, key, HeaderMap::new())
}

fn path_envelope_with_headers(method: Method, bucket: &str, key: &str, headers: HeaderMap) -> RequestEnvelope {
    let mut extensions = http::Extensions::new();
    extensions.insert(crate::storage::req_info::ReqInfo {
        cred: Some(rustfs_credentials::Credentials::default()),
        is_owner: true,
        ..Default::default()
    });
    RequestEnvelope::from_parts(
        crate::app::RequestHead {
            method,
            uri: format!("/{bucket}/{key}").parse().expect("object URI"),
            headers,
            credentials: None,
            region: None,
            service: None,
        },
        extensions,
    )
}

async fn put_part(store: &ECStore, bucket: &str, key: &str, upload_id: &str, part_number: usize, payload: &[u8]) -> String {
    let mut reader = PutObjReader::from_vec(payload.to_vec());
    store
        .put_object_part(bucket, key, upload_id, part_number, &mut reader, &ObjectOptions::default())
        .await
        .expect("upload multipart part")
        .etag
        .expect("uploaded part has an ETag")
}

async fn upload_checksummed_part(
    usecase: &DefaultMultipartUsecase,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part_number: i32,
    payload: &[u8],
    checksum: &str,
) -> String {
    use rustfs_gateway_stream::Body;

    let mut headers = HeaderMap::new();
    headers.insert("x-amz-checksum-sha256", HeaderValue::from_str(checksum).expect("checksum header"));
    usecase
        .execute_upload_part_with_audit(
            path_envelope_with_headers(Method::PUT, bucket, key, headers),
            UploadPartWriteInput {
                target: UploadPartTarget::Legacy {
                    bucket: bucket.to_owned(),
                    key: key.to_owned(),
                    upload_id: upload_id.to_owned(),
                },
                part_number,
                content_length: Some(payload.len() as i64),
                body: Some(Body::from(Bytes::from(payload.to_vec()))),
                trailing_headers: None,
                frame_trailers: None,
                content_md5: None,
                checksum_algorithm: Some("SHA256".to_owned()),
                checksum_crc32: None,
                checksum_crc32c: None,
                checksum_crc64nvme: None,
                checksum_sha1: None,
                checksum_sha256: Some(checksum.to_owned()),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
            },
        )
        .await
        .expect("upload checksummed part")
        .e_tag
        .expect("uploaded checksummed part has an ETag")
}

#[test]
#[serial_test::serial]
fn get_part_reads_active_and_completed_parts_with_ranges_and_lifecycle_errors() {
    run_large_stack_test("get-part-active-completed", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-{}", Uuid::new_v4().simple());
        let key = "fixture/part.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let upload = store
            .new_multipart_upload(&bucket, key, &ObjectOptions::default())
            .await
            .expect("create active upload");
        let upload_id = upload.upload_id.as_str();
        let part1_etag = put_part(&store, &bucket, key, upload_id, 1, b"abcdefgh").await;
        let part2_etag = put_part(&store, &bucket, key, upload_id, 2, b"1234").await;

        let answered = get_part(&usecase, &bucket, key, upload_id, 1, None)
            .await
            .expect("active part 1");
        assert_eq!(answered.status, None);
        let output = answered.output;
        assert_eq!(output.multipart_upload_status, Some(gateway_dto::MultipartUploadStatus::IN_PROGRESS));
        assert_eq!(output.content_length, Some(8));
        assert_eq!(output.accept_ranges.as_deref(), Some("bytes"));
        assert_eq!(output.content_range, None);
        assert_eq!(output.storage_class.as_ref().map(|class| class.as_str()), Some("STANDARD"));
        assert_eq!(output.e_tag.as_ref().map(|etag| etag.opaque_tag()), Some(part1_etag.trim_matches('"')));
        assert_eq!(output.version_id, None);
        assert_eq!(body_bytes(output.body.expect("part 1 body")).await, b"abcdefgh");

        let ranged = get_part(&usecase, &bucket, key, upload_id, 1, Some("bytes=2-5"))
            .await
            .expect("active ranged part 1");
        assert_eq!(ranged.status, Some(StatusCode::PARTIAL_CONTENT));
        let output = ranged.output;
        assert_eq!(output.content_range.as_deref(), Some("bytes 2-5/8"));
        assert_eq!(output.content_length, Some(4));
        assert_eq!(body_bytes(output.body.expect("ranged body")).await, b"cdef");

        let suffix = get_part(&usecase, &bucket, key, upload_id, 1, Some("bytes=-3"))
            .await
            .expect("active suffix part 1");
        assert_eq!(suffix.status, Some(StatusCode::PARTIAL_CONTENT));
        let output = suffix.output;
        assert_eq!(output.content_range.as_deref(), Some("bytes 5-7/8"));
        assert_eq!(body_bytes(output.body.expect("suffix body")).await, b"fgh");

        let invalid = get_part(&usecase, &bucket, key, upload_id, 1, Some("bytes=99-100"))
            .await
            .expect_err("unsatisfiable range");
        assert_eq!(invalid.code(), &S3ErrorCode::InvalidRange);
        assert_eq!(invalid.status_code(), Some(StatusCode::RANGE_NOT_SATISFIABLE));
        assert_eq!(invalid.message(), Some("The requested range is not satisfiable"));

        for bad_part in [0, 10001] {
            let invalid = get_part(&usecase, &bucket, key, upload_id, bad_part, None)
                .await
                .expect_err("part number outside 1..=10000");
            assert_eq!(invalid.code(), &S3ErrorCode::InvalidArgument);
            assert_eq!(invalid.message(), Some("Part number must be an integer between 1 and 10000, inclusive"));
        }

        let missing = get_part(&usecase, &bucket, key, upload_id, 3, None)
            .await
            .expect_err("missing active part");
        assert_eq!(missing.code().as_str(), "NoSuchPart");
        assert_eq!(missing.status_code(), Some(StatusCode::NOT_FOUND));
        assert_eq!(missing.message(), Some("The specified part does not exist."));

        for (bad_bucket, bad_key, bad_id) in [
            (bucket.as_str(), "other/key", upload_id),
            (bucket.as_str(), key, "not-the-upload-id"),
        ] {
            let refused = get_part(&usecase, bad_bucket, bad_key, bad_id, 1, None)
                .await
                .expect_err("foreign upload is not readable");
            assert_eq!(refused.code(), &S3ErrorCode::NoSuchUpload);
            assert_eq!(
                refused.message(),
                Some(
                    "The specified upload does not exist. The upload ID may be invalid, or the upload may have been aborted or deleted."
                )
            );
        }

        // Replacing a part before completion serves the replacement bytes and ETag.
        let replacement_etag = put_part(&store, &bucket, key, upload_id, 1, b"ABCDEFGH").await;
        let replaced = get_part(&usecase, &bucket, key, upload_id, 1, Some("bytes=1-3"))
            .await
            .expect("replaced active part");
        assert_eq!(body_bytes(replaced.output.body.expect("replacement body")).await, b"BCD");
        assert_eq!(
            replaced.output.e_tag.as_ref().map(|etag| etag.opaque_tag()),
            Some(replacement_etag.trim_matches('"'))
        );

        store
            .clone()
            .complete_multipart_upload(
                &bucket,
                key,
                upload_id,
                // Complete only the small final part: non-final parts must meet
                // the 5 MiB S3 minimum, and this fixture exercises range reads.
                vec![CompletePart {
                    part_num: 2,
                    etag: Some(part2_etag.clone()),
                    ..Default::default()
                }],
                &ObjectOptions::default(),
            )
            .await
            .expect("complete upload");

        let completed = get_part(&usecase, &bucket, key, upload_id, 2, None)
            .await
            .expect("completed part 2");
        let output = completed.output;
        assert_eq!(output.multipart_upload_status, Some(gateway_dto::MultipartUploadStatus::COMPLETED));
        assert_eq!(output.content_length, Some(4));
        assert_eq!(output.content_range, None);
        assert_eq!(output.e_tag.as_ref().map(|etag| etag.opaque_tag()), Some(part2_etag.trim_matches('"')));
        assert_eq!(body_bytes(output.body.expect("completed body")).await, b"1234");

        let completed_range = get_part(&usecase, &bucket, key, upload_id, 2, Some("bytes=1-2"))
            .await
            .expect("completed ranged part");
        assert_eq!(completed_range.status, Some(StatusCode::PARTIAL_CONTENT));
        let output = completed_range.output;
        assert_eq!(output.content_range.as_deref(), Some("bytes 1-2/4"));
        assert_eq!(body_bytes(output.body.expect("completed ranged body")).await, b"23");

        let completed_missing = get_part(&usecase, &bucket, key, upload_id, 3, None)
            .await
            .expect_err("completed upload lacks part 3");
        assert_eq!(completed_missing.code().as_str(), "NoSuchPart");
        assert_eq!(completed_missing.status_code(), Some(StatusCode::NOT_FOUND));

        // An unversioned overwrite removes the completed upload identity.
        let mut overwrite = PutObjReader::from_vec(b"replacement object".to_vec());
        store
            .put_object(&bucket, key, &mut overwrite, &ObjectOptions::default())
            .await
            .expect("overwrite completed object");
        let overwritten = get_part(&usecase, &bucket, key, upload_id, 2, None)
            .await
            .expect_err("overwritten completed upload");
        assert_eq!(overwritten.code(), &S3ErrorCode::NoSuchUpload);

        let aborted = store
            .new_multipart_upload(&bucket, "aborted-key", &ObjectOptions::default())
            .await
            .expect("create upload to abort");
        store
            .abort_multipart_upload(&bucket, "aborted-key", &aborted.upload_id, &ObjectOptions::default())
            .await
            .expect("abort upload");
        let refused = get_part(&usecase, &bucket, "aborted-key", &aborted.upload_id, 1, None)
            .await
            .expect_err("aborted upload is gone");
        assert_eq!(refused.code(), &S3ErrorCode::NoSuchUpload);
    });
}

#[test]
#[serial_test::serial]
fn get_part_reports_version_ids_and_keeps_completed_version_readable_after_overwrite() {
    run_large_stack_test("get-part-versioned", || async {
        let store = shared_gating_ecstore().await;
        let ambient = shared_gating_ambient().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(ambient));
        let bucket = format!("get-part-versioned-{}", Uuid::new_v4().simple());
        let key = "versioned-part";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create versioned test bucket");
        crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
            .execute_put_bucket_versioning(
                owned_envelope(Method::PUT),
                &bucket,
                Ok(rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                    status: Some("Enabled".to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .expect("enable versioning");
        let create = CreateMultipartUploadFields {
            bucket: bucket.clone(),
            key: key.to_owned(),
            metadata: None,
            tagging: None,
            storage_class: None,
            server_side_encryption: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            ssekms_key_id: None,
            bucket_key_enabled: None,
            object_lock_legal_hold_status: None,
            object_lock_mode: None,
            object_lock_retain_until_date: None,
        };
        let created = usecase
            .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
            .await
            .expect("create versioned upload");
        let upload_id = created.upload_id;
        let version_id = created.version_id.expect("versioned create returns a version id");
        let part_etag = put_part(&store, &bucket, key, &upload_id, 1, b"versioned").await;

        let active = get_part(&usecase, &bucket, key, &upload_id, 1, None)
            .await
            .expect("active versioned part");
        assert_eq!(active.output.version_id.as_deref(), Some(version_id.as_str()));
        assert_eq!(body_bytes(active.output.body.expect("active versioned body")).await, b"versioned");

        store
            .clone()
            .complete_multipart_upload(
                &bucket,
                key,
                &upload_id,
                vec![CompletePart {
                    part_num: 1,
                    etag: Some(part_etag),
                    ..Default::default()
                }],
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("complete versioned upload");

        let mut overwrite = PutObjReader::from_vec(b"new current version".to_vec());
        store
            .put_object(
                &bucket,
                key,
                &mut overwrite,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("write a newer version");

        let completed = get_part(&usecase, &bucket, key, &upload_id, 1, None)
            .await
            .expect("completed historical version stays readable by upload id");
        let output = completed.output;
        assert_eq!(output.multipart_upload_status, Some(gateway_dto::MultipartUploadStatus::COMPLETED));
        assert_eq!(output.version_id.as_deref(), Some(version_id.as_str()));
        assert_eq!(body_bytes(output.body.expect("completed versioned body")).await, b"versioned");
    });
}

#[test]
#[serial_test::serial]
fn upload_part_emits_part_uploaded_notification_with_part_identity() {
    run_large_stack_test("get-part-part-uploaded-event", || async {
        use crate::app::storage_api::multipart_usecase::helper::MutationCompletionProbe;
        use rustfs_gateway_stream::Body;

        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("part-event-{}", Uuid::new_v4().simple());
        let key = "eventful/key";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let upload = store
            .new_multipart_upload(&bucket, key, &ObjectOptions::default())
            .await
            .expect("create upload");
        let upload_id = upload.upload_id.clone();
        let probe = MutationCompletionProbe::install(&bucket);

        let output = usecase
            .execute_upload_part_with_audit(
                path_envelope(Method::PUT, &bucket, key),
                UploadPartWriteInput {
                    target: UploadPartTarget::Legacy {
                        bucket: bucket.clone(),
                        key: key.to_owned(),
                        upload_id: upload_id.clone(),
                    },
                    part_number: 1,
                    content_length: Some(3),
                    body: Some(Body::from(Bytes::from_static(b"abc"))),
                    trailing_headers: None,
                    frame_trailers: None,
                    content_md5: None,
                    checksum_algorithm: None,
                    checksum_crc32: None,
                    checksum_crc32c: None,
                    checksum_crc64nvme: None,
                    checksum_sha1: None,
                    checksum_sha256: None,
                    sse_customer_algorithm: None,
                    sse_customer_key: None,
                    sse_customer_key_md5: None,
                },
            )
            .await
            .expect("upload part emits notification");
        probe.wait_for(1, 1).await;
        let audits = probe.audits.lock().expect("audits");
        assert_eq!(audits.len(), 1);
        assert_eq!(audits[0].api.status.as_deref(), Some("success"));
        let events = probe.events.lock().expect("events");
        assert_eq!(events.len(), 1);
        let event = &events[0];
        assert_eq!(event.event_name, EventName::MultipartUploadPartUploaded);
        assert_eq!(event.bucket_name, bucket);
        assert_eq!(event.object.name, key);
        assert_eq!(event.object.size, 3);
        assert_eq!(event.object.etag, Some("900150983cd24fb0d6963f7d28e17f72".to_owned()));
        assert_eq!(event.object.etag, output.e_tag);
        let multipart = event
            .multipart_upload_event_data
            .as_ref()
            .expect("part event carries multipart upload data");
        assert_eq!(multipart.upload_id, upload_id);
        assert_eq!(multipart.part_number, Some(1));
        assert_eq!(multipart.part_size, Some(3));
        assert_eq!(multipart.part_etag, output.e_tag);
        assert_eq!(output.upload_id, upload_id);
        assert_eq!(output.part_number, 1);
    });
}

#[test]
#[serial_test::serial]
fn get_part_reads_sse_managed_and_ssec_parts_active_and_completed() {
    use rustfs_gateway_stream::Body;
    use rustfs_utils::http::headers::{SSEC_ALGORITHM_HEADER, SSEC_KEY_HEADER, SSEC_KEY_MD5_HEADER};

    run_large_stack_test("get-part-sse", || async {
        let local_sse_master_key = base64_simd::STANDARD.encode_to_string([0x24_u8; 32]);
        temp_env::async_with_vars(
            [
                ("__RUSTFS_SSE_SIMPLE_CMK", None::<String>),
                ("RUSTFS_SSE_S3_MASTER_KEY", Some(local_sse_master_key)),
            ],
            async {
                let store = shared_gating_ecstore().await;
                let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
                let bucket = format!("get-part-sse-{}", Uuid::new_v4().simple());
                store
                    .make_bucket(&bucket, &MakeBucketOptions::default())
                    .await
                    .expect("create test bucket");
                let create_fields = |key: &str, managed: bool| CreateMultipartUploadFields {
                    bucket: bucket.clone(),
                    key: key.to_owned(),
                    metadata: None,
                    tagging: None,
                    storage_class: None,
                    server_side_encryption: managed.then(|| "AES256".to_owned()),
                    sse_customer_algorithm: (!managed).then(|| "AES256".to_owned()),
                    sse_customer_key: None,
                    sse_customer_key_md5: None,
                    ssekms_key_id: None,
                    bucket_key_enabled: None,
                    object_lock_legal_hold_status: None,
                    object_lock_mode: None,
                    object_lock_retain_until_date: None,
                };
                let upload_input = |key: &str, upload_id: &str, part_number: i32, payload: &'static [u8]| UploadPartWriteInput {
                    target: UploadPartTarget::Legacy {
                        bucket: bucket.clone(),
                        key: key.to_owned(),
                        upload_id: upload_id.to_owned(),
                    },
                    part_number,
                    content_length: Some(payload.len() as i64),
                    body: Some(Body::from(Bytes::from_static(payload))),
                    trailing_headers: None,
                    frame_trailers: None,
                    content_md5: None,
                    checksum_algorithm: None,
                    checksum_crc32: None,
                    checksum_crc32c: None,
                    checksum_crc64nvme: None,
                    checksum_sha1: None,
                    checksum_sha256: None,
                    sse_customer_algorithm: None,
                    sse_customer_key: None,
                    sse_customer_key_md5: None,
                };

                let managed_key = "managed-sse-key";
                let managed_payload = b"managed-sse-payload-0123456789";
                let created = usecase
                    .execute_create_multipart_upload(owned_envelope(Method::POST), create_fields(managed_key, true), None)
                    .await
                    .expect("create managed SSE upload");
                let managed_upload_id = created.upload_id;
                let uploaded = usecase
                    .execute_upload_part_with_audit(
                        owned_envelope(Method::PUT),
                        upload_input(managed_key, &managed_upload_id, 1, managed_payload),
                    )
                    .await
                    .expect("upload managed SSE part");
                let active = get_part(&usecase, &bucket, managed_key, &managed_upload_id, 1, None)
                    .await
                    .expect("read active managed SSE part");
                assert_eq!(active.output.server_side_encryption, Some(gateway_dto::ServerSideEncryption::AES256));
                assert_eq!(body_bytes(active.output.body.expect("managed active body")).await, managed_payload);
                let active_range = get_part(&usecase, &bucket, managed_key, &managed_upload_id, 1, Some("bytes=8-12"))
                    .await
                    .expect("read active managed SSE range");
                assert_eq!(active_range.status, Some(StatusCode::PARTIAL_CONTENT));
                let expected_range = format!("bytes 8-12/{}", managed_payload.len());
                assert_eq!(active_range.output.content_range.as_deref(), Some(expected_range.as_str()));
                assert_eq!(body_bytes(active_range.output.body.expect("managed active range body")).await, b"sse-p");
                let complete = completion_input(
                    &bucket,
                    managed_key,
                    &managed_upload_id,
                    vec![completion_part(1, uploaded.e_tag.as_deref())],
                );
                usecase
                    .execute_complete_multipart_upload(owned_envelope(Method::POST), complete)
                    .await
                    .expect("complete managed SSE upload");
                let completed = get_part(&usecase, &bucket, managed_key, &managed_upload_id, 1, None)
                    .await
                    .expect("read completed managed SSE part");
                assert_eq!(
                    completed.output.multipart_upload_status,
                    Some(gateway_dto::MultipartUploadStatus::COMPLETED)
                );
                assert_eq!(completed.output.server_side_encryption, Some(gateway_dto::ServerSideEncryption::AES256));
                assert_eq!(body_bytes(completed.output.body.expect("managed completed body")).await, managed_payload);

                let managed_multi_key = "managed-sse-multipart-key";
                let managed_multi_payload = b"managed-sse-part-two-payload";
                let created = usecase
                    .execute_create_multipart_upload(owned_envelope(Method::POST), create_fields(managed_multi_key, true), None)
                    .await
                    .expect("create managed SSE multi-part upload");
                let managed_multi_id = created.upload_id;
                usecase
                    .execute_upload_part_with_audit(
                        owned_envelope(Method::PUT),
                        upload_input(managed_multi_key, &managed_multi_id, 1, b"managed-sse-part-one"),
                    )
                    .await
                    .expect("upload managed SSE part 1");
                usecase
                    .execute_upload_part_with_audit(
                        owned_envelope(Method::PUT),
                        upload_input(managed_multi_key, &managed_multi_id, 2, managed_multi_payload),
                    )
                    .await
                    .expect("upload managed SSE part 2");
                let active_part2 = get_part(&usecase, &bucket, managed_multi_key, &managed_multi_id, 2, None)
                    .await
                    .expect("read active managed SSE part 2");
                assert_eq!(
                    active_part2.output.server_side_encryption,
                    Some(gateway_dto::ServerSideEncryption::AES256)
                );
                assert_eq!(
                    body_bytes(active_part2.output.body.expect("managed active part 2 body")).await,
                    managed_multi_payload
                );

                let customer_key = "KioqKioqKioqKioqKioqKioqKioqKioqKioqKioqKio=";
                let customer_md5 = "SaaDheEjzuynJH8eW6AEpQ==";
                let ssec_key = "ssec-key";
                let ssec_payload = b"customer-key-payload";
                let mut create = create_fields(ssec_key, false);
                create.sse_customer_key = Some(customer_key.to_owned());
                create.sse_customer_key_md5 = Some(customer_md5.to_owned());
                let created = usecase
                    .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
                    .await
                    .expect("create SSE-C upload");
                let ssec_upload_id = created.upload_id;
                let mut upload = upload_input(ssec_key, &ssec_upload_id, 1, ssec_payload);
                upload.sse_customer_algorithm = Some("AES256".to_owned());
                upload.sse_customer_key = Some(customer_key.to_owned());
                upload.sse_customer_key_md5 = Some(customer_md5.to_owned());
                let uploaded = usecase
                    .execute_upload_part_with_audit(owned_envelope(Method::PUT), upload)
                    .await
                    .expect("upload SSE-C part");
                let missing_key = get_part(&usecase, &bucket, ssec_key, &ssec_upload_id, 1, None)
                    .await
                    .expect_err("SSE-C part requires the customer key");
                assert_eq!(missing_key.code(), &S3ErrorCode::InvalidRequest);
                let mut ssec_headers = HeaderMap::new();
                ssec_headers.insert(SSEC_ALGORITHM_HEADER, HeaderValue::from_static("AES256"));
                ssec_headers.insert(SSEC_KEY_HEADER, HeaderValue::from_static(customer_key));
                ssec_headers.insert(SSEC_KEY_MD5_HEADER, HeaderValue::from_static(customer_md5));
                let active = get_part_with_headers(&usecase, &bucket, ssec_key, &ssec_upload_id, 1, None, ssec_headers.clone())
                    .await
                    .expect("read active SSE-C part");
                assert_eq!(
                    active
                        .headers
                        .get(SSEC_ALGORITHM_HEADER)
                        .and_then(|value| value.to_str().ok()),
                    Some("AES256")
                );
                assert_eq!(
                    active.headers.get(SSEC_KEY_MD5_HEADER).and_then(|value| value.to_str().ok()),
                    Some(customer_md5)
                );
                assert_eq!(body_bytes(active.output.body.expect("SSE-C active body")).await, ssec_payload);

                let ssec_multi_key = "ssec-multipart-key";
                let ssec_multi_payload = b"ssec-part-two-payload";
                let mut create = create_fields(ssec_multi_key, false);
                create.sse_customer_key = Some(customer_key.to_owned());
                create.sse_customer_key_md5 = Some(customer_md5.to_owned());
                let created = usecase
                    .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
                    .await
                    .expect("create SSE-C multi-part upload");
                let ssec_multi_id = created.upload_id;
                for (part_number, payload) in [(1_i32, b"ssec-part-one".as_slice()), (2_i32, ssec_multi_payload.as_slice())] {
                    let mut upload = upload_input(ssec_multi_key, &ssec_multi_id, part_number, payload);
                    upload.sse_customer_algorithm = Some("AES256".to_owned());
                    upload.sse_customer_key = Some(customer_key.to_owned());
                    upload.sse_customer_key_md5 = Some(customer_md5.to_owned());
                    usecase
                        .execute_upload_part_with_audit(owned_envelope(Method::PUT), upload)
                        .await
                        .expect("upload SSE-C multi-part part");
                }
                let missing_key = get_part(&usecase, &bucket, ssec_multi_key, &ssec_multi_id, 2, None)
                    .await
                    .expect_err("SSE-C part 2 requires the customer key");
                assert_eq!(missing_key.code(), &S3ErrorCode::InvalidRequest);
                let active_part2 =
                    get_part_with_headers(&usecase, &bucket, ssec_multi_key, &ssec_multi_id, 2, None, ssec_headers.clone())
                        .await
                        .expect("read active SSE-C part 2");
                assert_eq!(
                    active_part2
                        .headers
                        .get(SSEC_ALGORITHM_HEADER)
                        .and_then(|value| value.to_str().ok()),
                    Some("AES256")
                );
                assert_eq!(
                    active_part2
                        .headers
                        .get(SSEC_KEY_MD5_HEADER)
                        .and_then(|value| value.to_str().ok()),
                    Some(customer_md5)
                );
                assert_eq!(
                    body_bytes(active_part2.output.body.expect("SSE-C active part 2 body")).await,
                    ssec_multi_payload
                );

                let mut complete =
                    completion_input(&bucket, ssec_key, &ssec_upload_id, vec![completion_part(1, uploaded.e_tag.as_deref())]);
                complete.sse_customer_algorithm = Some("AES256".to_owned());
                complete.sse_customer_key = Some(rustfs_gateway_types::SseCustomerKey::new(customer_key.to_owned()));
                complete.sse_customer_key_md5 = Some(customer_md5.to_owned());
                usecase
                    .execute_complete_multipart_upload(owned_envelope(Method::POST), complete)
                    .await
                    .expect("complete SSE-C upload");
                let completed =
                    get_part_with_headers(&usecase, &bucket, ssec_key, &ssec_upload_id, 1, Some("bytes=9-13"), ssec_headers)
                        .await
                        .expect("read completed SSE-C range");
                assert_eq!(completed.status, Some(StatusCode::PARTIAL_CONTENT));
                assert_eq!(
                    completed
                        .headers
                        .get(SSEC_ALGORITHM_HEADER)
                        .and_then(|value| value.to_str().ok()),
                    Some("AES256")
                );
                assert_eq!(body_bytes(completed.output.body.expect("SSE-C completed range body")).await, b"key-p");
            },
        )
        .await;
    });
}

#[test]
#[serial_test::serial]
fn get_part_reads_compressed_parts_active_and_completed() {
    use rustfs_gateway_stream::Body;
    use rustfs_utils::CompressionAlgorithm;
    use rustfs_utils::http::SUFFIX_COMPRESSION;

    run_large_stack_test("get-part-compressed", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-compressed-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let key = "compressed-part";
        let payload = vec![b'a'; 4096];
        let upload = store
            .new_multipart_upload(
                &bucket,
                key,
                &ObjectOptions {
                    user_defined: HashMap::from([(
                        SUFFIX_COMPRESSION.to_owned(),
                        compression_metadata_value(CompressionAlgorithm::default()),
                    )]),
                    ..Default::default()
                },
            )
            .await
            .expect("create compressed upload");
        let upload_id = upload.upload_id;
        let uploaded = usecase
            .execute_upload_part_with_audit(
                owned_envelope(Method::PUT),
                UploadPartWriteInput {
                    target: UploadPartTarget::Legacy {
                        bucket: bucket.clone(),
                        key: key.to_owned(),
                        upload_id: upload_id.clone(),
                    },
                    part_number: 1,
                    content_length: Some(payload.len() as i64),
                    body: Some(Body::from(Bytes::from(payload.clone()))),
                    trailing_headers: None,
                    frame_trailers: None,
                    content_md5: None,
                    checksum_algorithm: None,
                    checksum_crc32: None,
                    checksum_crc32c: None,
                    checksum_crc64nvme: None,
                    checksum_sha1: None,
                    checksum_sha256: None,
                    sse_customer_algorithm: None,
                    sse_customer_key: None,
                    sse_customer_key_md5: None,
                },
            )
            .await
            .expect("upload compressed part");

        let active = get_part(&usecase, &bucket, key, &upload_id, 1, None)
            .await
            .expect("read active compressed part");
        assert_eq!(active.output.content_length, Some(4096));
        assert_eq!(body_bytes(active.output.body.expect("compressed active body")).await, payload);
        let active_range = get_part(&usecase, &bucket, key, &upload_id, 1, Some("bytes=10-19"))
            .await
            .expect("read active compressed range");
        assert_eq!(active_range.output.content_range.as_deref(), Some("bytes 10-19/4096"));
        assert_eq!(
            body_bytes(active_range.output.body.expect("compressed active range")).await,
            vec![b'a'; 10]
        );

        store
            .clone()
            .complete_multipart_upload(
                &bucket,
                key,
                &upload_id,
                vec![CompletePart {
                    part_num: 1,
                    etag: uploaded.e_tag.clone(),
                    ..Default::default()
                }],
                &ObjectOptions::default(),
            )
            .await
            .expect("complete compressed upload");
        let completed = get_part(&usecase, &bucket, key, &upload_id, 1, None)
            .await
            .expect("read completed compressed part");
        assert_eq!(
            completed.output.multipart_upload_status,
            Some(gateway_dto::MultipartUploadStatus::COMPLETED)
        );
        assert_eq!(completed.output.content_length, Some(4096));
        assert_eq!(body_bytes(completed.output.body.expect("compressed completed body")).await, payload);
        let completed_range = get_part(&usecase, &bucket, key, &upload_id, 1, Some("bytes=10-19"))
            .await
            .expect("read completed compressed range");
        assert_eq!(completed_range.status, Some(StatusCode::PARTIAL_CONTENT));
        assert_eq!(completed_range.output.content_range.as_deref(), Some("bytes 10-19/4096"));
        assert_eq!(
            body_bytes(completed_range.output.body.expect("compressed completed range")).await,
            vec![b'a'; 10]
        );
    });
}

#[test]
fn active_part_missing_or_corrupt_maps_to_internal_error() {
    let corrupt = map_active_part_error(StorageError::PartMissingOrCorrupt);
    assert_eq!(corrupt.code(), &S3ErrorCode::InternalError);
    assert_eq!(corrupt.status_code(), Some(StatusCode::INTERNAL_SERVER_ERROR));
    let missing = map_active_part_error(StorageError::FileNotFound);
    assert_eq!(missing.code().as_str(), "NoSuchPart");
    assert_eq!(missing.status_code(), Some(StatusCode::NOT_FOUND));
}

#[test]
#[serial_test::serial]
fn get_part_completed_version_rejects_current_version_tag_allow_and_version_deny() {
    use crate::app::storage_api::multipart_usecase::authorize_get_part;
    use crate::storage::authorization::tests::fixture::{request, server_context};
    use crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG;
    use rustfs_utils::http::AMZ_OBJECT_TAGGING;

    run_large_stack_test("get-part-reauth-version", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-reauth-{}", Uuid::new_v4().simple());
        let key = "historical-part";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create versioned test bucket");
        crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
            .execute_put_bucket_versioning(
                owned_envelope(Method::PUT),
                &bucket,
                Ok(rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                    status: Some("Enabled".to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .expect("enable versioning");
        let create = CreateMultipartUploadFields {
            bucket: bucket.clone(),
            key: key.to_owned(),
            metadata: None,
            tagging: Some("state=private".to_owned()),
            storage_class: None,
            server_side_encryption: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            ssekms_key_id: None,
            bucket_key_enabled: None,
            object_lock_legal_hold_status: None,
            object_lock_mode: None,
            object_lock_retain_until_date: None,
        };
        let created = usecase
            .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
            .await
            .expect("create versioned upload");
        let upload_id = created.upload_id;
        let version_id = created.version_id.expect("versioned create returns a version id");
        let part_etag = put_part(&store, &bucket, key, &upload_id, 1, b"historical").await;
        store
            .clone()
            .complete_multipart_upload(
                &bucket,
                key,
                &upload_id,
                vec![CompletePart {
                    part_num: 1,
                    etag: Some(part_etag),
                    ..Default::default()
                }],
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("complete versioned upload");

        let mut overwrite = PutObjReader::from_vec(b"new current version".to_vec());
        store
            .put_object(
                &bucket,
                key,
                &mut overwrite,
                &ObjectOptions {
                    versioned: true,
                    user_defined: HashMap::from([(AMZ_OBJECT_TAGGING.to_string(), "state=public".to_string())]),
                    ..Default::default()
                },
            )
            .await
            .expect("write tagged newer version");

        let actions = ["s3:GetObject", "s3:GetIncompleteUpload", "s3:GetObjectVersion"];
        let policy = serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":{"AWS":"*"},
            "Action":actions,
            "Resource":format!("arn:aws:s3:::{bucket}/{key}"),
            "Condition":{"StringEquals":{"s3:ExistingObjectTag/state":"public"}}
        }]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&policy).expect("serialize tag policy"),
            )
            .await
            .expect("publish tag policy");

        let slot = server_context(store.clone());
        let uri = format!("/{bucket}/{key}?uploadId={upload_id}&partNumber=1");
        let envelope = || request(Method::GET).uri(&uri).server_context(&slot).req_info().build();
        let mut first = envelope();
        authorize_get_part(&slot, &mut first, &bucket, key)
            .await
            .expect("early authorization evaluates the current public version tag");
        let denied = usecase
            .execute_get_part(first, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect_err("historical version tag must be re-evaluated before serving the part");
        assert_eq!(denied.code(), &S3ErrorCode::AccessDenied);

        let version_policy = serde_json::json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Principal":{"AWS":"*"},"Action":actions,"Resource":format!("arn:aws:s3:::{bucket}/{key}")},
            {"Effect":"Deny","Principal":{"AWS":"*"},"Action":actions,"Resource":format!("arn:aws:s3:::{bucket}/{key}"),
             "Condition":{"StringEquals":{"s3:versionid":version_id}}}
        ]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&version_policy).expect("serialize version policy"),
            )
            .await
            .expect("publish version policy");
        let mut second = envelope();
        authorize_get_part(&slot, &mut second, &bucket, key)
            .await
            .expect("early authorization does not know the completed version yet");
        let denied = usecase
            .execute_get_part(second, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect_err("s3:versionid deny on the completed version must apply");
        assert_eq!(denied.code(), &S3ErrorCode::AccessDenied);
    });
}

#[test]
#[serial_test::serial]
fn get_part_active_version_reauthorizes_version_conditions() {
    use crate::app::storage_api::multipart_usecase::authorize_get_part;
    use crate::storage::authorization::tests::fixture::{request, server_context};
    use crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG;
    use rustfs_utils::http::AMZ_OBJECT_TAGGING;

    run_large_stack_test("get-part-active-reauth-version", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-active-reauth-{}", Uuid::new_v4().simple());
        let key = "active-version-part";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create versioned test bucket");
        crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
            .execute_put_bucket_versioning(
                owned_envelope(Method::PUT),
                &bucket,
                Ok(rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                    status: Some("Enabled".to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .expect("enable versioning");
        let create = CreateMultipartUploadFields {
            bucket: bucket.clone(),
            key: key.to_owned(),
            metadata: None,
            tagging: None,
            storage_class: None,
            server_side_encryption: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            ssekms_key_id: None,
            bucket_key_enabled: None,
            object_lock_legal_hold_status: None,
            object_lock_mode: None,
            object_lock_retain_until_date: None,
        };
        let created = usecase
            .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
            .await
            .expect("create versioned upload");
        let upload_id = created.upload_id;
        let version_id = created.version_id.expect("versioned create returns a version id");
        let _ = put_part(&store, &bucket, key, &upload_id, 1, b"active-version-payload").await;

        let mut overwrite = PutObjReader::from_vec(b"new current version".to_vec());
        store
            .put_object(
                &bucket,
                key,
                &mut overwrite,
                &ObjectOptions {
                    versioned: true,
                    user_defined: HashMap::from([(AMZ_OBJECT_TAGGING.to_string(), "state=public".to_string())]),
                    ..Default::default()
                },
            )
            .await
            .expect("write tagged current version");

        let actions = ["s3:GetObject", "s3:GetIncompleteUpload", "s3:GetObjectVersion"];
        let tag_policy = serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":{"AWS":"*"},
            "Action":actions,
            "Resource":format!("arn:aws:s3:::{bucket}/{key}"),
            "Condition":{"StringEquals":{"s3:ExistingObjectTag/state":"public"}}
        }]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&tag_policy).expect("serialize tag policy"),
            )
            .await
            .expect("publish tag policy");

        let slot = server_context(store.clone());
        let uri = format!("/{bucket}/{key}?uploadId={upload_id}&partNumber=1");
        let envelope = || request(Method::GET).uri(&uri).server_context(&slot).req_info().build();
        let mut first = envelope();
        authorize_get_part(&slot, &mut first, &bucket, key)
            .await
            .expect("early authorization evaluates the current public version tag");
        let denied = usecase
            .execute_get_part(first, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect_err("active upload version has no published tags; current version tags must not apply");
        assert_eq!(denied.code(), &S3ErrorCode::AccessDenied);

        let version_policy = serde_json::json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Principal":{"AWS":"*"},"Action":actions,"Resource":format!("arn:aws:s3:::{bucket}/{key}")},
            {"Effect":"Deny","Principal":{"AWS":"*"},"Action":actions,"Resource":format!("arn:aws:s3:::{bucket}/{key}"),
             "Condition":{"StringEquals":{"s3:versionid":version_id}}}
        ]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&version_policy).expect("serialize version policy"),
            )
            .await
            .expect("publish version policy");
        let mut second = envelope();
        authorize_get_part(&slot, &mut second, &bucket, key)
            .await
            .expect("early authorization does not know the active upload version id");
        let denied = usecase
            .execute_get_part(second, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect_err("s3:versionid deny on the active upload version must apply");
        assert_eq!(denied.code(), &S3ErrorCode::AccessDenied);
    });
}

#[test]
#[serial_test::serial]
fn get_part_checksum_headers_require_checksum_mode() {
    use rustfs_gateway_stream::Body;

    run_large_stack_test("get-part-checksum-mode", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-checksum-{}", Uuid::new_v4().simple());
        let key = "checksum-part";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let upload = store
            .new_multipart_upload(
                &bucket,
                key,
                &ObjectOptions {
                    want_checksum: Some(rustfs_rio::Checksum {
                        checksum_type: rustfs_rio::ChecksumType::SHA256,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("create active checksummed upload");
        let upload_id = upload.upload_id;
        let checksum = "ungWv48Bz+pBQUDeXa4iI7ADYaOWF3qctBD/YfIAFa0=";
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-checksum-sha256", HeaderValue::from_static(checksum));
        let uploaded = usecase
            .execute_upload_part_with_audit(
                path_envelope_with_headers(Method::PUT, &bucket, key, headers),
                UploadPartWriteInput {
                    target: UploadPartTarget::Legacy {
                        bucket: bucket.clone(),
                        key: key.to_owned(),
                        upload_id: upload_id.clone(),
                    },
                    part_number: 1,
                    content_length: Some(3),
                    body: Some(Body::from(Bytes::from_static(b"abc"))),
                    trailing_headers: None,
                    frame_trailers: None,
                    content_md5: None,
                    checksum_algorithm: Some("SHA256".to_owned()),
                    checksum_crc32: None,
                    checksum_crc32c: None,
                    checksum_crc64nvme: None,
                    checksum_sha1: None,
                    checksum_sha256: Some(checksum.to_owned()),
                    sse_customer_algorithm: None,
                    sse_customer_key: None,
                    sse_customer_key_md5: None,
                },
            )
            .await
            .expect("upload checksummed part");

        let plain = get_part(&usecase, &bucket, key, &upload_id, 1, None)
            .await
            .expect("active part without checksum mode");
        assert_eq!(plain.output.checksum_sha256, None);
        assert_eq!(body_bytes(plain.output.body.expect("plain active body")).await, b"abc");
        let enabled = get_part_with_checksum_mode(&usecase, &bucket, key, &upload_id, None)
            .await
            .expect("active checksum-mode part");
        assert_eq!(enabled.output.checksum_sha256.as_deref(), Some(checksum));
        assert_eq!(body_bytes(enabled.output.body.expect("enabled active body")).await, b"abc");
        let ranged = get_part_with_checksum_mode(&usecase, &bucket, key, &upload_id, Some("bytes=1-2"))
            .await
            .expect("active ranged checksum-mode part");
        assert_eq!(ranged.output.checksum_sha256, None);
        assert_eq!(body_bytes(ranged.output.body.expect("ranged active body")).await, b"bc");

        store
            .clone()
            .complete_multipart_upload(
                &bucket,
                key,
                &upload_id,
                vec![CompletePart {
                    part_num: 1,
                    etag: uploaded.e_tag.clone(),
                    checksum_sha256: Some(checksum.to_owned()),
                    ..Default::default()
                }],
                &ObjectOptions::default(),
            )
            .await
            .expect("complete checksummed upload");
        let completed_plain = get_part(&usecase, &bucket, key, &upload_id, 1, None)
            .await
            .expect("completed part without checksum mode");
        assert_eq!(completed_plain.output.checksum_sha256, None);
        assert_eq!(body_bytes(completed_plain.output.body.expect("plain completed body")).await, b"abc");
        let completed_enabled = get_part_with_checksum_mode(&usecase, &bucket, key, &upload_id, None)
            .await
            .expect("completed checksum-mode part");
        assert_eq!(completed_enabled.output.checksum_sha256.as_deref(), Some(checksum));
        assert_eq!(body_bytes(completed_enabled.output.body.expect("enabled completed body")).await, b"abc");
        let completed_ranged = get_part_with_checksum_mode(&usecase, &bucket, key, &upload_id, Some("bytes=1-2"))
            .await
            .expect("completed ranged checksum-mode part");
        assert_eq!(completed_ranged.output.checksum_sha256, None);
        assert_eq!(body_bytes(completed_ranged.output.body.expect("ranged completed body")).await, b"bc");
    });
}

#[test]
#[serial_test::serial]
fn get_part_null_completed_version_authorizes_existing_object_tag() {
    use crate::app::storage_api::multipart_usecase::authorize_get_part;
    use crate::storage::authorization::tests::fixture::{request, server_context};
    use crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG;

    run_large_stack_test("get-part-null-version-tag", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-null-tag-{}", Uuid::new_v4().simple());
        let key = "null-version-part";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
            .execute_put_bucket_versioning(
                owned_envelope(Method::PUT),
                &bucket,
                Ok(rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                    status: Some("Suspended".to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .expect("suspend versioning");
        let create = CreateMultipartUploadFields {
            bucket: bucket.clone(),
            key: key.to_owned(),
            metadata: None,
            tagging: Some("state=public".to_owned()),
            storage_class: None,
            server_side_encryption: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            ssekms_key_id: None,
            bucket_key_enabled: None,
            object_lock_legal_hold_status: None,
            object_lock_mode: None,
            object_lock_retain_until_date: None,
        };
        let created = usecase
            .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
            .await
            .expect("create suspended upload");
        let upload_id = created.upload_id;
        let part_etag = put_part(&store, &bucket, key, &upload_id, 1, b"null-version-payload").await;
        usecase
            .execute_complete_multipart_upload(
                owned_envelope(Method::POST),
                completion_input(&bucket, key, &upload_id, vec![completion_part(1, Some(part_etag.as_str()))]),
            )
            .await
            .expect("complete suspended upload");

        let policy = serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":{"AWS":"*"},
            "Action":["s3:GetObject","s3:GetIncompleteUpload","s3:GetObjectVersion"],
            "Resource":format!("arn:aws:s3:::{bucket}/{key}"),
            "Condition":{"StringEquals":{"s3:ExistingObjectTag/state":"public"}}
        }]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&policy).expect("serialize null-version tag policy"),
            )
            .await
            .expect("publish null-version tag policy");

        let slot = server_context(store.clone());
        let mut envelope = request(Method::GET)
            .uri(&format!("/{bucket}/{key}?uploadId={upload_id}&partNumber=1"))
            .server_context(&slot)
            .req_info()
            .build();
        authorize_get_part(&slot, &mut envelope, &bucket, key)
            .await
            .expect("anonymous policy should authorize the early GetPart check");
        let answered = usecase
            .execute_get_part(envelope, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect("null-version completed part should authorize against its own tags");
        assert_eq!(answered.output.version_id.as_deref(), Some("null"));
        assert_eq!(
            body_bytes(answered.output.body.expect("null-version body")).await,
            b"null-version-payload"
        );
    });
}

#[test]
#[serial_test::serial]
fn get_part_multipart_completed_checksum_uses_requested_part() {
    run_large_stack_test("get-part-multipart-checksum", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-multipart-checksum-{}", Uuid::new_v4().simple());
        let key = "multipart-checksum";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let part1 = vec![b'a'; 5 * 1024 * 1024];
        let part2 = b"part-two-payload".to_vec();
        let checksum1 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, &part1)
            .expect("part 1 checksum")
            .encoded;
        let checksum2 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, &part2)
            .expect("part 2 checksum")
            .encoded;
        let upload = store
            .new_multipart_upload(
                &bucket,
                key,
                &ObjectOptions {
                    want_checksum: Some(rustfs_rio::Checksum {
                        checksum_type: rustfs_rio::ChecksumType::SHA256,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect("create multi-part checksummed upload");
        let upload_id = upload.upload_id;
        let etag1 = upload_checksummed_part(&usecase, &bucket, key, &upload_id, 1, &part1, &checksum1).await;
        let etag2 = upload_checksummed_part(&usecase, &bucket, key, &upload_id, 2, &part2, &checksum2).await;
        store
            .clone()
            .complete_multipart_upload(
                &bucket,
                key,
                &upload_id,
                vec![
                    CompletePart {
                        part_num: 1,
                        etag: Some(etag1),
                        checksum_sha256: Some(checksum1),
                        ..Default::default()
                    },
                    CompletePart {
                        part_num: 2,
                        etag: Some(etag2),
                        checksum_sha256: Some(checksum2.clone()),
                        ..Default::default()
                    },
                ],
                &ObjectOptions::default(),
            )
            .await
            .expect("complete multi-part checksummed upload");

        let plain = get_part(&usecase, &bucket, key, &upload_id, 2, None)
            .await
            .expect("completed part 2 without checksum mode");
        assert_eq!(plain.output.content_length, Some(part2.len() as i64));
        assert_eq!(plain.output.checksum_sha256, None);
        assert_eq!(body_bytes(plain.output.body.expect("completed part 2 body")).await, part2);

        let enabled = get_part_with_checksum_mode_for_part(&usecase, &bucket, key, &upload_id, 2, None)
            .await
            .expect("completed part 2 with checksum mode");
        assert_eq!(enabled.output.checksum_sha256.as_deref(), Some(checksum2.as_str()));
        assert_eq!(body_bytes(enabled.output.body.expect("completed part 2 checksum body")).await, part2);

        let ranged = get_part_with_checksum_mode_for_part(&usecase, &bucket, key, &upload_id, 2, Some("bytes=5-9"))
            .await
            .expect("completed part 2 ranged with checksum mode");
        assert_eq!(ranged.status, Some(StatusCode::PARTIAL_CONTENT));
        assert_eq!(ranged.output.content_range.as_deref(), Some("bytes 5-9/16"));
        assert_eq!(ranged.output.checksum_sha256, None);
        assert_eq!(body_bytes(ranged.output.body.expect("completed part 2 range body")).await, b"two-p");
    });
}

#[test]
#[serial_test::serial]
fn get_part_completed_sse_kms_authorization_precedes_part_probe() {
    use crate::app::storage_api::test::ReqInfo;
    use crate::app::storage_api::test::sse::{RecordingKmsKeyAuthorizer, TestAuthorizationHooks, sse_kms_object_metadata};
    use rustfs_utils::http::{SUFFIX_MULTIPART_UPLOAD_ID, insert_str};

    run_large_stack_test("get-part-kms-auth-order", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-kms-{}", Uuid::new_v4().simple());
        let key = "kms-completed";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let upload_id = base64_simd::URL_SAFE_NO_PAD.encode_to_string(b"kms-completed-upload");
        let mut metadata = sse_kms_object_metadata();
        insert_str(&mut metadata, SUFFIX_MULTIPART_UPLOAD_ID, upload_id.clone());
        let mut reader = PutObjReader::from_vec(b"kms object".to_vec());
        store
            .put_object(
                &bucket,
                key,
                &mut reader,
                &ObjectOptions {
                    user_defined: metadata,
                    ..Default::default()
                },
            )
            .await
            .expect("store completed KMS object");

        let envelope = |allowed: bool| {
            let mut extensions = http::Extensions::new();
            extensions.insert(ReqInfo {
                cred: Some(rustfs_credentials::Credentials {
                    access_key: "kms-reader".to_owned(),
                    ..Default::default()
                }),
                is_owner: true,
                ..Default::default()
            });
            extensions.insert(TestAuthorizationHooks {
                enforced: true,
                authorizer: RecordingKmsKeyAuthorizer::new(allowed),
            });
            RequestEnvelope::from_parts(
                crate::app::RequestHead {
                    method: Method::GET,
                    uri: format!("/{bucket}/{key}?uploadId={upload_id}&partNumber=2")
                        .parse()
                        .expect("KMS object URI"),
                    headers: HeaderMap::new(),
                    credentials: None,
                    region: None,
                    service: None,
                },
                extensions,
            )
        };

        let denied = usecase
            .execute_get_part(envelope(false), get_part_input(&bucket, key, &upload_id, 2, Some("bytes=999-1000")))
            .await
            .expect_err("KMS denial must precede range or part probing");
        assert_eq!(denied.code(), &S3ErrorCode::AccessDenied);

        let allowed = usecase
            .execute_get_part(envelope(true), get_part_input(&bucket, key, &upload_id, 2, Some("bytes=999-1000")))
            .await
            .expect_err("missing stored part should be reported after KMS allow");
        assert_eq!(allowed.code().as_str(), "NoSuchPart");
    });
}

#[test]
#[serial_test::serial]
fn get_part_active_unversioned_upload_does_not_inherit_published_object_tags() {
    use crate::app::storage_api::multipart_usecase::authorize_get_part;
    use crate::storage::authorization::tests::fixture::{request, server_context};
    use crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG;
    use rustfs_utils::http::AMZ_OBJECT_TAGGING;

    run_large_stack_test("get-part-active-tags", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-active-tags-{}", Uuid::new_v4().simple());
        let key = "published-tagged-key";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        let mut published = PutObjReader::from_vec(b"published".to_vec());
        store
            .put_object(
                &bucket,
                key,
                &mut published,
                &ObjectOptions {
                    user_defined: HashMap::from([(AMZ_OBJECT_TAGGING.to_owned(), "state=public".to_owned())]),
                    ..Default::default()
                },
            )
            .await
            .expect("write tagged published object");
        let upload = store
            .new_multipart_upload(&bucket, key, &ObjectOptions::default())
            .await
            .expect("create active upload");
        let upload_id = upload.upload_id;
        let _ = put_part(&store, &bucket, key, &upload_id, 1, b"active-payload").await;

        let policy = serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":{"AWS":"*"},
            "Action":["s3:GetObject","s3:GetIncompleteUpload","s3:GetObjectVersion"],
            "Resource":format!("arn:aws:s3:::{bucket}/{key}"),
            "Condition":{"StringEquals":{"s3:ExistingObjectTag/state":"public"}}
        }]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&policy).expect("serialize active tag policy"),
            )
            .await
            .expect("publish active tag policy");

        let slot = server_context(store.clone());
        let uri = format!("/{bucket}/{key}?uploadId={upload_id}&partNumber=1");
        let mut envelope = request(Method::GET).uri(&uri).server_context(&slot).req_info().build();
        authorize_get_part(&slot, &mut envelope, &bucket, key)
            .await
            .expect("pre-lookup authorization can still follow the published object tag");
        let denied = usecase
            .execute_get_part(envelope, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect_err("an unpublished active upload has no object tags");
        assert_eq!(denied.code(), &S3ErrorCode::AccessDenied);
    });
}

#[test]
#[serial_test::serial]
fn get_part_superseded_null_completed_version_uses_null_selector_and_tags() {
    use crate::app::storage_api::multipart_usecase::authorize_get_part;
    use crate::storage::authorization::tests::fixture::{request, server_context};
    use crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG;
    use rustfs_utils::http::AMZ_OBJECT_TAGGING;

    run_large_stack_test("get-part-null-superseded", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-null-superseded-{}", Uuid::new_v4().simple());
        let key = "superseded-null-part";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create test bucket");
        crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
            .execute_put_bucket_versioning(
                owned_envelope(Method::PUT),
                &bucket,
                Ok(rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                    status: Some("Suspended".to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .expect("suspend versioning");
        let create = CreateMultipartUploadFields {
            bucket: bucket.clone(),
            key: key.to_owned(),
            metadata: None,
            tagging: Some("state=private".to_owned()),
            storage_class: None,
            server_side_encryption: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            ssekms_key_id: None,
            bucket_key_enabled: None,
            object_lock_legal_hold_status: None,
            object_lock_mode: None,
            object_lock_retain_until_date: None,
        };
        let created = usecase
            .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
            .await
            .expect("create suspended upload");
        let upload_id = created.upload_id;
        let part_etag = put_part(&store, &bucket, key, &upload_id, 1, b"null-superseded").await;
        usecase
            .execute_complete_multipart_upload(
                owned_envelope(Method::POST),
                completion_input(&bucket, key, &upload_id, vec![completion_part(1, Some(part_etag.as_str()))]),
            )
            .await
            .expect("complete suspended upload");
        crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
            .execute_put_bucket_versioning(
                owned_envelope(Method::PUT),
                &bucket,
                Ok(rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                    status: Some("Enabled".to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .expect("enable versioning after completing the null version");
        let mut newer = PutObjReader::from_vec(b"newer version".to_vec());
        store
            .put_object(
                &bucket,
                key,
                &mut newer,
                &ObjectOptions {
                    versioned: true,
                    user_defined: HashMap::from([(AMZ_OBJECT_TAGGING.to_owned(), "state=public".to_owned())]),
                    ..Default::default()
                },
            )
            .await
            .expect("write a newer version with a different tag");

        let policy = serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":{"AWS":"*"},
            "Action":["s3:GetObject","s3:GetIncompleteUpload","s3:GetObjectVersion"],
            "Resource":format!("arn:aws:s3:::{bucket}/{key}"),
            "Condition":{"StringEquals":{"s3:ExistingObjectTag/state":"private"}}
        }]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&policy).expect("serialize null-version tag policy"),
            )
            .await
            .expect("publish null-version tag policy");

        let slot = server_context(store.clone());
        let uri = format!("/{bucket}/{key}?uploadId={upload_id}&partNumber=1");
        let envelope = || request(Method::GET).uri(&uri).server_context(&slot).req_info().build();
        let mut first = envelope();
        authorize_get_part(&slot, &mut first, &bucket, key)
            .await
            .expect("historical null-version tag allows pre-lookup authorization");
        let answered = usecase
            .execute_get_part(first, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect("superseded null completed version stays readable");
        assert_eq!(answered.output.version_id.as_deref(), Some("null"));
        assert_eq!(body_bytes(answered.output.body.expect("null-version body")).await, b"null-superseded");

        store
            .delete_object(
                &bucket,
                key,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("write a delete marker above the null version");
        let mut second = envelope();
        authorize_get_part(&slot, &mut second, &bucket, key)
            .await
            .expect("null-version tag allows pre-lookup authorization under a delete marker");
        let answered = usecase
            .execute_get_part(second, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect("null completed version stays readable under a delete marker");
        assert_eq!(answered.output.version_id.as_deref(), Some("null"));
        assert_eq!(
            body_bytes(answered.output.body.expect("null-version body under delete marker")).await,
            b"null-superseded"
        );
    });
}

#[test]
#[serial_test::serial]
fn get_part_historical_version_policy_allows_before_latest_matches() {
    use crate::app::storage_api::multipart_usecase::authorize_get_part;
    use crate::storage::authorization::tests::fixture::{request, server_context};
    use crate::storage::storage_api::ecstore_bucket::metadata::BUCKET_POLICY_CONFIG;
    use rustfs_utils::http::AMZ_OBJECT_TAGGING;

    run_large_stack_test("get-part-historical-prelookup", || async {
        let store = shared_gating_ecstore().await;
        let usecase = DefaultMultipartUsecase::with_context(Some(shared_gating_ambient().await));
        let bucket = format!("get-part-historical-prelookup-{}", Uuid::new_v4().simple());
        let key = "historical-version-policy";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create versioned test bucket");
        crate::app::bucket_usecase::DefaultBucketUsecase::from_global()
            .execute_put_bucket_versioning(
                owned_envelope(Method::PUT),
                &bucket,
                Ok(rustfs_gateway_types::persistence::PersistedVersioningConfiguration {
                    status: Some("Enabled".to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .expect("enable versioning");
        let create = CreateMultipartUploadFields {
            bucket: bucket.clone(),
            key: key.to_owned(),
            metadata: None,
            tagging: Some("state=private".to_owned()),
            storage_class: None,
            server_side_encryption: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            ssekms_key_id: None,
            bucket_key_enabled: None,
            object_lock_legal_hold_status: None,
            object_lock_mode: None,
            object_lock_retain_until_date: None,
        };
        let created = usecase
            .execute_create_multipart_upload(owned_envelope(Method::POST), create, None)
            .await
            .expect("create versioned upload");
        let upload_id = created.upload_id;
        let version_id = created.version_id.expect("versioned create returns a version id");
        let part_etag = put_part(&store, &bucket, key, &upload_id, 1, b"historical-payload").await;
        store
            .clone()
            .complete_multipart_upload(
                &bucket,
                key,
                &upload_id,
                vec![CompletePart {
                    part_num: 1,
                    etag: Some(part_etag),
                    ..Default::default()
                }],
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("complete versioned upload");
        let mut newer = PutObjReader::from_vec(b"newer version".to_vec());
        store
            .put_object(
                &bucket,
                key,
                &mut newer,
                &ObjectOptions {
                    versioned: true,
                    user_defined: HashMap::from([(AMZ_OBJECT_TAGGING.to_owned(), "state=public".to_owned())]),
                    ..Default::default()
                },
            )
            .await
            .expect("write a newer version with a different tag");

        let actions = ["s3:GetObject", "s3:GetIncompleteUpload", "s3:GetObjectVersion"];
        let tag_policy = serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":{"AWS":"*"},
            "Action":actions,
            "Resource":format!("arn:aws:s3:::{bucket}/{key}"),
            "Condition":{"StringEquals":{"s3:ExistingObjectTag/state":"private"}}
        }]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&tag_policy).expect("serialize historical tag policy"),
            )
            .await
            .expect("publish historical tag policy");
        let slot = server_context(store.clone());
        let uri = format!("/{bucket}/{key}?uploadId={upload_id}&partNumber=1");
        let envelope = || request(Method::GET).uri(&uri).server_context(&slot).req_info().build();
        let mut tagged = envelope();
        authorize_get_part(&slot, &mut tagged, &bucket, key)
            .await
            .expect("historical tag policy allows pre-lookup authorization");
        let answered = usecase
            .execute_get_part(tagged, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect("historical version tag policy serves the completed part");
        assert_eq!(answered.output.version_id.as_deref(), Some(version_id.as_str()));
        assert_eq!(
            body_bytes(answered.output.body.expect("historical tagged body")).await,
            b"historical-payload"
        );

        let version_policy = serde_json::json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":{"AWS":"*"},
            "Action":actions,
            "Resource":format!("arn:aws:s3:::{bucket}/{key}"),
            "Condition":{"StringEquals":{"s3:versionid":version_id.as_str()}}
        }]});
        store
            .update_bucket_metadata_config(
                &bucket,
                BUCKET_POLICY_CONFIG,
                serde_json::to_vec(&version_policy).expect("serialize historical version policy"),
            )
            .await
            .expect("publish historical version policy");
        let mut versioned = envelope();
        authorize_get_part(&slot, &mut versioned, &bucket, key)
            .await
            .expect("historical version policy allows pre-lookup authorization");
        let answered = usecase
            .execute_get_part(versioned, get_part_input(&bucket, key, &upload_id, 1, None))
            .await
            .expect("historical version-id policy serves the completed part");
        assert_eq!(answered.output.version_id.as_deref(), Some(version_id.as_str()));
        assert_eq!(
            body_bytes(answered.output.body.expect("historical versioned body")).await,
            b"historical-payload"
        );
    });
}
