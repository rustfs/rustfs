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

//! Refusal-matrix rows of migration batch E1 (rustfs/backlog#2765), and how the legacy stack
//! answers CompleteMultipartUpload for every request shape whose conversion onto the gateway's
//! types needs care. CompleteMultipartUpload is served on both stacks.

use super::{create_bucket_in_the_store, s3_client, with_stack};
use aws_sdk_s3::Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};

pub(super) const COPY_MATRIX_BUCKET: &str = "copy-object-matrix";
pub(super) const COPY_MATRIX_SOURCE: &str = "copy-matrix-source";

pub(crate) const MATRIX: &[super::MatrixRow] = &[
    super::MatrixRow {
        operation: "CompleteMultipartUpload",
        metric: rustfs_s3_ops::S3Operation::CompleteMultipartUpload,
        has_error_body: true,
        call: |client, bucket| {
            Box::pin(async move {
                use rustfs_ecstore::api::object::{ObjectOptions, PutObjReader};
                use rustfs_storage_api::MultipartOperations as _;
                let context = rustfs::app::context::get_global_app_context().expect("embedded context");
                let store = context.object_store();
                let opts = ObjectOptions::default();
                let upload = store
                    .new_multipart_upload(bucket, "complete-matrix", &opts)
                    .await
                    .expect("matrix upload");
                let mut body = PutObjReader::from_vec(b"matrix part".to_vec());
                let stored = store
                    .put_object_part(bucket, "complete-matrix", &upload.upload_id, 1, &mut body, &opts)
                    .await
                    .expect("matrix part");
                super::outcome(
                    client
                        .complete_multipart_upload()
                        .bucket(bucket)
                        .key("complete-matrix")
                        .upload_id(upload.upload_id)
                        .multipart_upload(
                            CompletedMultipartUpload::builder()
                                .parts(part(Some(1), stored.etag.as_deref().expect("stored part ETag")))
                                .build(),
                        )
                        .send()
                        .await,
                )
            })
        },
    },
    super::MatrixRow {
        operation: "CopyObject",
        metric: rustfs_s3_ops::S3Operation::CopyObject,
        has_error_body: true,
        call: |client, _| {
            Box::pin(async move {
                super::outcome(
                    client
                        .copy_object()
                        .bucket(COPY_MATRIX_BUCKET)
                        .key("copy-matrix-dest")
                        .copy_source(format!("{COPY_MATRIX_BUCKET}/{COPY_MATRIX_SOURCE}"))
                        .send()
                        .await,
                )
            })
        },
    },
    super::MatrixRow {
        operation: "UploadPartCopy",
        metric: rustfs_s3_ops::S3Operation::UploadPartCopy,
        has_error_body: true,
        call: |client, bucket| {
            Box::pin(async move {
                use rustfs_ecstore::api::object::ObjectOptions;
                use rustfs_storage_api::MultipartOperations as _;
                let context = rustfs::app::context::get_global_app_context().expect("embedded context");
                let upload = context
                    .object_store()
                    .new_multipart_upload(bucket, "copy-part-matrix", &ObjectOptions::default())
                    .await
                    .expect("matrix upload");
                super::outcome(
                    client
                        .upload_part_copy()
                        .bucket(bucket)
                        .key("copy-part-matrix")
                        .upload_id(upload.upload_id)
                        .part_number(1)
                        .copy_source(format!("{COPY_MATRIX_BUCKET}/{COPY_MATRIX_SOURCE}"))
                        .send()
                        .await,
                )
            })
        },
    },
];

const ORDINARY_BUCKET: &str = "e1-complete";
/// Names RustFS creates and the AWS bucket grammar refuses.
const RESERVED_SHAPED_BUCKETS: [&str; 2] = ["sthree-e1", "e1-s3alias"];

/// What one CompleteMultipartUpload answered: `200` with the members a client reads, or the
/// refusal's status, code and message.
async fn complete(
    client: &Client,
    bucket: &str,
    key: &str,
    upload_id: &str,
    part: CompletedPart,
    checksums: &[(&str, &str)],
) -> String {
    let mut request = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(upload_id)
        .multipart_upload(CompletedMultipartUpload::builder().parts(part).build());
    for (algorithm, value) in checksums {
        request = match *algorithm {
            "crc32" => request.checksum_crc32(*value),
            "sha256" => request.checksum_sha256(*value),
            other => panic!("no setter for {other}"),
        };
    }
    match request.send().await {
        Ok(output) => format!(
            "200 bucket={:?} key_len={:?} etag={:?} crc32={:?} sha256={:?} type={:?}",
            output.bucket(),
            output.key().map(str::len),
            output.e_tag().map(|etag| etag.ends_with("-1\"")),
            output.checksum_crc32(),
            output.checksum_sha256(),
            output.checksum_type(),
        ),
        Err(error) => format!(
            "{:?} {:?} {:?}",
            error.raw_response().map(|response| response.status().as_u16()),
            error.code(),
            error.message()
        ),
    }
}

/// Creates an upload of one part on `key` and returns its id and the part's entity tag.
async fn one_part_upload(client: &Client, bucket: &str, key: &str) -> (String, String) {
    let upload_id = client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .send()
        .await
        .expect("CreateMultipartUpload")
        .upload_id()
        .expect("an upload id")
        .to_owned();
    let etag = client
        .upload_part()
        .bucket(bucket)
        .key(key)
        .upload_id(&upload_id)
        .part_number(1)
        .body(ByteStream::from_static(b"one part"))
        .send()
        .await
        .expect("UploadPart")
        .e_tag()
        .expect("a part entity tag")
        .to_owned();
    (upload_id, etag)
}

fn part(number: Option<i32>, etag: &str) -> CompletedPart {
    CompletedPart::builder().set_part_number(number).e_tag(etag).build()
}

/// CompleteMultipartUpload answers every request shape as before its use case moved onto the
/// gateway's types. Every answer was measured on the legacy stack on `main` before the move, and
/// both stacks are held to the same table.
async fn completes_every_upload(server: rustfs::embedded::RustFSServer, divergences: &[(&str, &str)]) {
    let client = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
    client
        .create_bucket()
        .bucket(ORDINARY_BUCKET)
        .send()
        .await
        .expect("CreateBucket");
    for bucket in RESERVED_SHAPED_BUCKETS {
        create_bucket_in_the_store(bucket).await;
    }
    let mut answered = Vec::new();

    for bucket in [ORDINARY_BUCKET].into_iter().chain(RESERVED_SHAPED_BUCKETS) {
        let (upload_id, etag) = one_part_upload(&client, bucket, "object").await;
        let answer = complete(&client, bucket, "object", &upload_id, part(Some(1), &etag), &[]).await;
        answered.push((format!("bucket {bucket}"), answer));
    }

    let too_long = "k".repeat(1025);
    for (label, key) in [("NUL key", "nul\0key"), ("1025-byte key", too_long.as_str())] {
        let answer = complete(&client, ORDINARY_BUCKET, key, "no-such-upload", part(Some(1), "\"0\""), &[]).await;
        answered.push((label.to_owned(), answer));
    }

    type ShapeCase<'a> = (&'a str, Option<i32>, fn(&str) -> String, &'a [(&'a str, &'a str)]);
    let shapes: [ShapeCase<'_>; 10] = [
        ("empty part ETag", Some(1), |_| String::new(), &[]),
        ("weak spelling of the stored part ETag", Some(1), |etag| format!("W/{etag}"), &[]),
        ("unquoted stored part ETag", Some(1), |etag| etag.trim_matches('"').to_owned(), &[]),
        (
            "quoted other part ETag",
            Some(1),
            |_| "\"00000000000000000000000000000000\"".to_owned(),
            &[],
        ),
        (
            "unquoted other part ETag",
            Some(1),
            |_| "00000000000000000000000000000000".to_owned(),
            &[],
        ),
        (
            "weak other part ETag",
            Some(1),
            |_| "W/\"00000000000000000000000000000000\"".to_owned(),
            &[],
        ),
        ("part without a number", None, str::to_owned, &[]),
        (
            "two checksum headers",
            Some(1),
            str::to_owned,
            &[
                ("crc32", "AAAAAA=="),
                ("sha256", "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="),
            ],
        ),
        ("checksum of the wrong width", Some(1), str::to_owned, &[("crc32", "AAAA")]),
        ("ordinary", Some(1), str::to_owned, &[("crc32", "AAAAAA==")]),
    ];
    for (index, (label, number, etag_for, checksums)) in shapes.into_iter().enumerate() {
        let key = format!("shape-{index}");
        let (upload_id, etag) = one_part_upload(&client, ORDINARY_BUCKET, &key).await;
        let answer = complete(&client, ORDINARY_BUCKET, &key, &upload_id, part(number, &etag_for(&etag)), checksums).await;
        answered.push((label.to_owned(), answer));
    }

    for (label, upload_id) in [
        ("upload id with a dot-dot segment", "a/../b"),
        ("upload id never minted", "bm90LWFuLXVwbG9hZA"),
    ] {
        let answer = complete(&client, ORDINARY_BUCKET, "object", upload_id, part(Some(1), "\"0\""), &[]).await;
        answered.push((label.to_owned(), answer));
    }

    // No body at all: the legacy decoder refuses it before the operation.
    let (upload_id, _) = one_part_upload(&client, ORDINARY_BUCKET, "no-body").await;
    let answer = match client
        .complete_multipart_upload()
        .bucket(ORDINARY_BUCKET)
        .key("no-body")
        .upload_id(&upload_id)
        .send()
        .await
    {
        Ok(_) => "200".to_owned(),
        Err(error) => format!(
            "{:?} {:?} {:?}",
            error.raw_response().map(|response| response.status().as_u16()),
            error.code(),
            error.message()
        ),
    };
    answered.push(("no body".to_owned(), answer));

    let expected = [
        (
            "bucket e1-complete",
            "200 bucket=Some(\"e1-complete\") key_len=Some(6) etag=Some(true) crc32=None sha256=None type=None",
        ),
        (
            "bucket sthree-e1",
            "200 bucket=Some(\"sthree-e1\") key_len=Some(6) etag=Some(true) crc32=None sha256=None type=None",
        ),
        (
            "bucket e1-s3alias",
            "200 bucket=Some(\"e1-s3alias\") key_len=Some(6) etag=Some(true) crc32=None sha256=None type=None",
        ),
        (
            "NUL key",
            "Some(400) Some(\"InvalidArgument\") Some(\"Object key contains invalid control characters: \\\"nul\\\\0key\\\"\")",
        ),
        ("1025-byte key", "Some(400) Some(\"KeyTooLongError\") Some(\"Your key is too long.\")"),
        (
            "empty part ETag",
            "Some(400) Some(\"InvalidPart\") Some(\"One or more of the specified parts could not be found.  The part may not have been uploaded, or the specified entity tag may not match the part's entity tag.\")",
        ),
        (
            "weak spelling of the stored part ETag",
            "200 bucket=Some(\"e1-complete\") key_len=Some(7) etag=Some(true) crc32=None sha256=None type=None",
        ),
        (
            "unquoted stored part ETag",
            "200 bucket=Some(\"e1-complete\") key_len=Some(7) etag=Some(true) crc32=None sha256=None type=None",
        ),
        (
            "quoted other part ETag",
            "Some(400) Some(\"InvalidPart\") Some(\"One or more of the specified parts could not be found.  The part may not have been uploaded, or the specified entity tag may not match the part's entity tag.\")",
        ),
        (
            "unquoted other part ETag",
            "Some(400) Some(\"InvalidPart\") Some(\"One or more of the specified parts could not be found.  The part may not have been uploaded, or the specified entity tag may not match the part's entity tag.\")",
        ),
        (
            "weak other part ETag",
            "Some(400) Some(\"InvalidPart\") Some(\"One or more of the specified parts could not be found.  The part may not have been uploaded, or the specified entity tag may not match the part's entity tag.\")",
        ),
        (
            "part without a number",
            "Some(400) Some(\"InvalidArgument\") Some(\"PartNumber must be >= 1\")",
        ),
        (
            "two checksum headers",
            "200 bucket=Some(\"e1-complete\") key_len=Some(7) etag=Some(true) crc32=Some(\"AAAAAA==\") sha256=Some(\"47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=\") type=None",
        ),
        (
            "checksum of the wrong width",
            "Some(400) Some(\"BadDigest\") Some(\"The Content-Md5 you specified did not match what we received.\")",
        ),
        (
            "ordinary",
            "200 bucket=Some(\"e1-complete\") key_len=Some(7) etag=Some(true) crc32=Some(\"AAAAAA==\") sha256=None type=None",
        ),
        (
            "upload id with a dot-dot segment",
            "Some(404) Some(\"NoSuchUpload\") Some(\"The specified multipart upload does not exist. The upload ID might be invalid, or the multipart upload might have been aborted or completed.\")",
        ),
        (
            "upload id never minted",
            "Some(404) Some(\"NoSuchUpload\") Some(\"The specified multipart upload does not exist. The upload ID may be invalid, or the upload may have been aborted or completed.\")",
        ),
        (
            "no body",
            "Some(400) Some(\"MalformedXML\") Some(\"This happens when the user sends malformed XML (XML that doesn't conform to the published XSD) for the configuration. The error message is, \\\"The XML you provided was not well-formed or did not validate against our published schema.\\\"\")",
        ),
    ];
    let mut expected: Vec<(String, String)> = expected
        .into_iter()
        .map(|(label, answer)| (label.to_owned(), answer.to_owned()))
        .collect();
    for (label, answer) in divergences {
        let row = expected
            .iter_mut()
            .find(|(row_label, _)| row_label == label)
            .unwrap_or_else(|| panic!("no row named {label}"));
        assert_ne!(row.1, *answer, "{label}: a divergence that equals the table is no divergence");
        row.1 = (*answer).to_owned();
    }
    assert_eq!(answered, expected);
    server.shutdown().await;
}

/// The rows on which the gateway stack answers differently from the legacy stack, with the
/// gateway's answer. Every other row is held to the legacy table above.
const GATEWAY_COMPLETION_DIVERGENCES: &[(&str, &str)] = &[
    (
        "checksum of the wrong width",
        "Some(400) Some(\"InvalidDigest\") Some(\"The checksum value is not valid for the named algorithm\")",
    ),
    ("NUL key", "Some(400) Some(\"InvalidArgument\") Some(\"the name contains a NUL byte\")"),
    (
        "1025-byte key",
        "Some(400) Some(\"KeyTooLongError\") Some(\"the name is longer than the maximum length in bytes\")",
    ),
    (
        "empty part ETag",
        "Some(400) Some(\"InvalidArgument\") Some(\"the request body carries a value this gateway cannot carry exactly\")",
    ),
    (
        "part without a number",
        "Some(400) Some(\"MalformedXML\") Some(\"the body omits a member the schema requires\")",
    ),
    (
        "two checksum headers",
        "Some(400) Some(\"InvalidRequest\") Some(\"Expecting a single x-amz-checksum- header\")",
    ),
    (
        "no body",
        "Some(400) Some(\"MalformedXML\") Some(\"the request body is not the XML this operation accepts\")",
    ),
];

#[test]
fn the_gateway_stack_completes_every_upload() {
    with_stack(super::GATEWAY, |server| completes_every_upload(server, GATEWAY_COMPLETION_DIVERGENCES));
}

#[test]
fn gateway_completion_rejects_duplicate_part_numbers_and_keeps_the_replacement() {
    with_stack(super::GATEWAY, |server| async move {
        let client = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        let bucket = "completion-resend";
        let key = "object";
        client.create_bucket().bucket(bucket).send().await.expect("CreateBucket");
        let (upload_id, first) = one_part_upload(&client, bucket, key).await;
        let replacement = client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .part_number(1)
            .body(ByteStream::from_static(b"replacement"))
            .send()
            .await
            .expect("replace the first part");
        let latest = replacement.e_tag().expect("replacement ETag");
        let finish = |manifest| {
            client
                .complete_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(&upload_id)
                .multipart_upload(manifest)
                .send()
        };

        for earlier in [first.as_str(), latest] {
            let duplicate = CompletedMultipartUpload::builder()
                .parts(part(Some(1), earlier))
                .parts(part(Some(1), latest))
                .build();
            let error = finish(duplicate).await.expect_err("duplicate part number");
            assert_eq!(error.raw_response().map(|r| r.status().as_u16()), Some(400));
            assert_eq!(error.code(), Some("InvalidPartOrder"));
            let missing = client
                .head_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .expect_err("unpublished");
            assert_eq!(missing.raw_response().map(|r| r.status().as_u16()), Some(404));
        }

        finish(CompletedMultipartUpload::builder().parts(part(Some(1), latest)).build())
            .await
            .expect("retry with just the replacement");
        let object = client.get_object().bucket(bucket).key(key).send().await.expect("GetObject");
        assert_eq!(object.body.collect().await.expect("body").into_bytes().as_ref(), b"replacement");
    });
}

#[test]
fn gateway_completion_checks_mpu_object_size() {
    with_stack(super::GATEWAY, |server| async move {
        let client = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        let bucket = "completion-size";
        let key = "object";
        client.create_bucket().bucket(bucket).send().await.expect("CreateBucket");
        client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from_static(b"old"))
            .send()
            .await
            .expect("seed destination");
        let (upload_id, etag) = one_part_upload(&client, bucket, key).await;
        client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .part_number(2)
            .body(ByteStream::from_static(b"ignored"))
            .send()
            .await
            .expect("stage a part outside the completion manifest");
        let complete = |size| {
            client
                .complete_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(&upload_id)
                .mpu_object_size(size)
                .multipart_upload(CompletedMultipartUpload::builder().parts(part(Some(1), &etag)).build())
                .send()
        };
        let read = || async {
            client
                .get_object()
                .bucket(bucket)
                .key(key)
                .send()
                .await
                .expect("GetObject")
                .body
                .collect()
                .await
                .expect("body")
                .into_bytes()
        };

        for size in [0, 7, 9, 15] {
            let err = complete(size).await.expect_err("wrong size must not publish the upload");
            assert_eq!(err.code(), Some("InvalidRequest"));
            assert_eq!(err.raw_response().map(|r| r.status().as_u16()), Some(400));
            assert_eq!(read().await.as_ref(), b"old");
        }
        complete(8).await.expect("the staged part must still be available");
        assert_eq!(read().await.as_ref(), b"one part");
        let err = complete(7).await.expect_err("replay must check the size, too");
        assert_eq!(err.code(), Some("InvalidRequest"));
        complete(8).await.expect("matching replay");
    });
}

#[test]
fn gateway_completion_rechecks_checksum_claims_on_replay() {
    use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumType};
    with_stack(super::GATEWAY, |server| async move {
        let bucket = "completion-checksum-replay";
        let key = "object";
        create_bucket_in_the_store(bucket).await;
        let client = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        let upload = client
            .create_multipart_upload()
            .bucket(bucket)
            .key(key)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .checksum_type(ChecksumType::FullObject)
            .send()
            .await
            .expect("CreateMultipartUpload");
        let id = upload.upload_id().expect("upload id");
        let p = client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(id)
            .part_number(1)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .body(ByteStream::from_static(b"part"))
            .send()
            .await
            .expect("UploadPart");
        let crc = p.checksum_crc32().expect("part CRC32");
        let complete = |part_crc: &str, object_crc: &str, kind| {
            let part = CompletedPart::builder()
                .part_number(1)
                .e_tag(p.e_tag().expect("part ETag"))
                .checksum_crc32(part_crc)
                .build();
            client
                .complete_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(id)
                .checksum_type(kind)
                .checksum_crc32(object_crc)
                .multipart_upload(CompletedMultipartUpload::builder().parts(part).build())
                .send()
        };
        for phase in ["active", "replay"] {
            for (part_crc, object_crc, kind, code) in [
                ("AAAAAA==", crc, ChecksumType::FullObject, "InvalidPart"),
                (crc, "AAAAAA==", ChecksumType::FullObject, "BadDigest"),
                (crc, crc, ChecksumType::Composite, "InvalidRequest"),
            ] {
                let err = complete(part_crc, object_crc, kind)
                    .await
                    .expect_err("contradictory checksum claim");
                assert_eq!(err.code(), Some(code), "{phase}");
            }
            let output = complete(crc, crc, ChecksumType::FullObject)
                .await
                .expect("matching completion");
            assert_eq!(output.checksum_crc32(), Some(crc));
        }
    });
}

#[test]
fn gateway_completion_requires_declared_part_checksums() {
    use aws_sdk_s3::types::ChecksumAlgorithm;
    with_stack(super::GATEWAY, |server| async move {
        let bucket = "completion-part-checksum-required";
        let key = "object";
        create_bucket_in_the_store(bucket).await;
        let client = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        let upload = client
            .create_multipart_upload()
            .bucket(bucket)
            .key(key)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .send()
            .await
            .expect("CreateMultipartUpload");
        let id = upload.upload_id().expect("upload id");
        let part = client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(id)
            .part_number(1)
            .checksum_algorithm(ChecksumAlgorithm::Crc32)
            .body(ByteStream::from_static(b"part"))
            .send()
            .await
            .expect("UploadPart");
        let crc = part.checksum_crc32().expect("part CRC32");
        let complete = |checksum: Option<&str>| {
            let mut completed = CompletedPart::builder()
                .part_number(1)
                .e_tag(part.e_tag().expect("part ETag"));
            if let Some(checksum) = checksum {
                completed = completed.checksum_crc32(checksum);
            }
            client
                .complete_multipart_upload()
                .bucket(bucket)
                .key(key)
                .upload_id(id)
                .multipart_upload(CompletedMultipartUpload::builder().parts(completed.build()).build())
                .send()
        };
        let err = complete(None).await.expect_err("missing part checksum must fail");
        assert_eq!(err.code(), Some("InvalidRequest"));
        assert_eq!(
            err.message(),
            Some(
                "The upload was created using a crc32 checksum. The complete request must include the checksum for each part. It was missing for part 1 in the request."
            )
        );
        complete(Some(crc)).await.expect("per-part checksum completes the upload");
        let err = complete(None)
            .await
            .expect_err("replayed completion without part checksums must fail");
        assert_eq!(err.code(), Some("InvalidRequest"));
        assert_eq!(
            err.message(),
            Some(
                "The upload was created using a crc32 checksum. The complete request must include the checksum for each part. It was missing for part 1 in the request."
            )
        );
        complete(Some(crc))
            .await
            .expect("replayed completion with per-part checksum succeeds");
    });
}

#[test]
fn gateway_completion_authorization_is_scoped_to_the_allowed_bucket() {
    super::with_stack(super::GATEWAY, |server| async move {
        const ALLOWED: &str = "e1-complete-allowed";
        const DENIED: &str = "e1-complete-denied";
        const USER: &str = "e1completescoped";
        for bucket in [ALLOWED, DENIED] {
            create_bucket_in_the_store(bucket).await;
        }
        super::create_user_allowed_on_one_bucket(USER, "s3:PutObject", &format!("{ALLOWED}/*")).await;
        let client = s3_client(&server.endpoint(), USER, super::USER_SECRET_KEY);
        assert_eq!((MATRIX[0].call)(&client, ALLOWED).await, Ok(()));
        let refusal = (MATRIX[0].call)(&client, DENIED)
            .await
            .expect_err("another bucket is not authorized");
        assert_eq!(refusal.code.as_deref(), Some("AccessDenied"));
        assert_eq!(refusal.status, Some(403));
        server.shutdown().await;
    });
}

const COPY_SOURCE_BUCKET: &str = "copy-source-contract";
const COPY_DEST_BUCKET: &str = "copy-dest-contract";
const COPY_SOURCE_KEY: &str = "source%?key";
const COPY_SOURCE_PATH: &str = "copy-source-contract/source%25%3Fkey";

async fn copy_contract(server: super::RustFSServer) {
    use aws_sdk_s3::types::{ChecksumAlgorithm, ChecksumMode, MetadataDirective, TaggingDirective};
    use rustfs_storage_api::ObjectOperations as _;

    let client = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
    for bucket in [COPY_SOURCE_BUCKET, COPY_DEST_BUCKET, "sthree-copy-contract"] {
        create_bucket_in_the_store(bucket).await;
    }
    let source = client
        .put_object()
        .bucket(COPY_SOURCE_BUCKET)
        .key(COPY_SOURCE_KEY)
        .metadata("source", "preserved")
        .tagging("label=source")
        .checksum_algorithm(ChecksumAlgorithm::Sha256)
        .body(ByteStream::from_static(b"hello"))
        .send()
        .await
        .unwrap();
    let start = super::s3_request_counts();
    let copied = client
        .copy_object()
        .bucket(COPY_DEST_BUCKET)
        .key("copied")
        .copy_source(COPY_SOURCE_PATH)
        .send()
        .await
        .expect("copy an encoded source key");
    let counts = super::counted_since(&start);
    assert_eq!(counts.values().sum::<u64>(), 1);
    assert!(
        counts
            .iter()
            .all(|((_, operation, outcome), count)| (*operation, *outcome, *count)
                == (rustfs_s3_ops::S3Operation::CopyObject.as_str(), "2xx", 1)),
        "{counts:?}"
    );
    let copy_result = copied.copy_object_result().unwrap();
    assert_eq!(copy_result.e_tag(), source.e_tag());
    let expected_checksum = Some("LPJNul+wow4m6DsqxbninhsWHlwfp0JecwQzYpOLmCQ=");
    assert_eq!(copy_result.checksum_sha256(), expected_checksum);
    let readback = client
        .get_object()
        .bucket(COPY_DEST_BUCKET)
        .key("copied")
        .checksum_mode(ChecksumMode::Enabled)
        .send()
        .await
        .unwrap();
    assert_eq!(readback.metadata().unwrap().get("source").map(String::as_str), Some("preserved"));
    assert_eq!(readback.checksum_sha256(), expected_checksum);
    assert_eq!(readback.body.collect().await.unwrap().into_bytes().as_ref(), b"hello");
    let tags = client
        .get_object_tagging()
        .bucket(COPY_DEST_BUCKET)
        .key("copied")
        .send()
        .await
        .unwrap();
    assert_eq!(tags.tag_set().len(), 1);
    assert_eq!((tags.tag_set()[0].key(), tags.tag_set()[0].value()), ("label", "source"));

    client
        .copy_object()
        .bucket(COPY_DEST_BUCKET)
        .key("replaced")
        .copy_source(COPY_SOURCE_PATH)
        .metadata_directive(MetadataDirective::Replace)
        .metadata("destination", "replacement")
        .tagging_directive(TaggingDirective::Replace)
        .send()
        .await
        .unwrap();
    let replaced = client
        .get_object()
        .bucket(COPY_DEST_BUCKET)
        .key("replaced")
        .send()
        .await
        .unwrap();
    assert_eq!(replaced.metadata().unwrap().get("destination").map(String::as_str), Some("replacement"));
    assert!(!replaced.metadata().unwrap().contains_key("source"));
    assert_eq!(replaced.body.collect().await.unwrap().into_bytes().as_ref(), b"hello");
    let tags = client
        .get_object_tagging()
        .bucket(COPY_DEST_BUCKET)
        .key("replaced")
        .send()
        .await
        .unwrap();
    assert!(tags.tag_set().is_empty());

    const LOCK_BUCKET: &str = "copy-lock-offset";
    const RETAIN_UNTIL: &str = "x-amz-object-lock-retain-until-date";
    const CUTOFF: &str = "2099-01-02T13:00:00.123456789-05:00";
    client
        .create_bucket()
        .bucket(LOCK_BUCKET)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await
        .unwrap();
    client
        .copy_object()
        .bucket(LOCK_BUCKET)
        .key("retained")
        .copy_source(COPY_SOURCE_PATH)
        .customize()
        .mutate_request(|request| {
            request.headers_mut().insert("x-amz-object-lock-mode", "GOVERNANCE");
            request.headers_mut().insert(RETAIN_UNTIL, CUTOFF);
        })
        .send()
        .await
        .expect("copy with a non-UTC retain-until date");
    let info = super::get_global_app_context()
        .unwrap()
        .object_store()
        .get_object_info(LOCK_BUCKET, "retained", &rustfs_ecstore::api::object::ObjectOptions::default())
        .await
        .expect("read the committed copy");
    assert_eq!(info.user_defined.get(RETAIN_UNTIL).map(String::as_str), Some(CUTOFF));

    let etag = source.e_tag().unwrap();
    let weak = format!("W/{etag}");
    let modified = client
        .head_object()
        .bucket(COPY_SOURCE_BUCKET)
        .key(COPY_SOURCE_KEY)
        .send()
        .await
        .unwrap()
        .last_modified()
        .unwrap()
        .fmt(aws_sdk_s3::primitives::DateTimeFormat::HttpDate)
        .unwrap();
    let missing_source = format!("{COPY_SOURCE_BUCKET}/absent");
    let versions = [
        format!("{COPY_SOURCE_PATH}?versionId="),
        format!("{COPY_SOURCE_PATH}?versionId=null"),
        format!("{COPY_SOURCE_PATH}?versionId=malformed"),
    ];
    for (name, source, header) in [
        ("missing", missing_source.as_str(), None),
        ("empty-version", versions[0].as_str(), None),
        ("null-version", versions[1].as_str(), None),
        ("malformed-version", versions[2].as_str(), None),
        ("match-wildcard", COPY_SOURCE_PATH, Some(("x-amz-copy-source-if-match", "*"))),
        ("match-quoted", COPY_SOURCE_PATH, Some(("x-amz-copy-source-if-match", etag))),
        (
            "match-bare",
            COPY_SOURCE_PATH,
            Some(("x-amz-copy-source-if-match", etag.trim_matches('"'))),
        ),
        ("match-weak", COPY_SOURCE_PATH, Some(("x-amz-copy-source-if-match", weak.as_str()))),
        ("none-match-wildcard", COPY_SOURCE_PATH, Some(("x-amz-copy-source-if-none-match", "*"))),
        (
            "none-match-weak",
            COPY_SOURCE_PATH,
            Some(("x-amz-copy-source-if-none-match", weak.as_str())),
        ),
        (
            "modified-equal",
            COPY_SOURCE_PATH,
            Some(("x-amz-copy-source-if-modified-since", modified.as_str())),
        ),
        (
            "modified-future",
            COPY_SOURCE_PATH,
            Some(("x-amz-copy-source-if-modified-since", "Fri, 01 Jan 2100 00:00:00 GMT")),
        ),
        (
            "modified-invalid",
            COPY_SOURCE_PATH,
            Some(("x-amz-copy-source-if-modified-since", "invalid")),
        ),
        (
            "unmodified-past",
            COPY_SOURCE_PATH,
            Some(("x-amz-copy-source-if-unmodified-since", "Sat, 01 Jan 2000 00:00:00 GMT")),
        ),
        (
            "unmodified-invalid",
            COPY_SOURCE_PATH,
            Some(("x-amz-copy-source-if-unmodified-since", "invalid")),
        ),
        ("destination-match-refusal", COPY_SOURCE_PATH, Some(("if-match", "\"different\""))),
        (
            "destination-non-wildcard-none-match",
            COPY_SOURCE_PATH,
            Some(("if-none-match", "\"different\"")),
        ),
        ("copy-with-tags", COPY_SOURCE_PATH, Some(("x-amz-tagging", "label=other"))),
        (
            "access-point",
            "arn:aws:s3:us-east-1:123456789012:accesspoint/fixture/object/source",
            None,
        ),
    ] {
        let header = header.map(|(name, value)| (name, value.to_owned()));
        let answer = client
            .copy_object()
            .bucket(COPY_DEST_BUCKET)
            .key("copied")
            .copy_source(source)
            .customize()
            .mutate_request(move |request| {
                if let Some((name, value)) = &header {
                    request.headers_mut().insert(*name, value.clone());
                }
            })
            .send()
            .await;
        let expected = match name {
            "missing" => Some(("NoSuchKey", 404)),
            "empty-version" => Some(("InvalidArgument", 400)),
            "malformed-version" => Some(("InternalError", 500)),
            "none-match-wildcard" | "match-weak" | "modified-equal" | "unmodified-past" | "destination-match-refusal" => {
                Some(("PreconditionFailed", 412))
            }
            "modified-invalid" | "unmodified-invalid" => Some(("InvalidArgument", 400)),
            "destination-non-wildcard-none-match" | "access-point" => Some(("NotImplemented", 501)),
            "copy-with-tags" => Some(("InvalidRequest", 400)),
            "null-version" | "match-quoted" | "match-bare" | "match-wildcard" | "none-match-weak" | "modified-future" => None,
            _ => panic!("missing expectation: {name}"),
        };
        if let Some((code, status)) = expected {
            let error = answer.expect_err(name);
            assert_eq!(super::refusal(&error), (Some(code.to_owned()), Some(status)), "{name}");
        } else {
            let output = answer.expect(name);
            assert_eq!(output.copy_object_result().unwrap().e_tag(), Some(etag), "{name}");
        }
    }
    let reserved = client
        .copy_object()
        .bucket("sthree-copy-contract")
        .key("reserved")
        .copy_source(COPY_SOURCE_PATH)
        .send()
        .await;
    assert_eq!(super::outcome(reserved), Ok(()), "reserved-shaped destination bucket");
    copy_authorization_contract(&client, &server.endpoint()).await;
    server.shutdown().await;
}

async fn copy_authorization_contract(root: &Client, endpoint: &str) {
    use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};

    for bucket in [COPY_SOURCE_BUCKET, COPY_DEST_BUCKET] {
        root.put_bucket_versioning()
            .bucket(bucket)
            .versioning_configuration(
                VersioningConfiguration::builder()
                    .status(BucketVersioningStatus::Enabled)
                    .build(),
            )
            .send()
            .await
            .expect("enable versioning for copy");
    }
    let source = root
        .put_object()
        .bucket(COPY_SOURCE_BUCKET)
        .key(COPY_SOURCE_KEY)
        .tagging("label=versioned")
        .body(ByteStream::from_static(b"versioned"))
        .send()
        .await
        .expect("write versioned source");
    let source_version = source.version_id().expect("versioned source");
    let versioned = format!("{COPY_SOURCE_PATH}?versionId={source_version}");
    let copied = root
        .copy_object()
        .bucket(COPY_DEST_BUCKET)
        .key("versioned")
        .copy_source(&versioned)
        .send()
        .await
        .expect("copy a specific version");
    assert_eq!(copied.copy_source_version_id(), Some(source_version));
    let copied_version = copied.version_id().expect("destination version");
    assert_ne!(copied_version, source_version);
    let readback = root
        .get_object()
        .bucket(COPY_DEST_BUCKET)
        .key("versioned")
        .version_id(copied_version)
        .send()
        .await
        .expect("read the returned destination version");
    assert_eq!(readback.body.collect().await.unwrap().into_bytes().as_ref(), b"versioned");

    // Each identity lacks exactly the permission that must refuse its copy.
    let mut failures = Vec::new();
    for (user, source, read_actions, allow_write) in [
        ("copynosourceread", COPY_SOURCE_PATH, &["s3:GetObjectTagging"][..], true),
        ("copynodestwrite", COPY_SOURCE_PATH, &["s3:GetObject", "s3:GetObjectTagging"][..], false),
        ("copynosourcetags", COPY_SOURCE_PATH, &["s3:GetObject"][..], true),
        (
            "copynoversionread",
            versioned.as_str(),
            &["s3:GetObject", "s3:GetObjectVersionTagging"][..],
            true,
        ),
    ] {
        super::create_user_without_a_policy(user).await;
        let mut statements = vec![serde_json::json!({
            "Effect": "Allow", "Action": read_actions, "Resource": format!("arn:aws:s3:::{COPY_SOURCE_BUCKET}/*"),
        })];
        if allow_write {
            statements.push(serde_json::json!({
                "Effect": "Allow", "Action": "s3:PutObject", "Resource": format!("arn:aws:s3:::{COPY_DEST_BUCKET}/*"),
            }));
        }
        let document = serde_json::json!({"Version": "2012-10-17", "Statement": statements});
        let policy = rustfs_policy::policy::Policy::parse_config(document.to_string().as_bytes()).expect("parse test policy");
        let iam = super::get_global_app_context().unwrap().iam().handle();
        iam.set_policy(user, policy).await.unwrap();
        iam.policy_db_set(user, rustfs_iam::store::UserType::Reg, false, user)
            .await
            .unwrap();
        let scoped = s3_client(endpoint, user, super::USER_SECRET_KEY);
        let answer = scoped
            .copy_object()
            .bucket(COPY_DEST_BUCKET)
            .key(user)
            .copy_source(source)
            .send()
            .await
            .err()
            .map(|error| super::refusal(&error));
        if answer != Some((Some("AccessDenied".to_owned()), Some(403))) {
            failures.push((user, "copy", answer));
        }
        let readback = root
            .get_object()
            .bucket(COPY_DEST_BUCKET)
            .key(user)
            .send()
            .await
            .err()
            .map(|error| super::refusal(&error));
        if readback != Some((Some("NoSuchKey".to_owned()), Some(404))) {
            failures.push((user, "readback", readback));
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

#[test]
#[serial_test::serial]
fn gateway_copy_object_wire_contract() {
    with_stack(super::GATEWAY, copy_contract);
}

async fn upload_part_copy_contract(server: super::RustFSServer) {
    let bucket = "native-copy-part";
    let root = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
    create_bucket_in_the_store(bucket).await;
    let source = root
        .put_object()
        .bucket(bucket)
        .key("source")
        .body(ByteStream::from_static(b"copy-data"))
        .send()
        .await
        .expect("write copy source");
    let upload = root
        .create_multipart_upload()
        .bucket(bucket)
        .key("destination")
        .send()
        .await
        .expect("create copy destination");
    let id = upload.upload_id().expect("upload id");
    for (user, read, write) in [
        ("partcopyread", true, false),
        ("partcopywrite", false, true),
        ("partcopyboth", true, true),
    ] {
        super::create_user_without_a_policy(user).await;
        let mut statements = Vec::new();
        for (allowed, action, key) in [(read, "s3:GetObject", "source"), (write, "s3:PutObject", "destination")] {
            if allowed {
                statements.push(
                    serde_json::json!({"Effect": "Allow", "Action": action, "Resource": format!("arn:aws:s3:::{bucket}/{key}")}),
                );
            }
        }
        let document = serde_json::json!({"Version": "2012-10-17", "Statement": statements});
        let policy = rustfs_policy::policy::Policy::parse_config(document.to_string().as_bytes()).expect("copy part policy");
        let iam = super::get_global_app_context().expect("server context").iam().handle();
        iam.set_policy(user, policy).await.expect("install copy part policy");
        iam.policy_db_set(user, rustfs_iam::store::UserType::Reg, false, user)
            .await
            .expect("attach copy part policy");
        let scoped = s3_client(&server.endpoint(), user, super::USER_SECRET_KEY);
        let result = scoped
            .upload_part_copy()
            .bucket(bucket)
            .key("destination")
            .upload_id(if read && write { id } else { "missing-upload" })
            .part_number(1)
            .copy_source(format!("{bucket}/source"))
            .send()
            .await;
        if read && write {
            let copied = result.expect("both permissions allow copying");
            let copied = copied.copy_part_result().expect("copy part result");
            assert_eq!(copied.e_tag(), source.e_tag());
            assert!(copied.last_modified().is_some());
        } else {
            assert_eq!(
                super::refusal(&result.expect_err("both permissions are required")),
                (Some("AccessDenied".to_owned()), Some(403))
            );
        }
    }
    for (range, condition, code, status) in [
        (Some("bytes=99-100"), None, "InvalidRequest", 400),
        (Some("bytes=0-9"), None, "InvalidArgument", 400),
        (Some("bytes=-10"), None, "InvalidArgument", 400),
        (None, Some("\"wrong-etag\""), "PreconditionFailed", 412),
    ] {
        let error = root
            .upload_part_copy()
            .bucket(bucket)
            .key("destination")
            .upload_id(id)
            .part_number(2)
            .copy_source(format!("{bucket}/source"))
            .set_copy_source_range(range.map(str::to_owned))
            .set_copy_source_if_match(condition.map(str::to_owned))
            .send()
            .await
            .expect_err("copy condition refusal");
        assert_eq!(super::refusal(&error), (Some(code.to_owned()), Some(status)));
    }
    let parts = root
        .list_parts()
        .bucket(bucket)
        .key("destination")
        .upload_id(id)
        .send()
        .await
        .expect("list copied parts");
    assert_eq!(parts.parts().len(), 1, "refused copies must leave no second part");
    assert_eq!(parts.parts()[0].size(), Some(9));
    root.complete_multipart_upload()
        .bucket(bucket)
        .key("destination")
        .upload_id(id)
        .multipart_upload(
            CompletedMultipartUpload::builder()
                .parts(part(Some(1), source.e_tag().expect("source ETag")))
                .build(),
        )
        .send()
        .await
        .expect("complete copied upload");
    let bytes = root
        .get_object()
        .bucket(bucket)
        .key("destination")
        .send()
        .await
        .expect("read copied object")
        .body
        .collect()
        .await
        .expect("complete copied body")
        .into_bytes();
    assert_eq!(bytes.as_ref(), b"copy-data");
    server.shutdown().await;
}

#[test]
#[serial_test::serial]
fn gateway_upload_part_copy_wire_contract() {
    with_stack(super::GATEWAY, upload_part_copy_contract);
}

#[test]
#[serial_test::serial]
fn gateway_upload_part_copy_checks_source_owner() {
    with_stack(super::GATEWAY, |server| async move {
        const BUCKET: &str = "copy-part-source-owner";
        create_bucket_in_the_store(BUCKET).await;
        let root = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
        let owner = root
            .get_bucket_acl()
            .bucket(BUCKET)
            .send()
            .await
            .expect("read source owner")
            .owner()
            .and_then(|owner| owner.id())
            .expect("source owner ID")
            .to_owned();
        root.put_object()
            .bucket(BUCKET)
            .key("source")
            .body(ByteStream::from_static(b"copy-data"))
            .send()
            .await
            .expect("write source");
        let upload = root
            .create_multipart_upload()
            .bucket(BUCKET)
            .key("destination")
            .send()
            .await
            .expect("create upload");
        let id = upload.upload_id().expect("upload ID");
        let denied = root
            .upload_part_copy()
            .bucket(BUCKET)
            .key("destination")
            .upload_id(id)
            .part_number(1)
            .copy_source(format!("{BUCKET}/source"))
            .expected_source_bucket_owner("different-owner")
            .send()
            .await
            .expect_err("wrong source owner must be denied");
        assert_eq!(super::refusal(&denied), (Some("AccessDenied".to_owned()), Some(403)));
        let parts = root
            .list_parts()
            .bucket(BUCKET)
            .key("destination")
            .upload_id(id)
            .send()
            .await
            .expect("list upload parts");
        assert!(parts.parts().is_empty(), "owner mismatch must not write a part");
        let accepted = root
            .upload_part_copy()
            .bucket(BUCKET)
            .key("destination")
            .upload_id(id)
            .part_number(1)
            .copy_source(format!("{BUCKET}/source"))
            .expected_source_bucket_owner(owner)
            .send()
            .await
            .expect("matching source owner");
        assert!(accepted.copy_part_result().and_then(|part| part.e_tag()).is_some());
        let parts = root
            .list_parts()
            .bucket(BUCKET)
            .key("destination")
            .upload_id(id)
            .send()
            .await
            .expect("list copied part");
        assert_eq!(parts.parts().len(), 1);
        assert_eq!(parts.parts()[0].size(), Some(9));
        server.shutdown().await;
    });
}

#[test]
#[serial_test::serial]
fn gateway_copy_object_checks_source_owner_before_overwriting() {
    with_stack(super::GATEWAY, copy_object_checks_source_owner_before_overwriting);
}

async fn copy_object_checks_source_owner_before_overwriting(server: rustfs::embedded::RustFSServer) {
    const SOURCE: &str = "copy-object-source-owner";
    const DESTINATION: &str = "copy-object-owner-target";
    create_bucket_in_the_store(SOURCE).await;
    create_bucket_in_the_store(DESTINATION).await;
    let root = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
    let owner = root
        .get_bucket_acl()
        .bucket(SOURCE)
        .send()
        .await
        .expect("read source bucket owner")
        .owner()
        .and_then(|owner| owner.id())
        .expect("source owner ID")
        .to_owned();
    for (bucket, key, bytes) in [
        (SOURCE, "source", b"source-data".as_slice()),
        (DESTINATION, "existing", b"original".as_slice()),
    ] {
        root.put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(bytes.to_vec()))
            .send()
            .await
            .expect("write copy fixture");
    }
    let denied = root
        .copy_object()
        .bucket(DESTINATION)
        .key("existing")
        .copy_source(format!("{SOURCE}/source"))
        .expected_source_bucket_owner("different-owner")
        .send()
        .await
        .expect_err("wrong source owner must be denied");
    assert_eq!(super::refusal(&denied), (Some("AccessDenied".to_owned()), Some(403)));
    let original = root
        .get_object()
        .bucket(DESTINATION)
        .key("existing")
        .send()
        .await
        .expect("read destination after denial")
        .body
        .collect()
        .await
        .expect("read original bytes")
        .into_bytes();
    assert_eq!(original.as_ref(), b"original");
    let denied_new = root
        .copy_object()
        .bucket(DESTINATION)
        .key("not-created")
        .copy_source(format!("{SOURCE}/source"))
        .expected_source_bucket_owner("different-owner")
        .send()
        .await
        .expect_err("wrong source owner must not create a destination");
    assert_eq!(super::refusal(&denied_new), (Some("AccessDenied".to_owned()), Some(403)));
    let missing = root
        .get_object()
        .bucket(DESTINATION)
        .key("not-created")
        .send()
        .await
        .expect_err("the denied copy must leave no object");
    assert_eq!(super::refusal(&missing).1, Some(404));
    root.copy_object()
        .bucket(DESTINATION)
        .key("existing")
        .copy_source(format!("{SOURCE}/source"))
        .expected_source_bucket_owner(owner)
        .send()
        .await
        .expect("matching source owner permits copy");
    let copied = root
        .get_object()
        .bucket(DESTINATION)
        .key("existing")
        .send()
        .await
        .expect("read matching-owner copy")
        .body
        .collect()
        .await
        .expect("read copied bytes")
        .into_bytes();
    assert_eq!(copied.as_ref(), b"source-data");
    server.shutdown().await;
}
