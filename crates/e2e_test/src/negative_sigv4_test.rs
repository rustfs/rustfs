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

//! Negative header-SigV4 regression suite (backlog#1151 sec-1).
//!
//! RustFS delegates SigV4 verification to the `s3s` dependency, so nothing in
//! this repository pins OUR end-to-end wiring of it: a future dependency swap
//! or misconfiguration could silently start accepting forged header
//! signatures. These tests send REJECTED SigV4 header-auth requests against a
//! live server and assert the HTTP status plus the S3 error code in the
//! response XML, guarding the rejection contract regardless of who performs
//! the underlying verification.
//!
//! Signatures are hand-built (rather than produced by the AWS SDK, which
//! cannot emit an invalid signature) by reusing the primitive HMAC/scope
//! helpers from `rustfs_signer::request_signature_v4`. This gives the test
//! full control over the timestamp, secret key, signed payload hash, and the
//! final signature bytes.
//!
//! Missing-credential negatives are intentionally NOT duplicated here: those
//! are already covered by `multipart_auth_test` (anonymous / no-credential
//! cases) and `anonymous_access_test`. This module covers only PRESENT but
//! rejected header-SigV4 requests.

use crate::common::{RustFSTestEnvironment, init_logging, local_http_client};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use rustfs_signer::constants::{UNSIGNED_PAYLOAD, UNSIGNED_PAYLOAD_TRAILER};
use rustfs_signer::request_signature_v4::{SIGN_V4_ALGORITHM, get_scope, get_signature, get_signing_key};
use std::fmt::Write as _;
use std::io::Cursor;
use time::macros::format_description;
use time::{Duration, OffsetDateTime};
use tracing::info;

const REGION: &str = "us-east-1";
const BUCKET: &str = "negative-sigv4-bucket";

/// Lowercase hex encoding (matches SigV4 canonical hex format).
fn hex_lower(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn sha256_hex(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex_lower(&Sha256::digest(data))
}

fn amz_datetime(t: OffsetDateTime) -> String {
    let fmt = format_description!("[year][month][day]T[hour][minute][second]Z");
    t.format(&fmt).expect("format x-amz-date")
}

/// A minimal hand-rolled SigV4 header signer with full control over every
/// input, so tests can deliberately produce forged / stale / mismatched
/// requests. Always signs exactly `host;x-amz-content-sha256;x-amz-date`.
struct SigV4 {
    access_key: String,
    secret_key: String,
    host: String,
    time: OffsetDateTime,
}

struct SignedHeaders {
    authorization: String,
    amz_date: String,
    content_sha256: String,
}

impl SigV4 {
    fn new(env: &RustFSTestEnvironment) -> Self {
        Self {
            access_key: env.access_key.clone(),
            secret_key: env.secret_key.clone(),
            host: env.address.clone(),
            time: OffsetDateTime::now_utc(),
        }
    }

    /// Build the Authorization header (and the companion `x-amz-date` /
    /// `x-amz-content-sha256` header values) for a request.
    ///
    /// `content_sha256` is the value placed in the `x-amz-content-sha256`
    /// header AND folded into the canonical request — pass the hash of the
    /// body you *claim* to send, which may differ from what you actually send.
    fn sign(&self, method: &str, path: &str, canonical_query: &str, content_sha256: &str) -> SignedHeaders {
        self.sign_with_extra_headers(method, path, canonical_query, content_sha256, &[])
    }

    /// Sign additional request headers while preserving SigV4's lowercase,
    /// lexicographically sorted canonical-header representation.
    fn sign_with_extra_headers(
        &self,
        method: &str,
        path: &str,
        canonical_query: &str,
        content_sha256: &str,
        extra_signed_headers: &[(&str, &str)],
    ) -> SignedHeaders {
        let amz_date = amz_datetime(self.time);
        let mut canonical_header_values = vec![
            ("host", self.host.as_str()),
            ("x-amz-content-sha256", content_sha256),
            ("x-amz-date", amz_date.as_str()),
        ];
        canonical_header_values.extend(extra_signed_headers.iter().copied());
        canonical_header_values.sort_unstable_by(|left, right| left.0.cmp(right.0));

        let signed_headers = canonical_header_values
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join(";");
        let mut canonical_headers = String::new();
        for (name, value) in canonical_header_values {
            let _ = writeln!(canonical_headers, "{name}:{value}");
        }
        let canonical_request =
            format!("{method}\n{path}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{content_sha256}");

        let scope = get_scope(REGION, self.time, "s3");
        let string_to_sign = format!("{SIGN_V4_ALGORITHM}\n{amz_date}\n{scope}\n{}", sha256_hex(canonical_request.as_bytes()));
        let signing_key = get_signing_key(&self.secret_key, REGION, self.time, "s3");
        let signature = get_signature(signing_key, &string_to_sign);

        let credential = format!("{}/{scope}", self.access_key);
        let authorization =
            format!("{SIGN_V4_ALGORITHM} Credential={credential}, SignedHeaders={signed_headers}, Signature={signature}");

        SignedHeaders {
            authorization,
            amz_date,
            content_sha256: content_sha256.to_string(),
        }
    }
}

/// Send a request carrying explicit SigV4 headers. `reqwest` populates `Host`
/// (matching the signed host) and `Content-Length` automatically.
async fn send_signed(
    env: &RustFSTestEnvironment,
    method: reqwest::Method,
    path: &str,
    headers: &SignedHeaders,
    body: Option<Vec<u8>>,
) -> reqwest::Result<reqwest::Response> {
    let url = format!("{}{}", env.url, path);
    let mut builder = local_http_client()
        .request(method, &url)
        .header("x-amz-date", &headers.amz_date)
        .header("x-amz-content-sha256", &headers.content_sha256)
        .header("authorization", &headers.authorization);
    if let Some(body) = body {
        builder = builder.body(body);
    }
    builder.send().await
}

/// Send a request with a raw (possibly malformed) Authorization header while
/// keeping the other SigV4 headers well-formed.
async fn send_raw_authorization(
    env: &RustFSTestEnvironment,
    method: reqwest::Method,
    path: &str,
    authorization: &str,
) -> reqwest::Result<reqwest::Response> {
    let url = format!("{}{}", env.url, path);
    local_http_client()
        .request(method, &url)
        .header("x-amz-date", amz_datetime(OffsetDateTime::now_utc()))
        .header("x-amz-content-sha256", UNSIGNED_PAYLOAD)
        .header("authorization", authorization)
        .send()
        .await
}

fn assert_error_code(body: &str, code: &str) {
    assert!(
        body.contains(&format!("<Code>{code}</Code>")),
        "expected S3 error code <Code>{code}</Code> in response body, got:\n{body}"
    );
}

async fn setup(env: &mut RustFSTestEnvironment) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    env.start_rustfs_server(vec![]).await?;
    env.create_test_bucket(BUCKET).await?;
    Ok(())
}

async fn build_single_member_archive(
    member_key: &str,
    member_body: &[u8],
) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
    let mut builder = tokio_tar::Builder::new(Cursor::new(Vec::new()));
    let mut header = tokio_tar::Header::new_gnu();
    header.set_size(member_body.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder.append_data(&mut header, member_key, Cursor::new(member_body)).await?;
    Ok(builder.into_inner().await?.into_inner())
}

fn sha256_base64(data: &[u8]) -> String {
    use sha2::{Digest, Sha256};

    base64_simd::STANDARD.encode_to_string(Sha256::digest(data))
}

fn encode_unsigned_aws_chunked_with_sha256_trailer(decoded: &[u8]) -> Vec<u8> {
    let checksum = sha256_base64(decoded);
    let mut encoded = format!("{:x}\r\n", decoded.len()).into_bytes();
    encoded.extend_from_slice(decoded);
    encoded.extend_from_slice(b"\r\n0\r\n");
    encoded.extend_from_slice(format!("x-amz-checksum-sha256:{checksum}\r\n\r\n").as_bytes());
    encoded
}

/// Sign multiple chunks and the terminating 0-length chunk independently of the
/// server decoder, returning each framed chunk separately so tests can reorder
/// or truncate individual frames.
fn encode_signed_aws_chunked_frames(signer: &SigV4, headers: &SignedHeaders, chunks: &[&[u8]]) -> Vec<Vec<u8>> {
    let mut previous = headers
        .authorization
        .rsplit_once("Signature=")
        .expect("seed signature")
        .1
        .to_string();
    let mut frames = Vec::with_capacity(chunks.len() + 1);
    for chunk in chunks.iter().copied().chain(std::iter::once(b"".as_slice())) {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{previous}\n{}\n{}",
            headers.amz_date,
            get_scope(REGION, signer.time, "s3"),
            sha256_hex(b""),
            sha256_hex(chunk),
        );
        previous = get_signature(get_signing_key(&signer.secret_key, REGION, signer.time, "s3"), &string_to_sign);
        let mut frame = format!("{:x};chunk-signature={previous}\r\n", chunk.len()).into_bytes();
        frame.extend_from_slice(chunk);
        frame.extend_from_slice(b"\r\n");
        frames.push(frame);
    }
    frames
}

/// Sign the data and terminating chunks independently of the server decoder.
fn encode_signed_aws_chunked(signer: &SigV4, headers: &SignedHeaders, decoded: &[u8], trailer: bool) -> Vec<u8> {
    let mut previous = headers
        .authorization
        .rsplit_once("Signature=")
        .expect("seed signature")
        .1
        .to_string();
    let mut encoded = Vec::new();
    for chunk in [decoded, b"".as_slice()] {
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-PAYLOAD\n{}\n{}\n{previous}\n{}\n{}",
            headers.amz_date,
            get_scope(REGION, signer.time, "s3"),
            sha256_hex(b""),
            sha256_hex(chunk),
        );
        previous = get_signature(get_signing_key(&signer.secret_key, REGION, signer.time, "s3"), &string_to_sign);
        encoded.extend_from_slice(format!("{:x};chunk-signature={previous}\r\n", chunk.len()).as_bytes());
        encoded.extend_from_slice(chunk);
        encoded.extend_from_slice(b"\r\n");
    }
    if trailer {
        let checksum = sha256_base64(decoded);
        let canonical = format!("x-amz-checksum-sha256:{checksum}\n");
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256-TRAILER\n{}\n{}\n{previous}\n{}",
            headers.amz_date,
            get_scope(REGION, signer.time, "s3"),
            sha256_hex(canonical.as_bytes()),
        );
        let signature = get_signature(get_signing_key(&signer.secret_key, REGION, signer.time, "s3"), &string_to_sign);
        encoded.extend_from_slice(
            format!("x-amz-checksum-sha256:{checksum}\r\nx-amz-trailer-signature:{signature}\r\n\r\n").as_bytes(),
        );
    }
    encoded
}

async fn assert_signature_refusal_preserves_part(
    client: &aws_sdk_s3::Client,
    key: &str,
    upload_id: &str,
    overwrite: reqwest::RequestBuilder,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let original = b"abc";
    let uploaded = client
        .upload_part()
        .bucket(BUCKET)
        .key(key)
        .upload_id(upload_id)
        .part_number(1)
        .body(aws_sdk_s3::primitives::ByteStream::from_static(original))
        .send()
        .await?;
    let etag = uploaded.e_tag().ok_or("successful UploadPart omitted ETag")?;
    assert_eq!(etag.trim_matches('"'), "900150983cd24fb0d6963f7d28e17f72");

    let response = overwrite.send().await?;
    assert_eq!(response.status().as_u16(), 403);
    assert_error_code(&response.text().await?, "SignatureDoesNotMatch");

    let listed = client
        .list_parts()
        .bucket(BUCKET)
        .key(key)
        .upload_id(upload_id)
        .send()
        .await?;
    let [part] = listed.parts() else {
        panic!("the original part must be the only listed part");
    };
    assert_eq!((part.part_number(), part.size(), part.e_tag()), (Some(1), Some(3), Some(etag)));
    let part = aws_sdk_s3::types::CompletedPart::builder().part_number(1).e_tag(etag).build();
    client
        .complete_multipart_upload()
        .bucket(BUCKET)
        .key(key)
        .upload_id(upload_id)
        .multipart_upload(aws_sdk_s3::types::CompletedMultipartUpload::builder().parts(part).build())
        .send()
        .await?;
    let object = client.get_object().bucket(BUCKET).key(key).send().await?;
    assert_eq!(object.body.collect().await?.into_bytes().as_ref(), original);
    Ok(())
}

/// Exercise decoder failures through both storage publication boundaries.
#[tokio::test]
async fn aws_chunked_named_errors_reject_put_and_upload_part() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;
    let client = env.create_s3_client();
    let decoded = b"private-chunked-fixture-body";
    let mut failures = Vec::new();
    for multipart in [false, true] {
        for (case, expected_status, expected_code) in [
            ("signature", 403, "SignatureDoesNotMatch"),
            ("final-signature", 403, "SignatureDoesNotMatch"),
            ("format", 400, "IncompleteBody"),
            ("metadata-at-limit", 400, "IncompleteBody"),
            ("metadata-over-limit", 400, "EntityTooLarge"),
            ("chunk-over-limit", 400, "EntityTooLarge"),
            ("trailers-over-limit", 400, "IncompleteBody"),
            ("too-many-trailers", 400, "IncompleteBody"),
        ] {
            let key = format!("chunked-{case}-{multipart}.bin");
            let upload_id = if multipart {
                Some(
                    client
                        .create_multipart_upload()
                        .bucket(BUCKET)
                        .key(&key)
                        .send()
                        .await?
                        .upload_id()
                        .ok_or("missing upload ID")?
                        .to_owned(),
                )
            } else {
                None
            };
            let query = upload_id
                .as_ref()
                .map(|id| format!("partNumber=1&uploadId={}", urlencoding::encode(id)))
                .unwrap_or_default();
            let path = format!("/{BUCKET}/{key}");
            let target = if query.is_empty() {
                path.clone()
            } else {
                format!("{path}?{query}")
            };
            let signer = SigV4::new(&env);
            let unsigned = matches!(case, "trailers-over-limit" | "too-many-trailers");
            let mode = if unsigned {
                UNSIGNED_PAYLOAD_TRAILER
            } else {
                "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
            };
            let length = decoded.len().to_string();
            let mut extra = vec![
                ("content-encoding", "aws-chunked"),
                ("x-amz-decoded-content-length", length.as_str()),
            ];
            if unsigned {
                extra.push(("x-amz-trailer", "x-amz-checksum-sha256"));
            }
            let headers = signer.sign_with_extra_headers("PUT", &path, &query, mode, &extra);
            let encoded = match case {
                "signature" | "final-signature" => {
                    let mut body = encode_signed_aws_chunked(&signer, &headers, decoded, false);
                    let offset = if case == "signature" {
                        body.windows(2).position(|w| w == b"\r\n").expect("chunk header") + 2
                    } else {
                        body.len() - 5
                    };
                    body[offset] = if body[offset] == b'a' { b'b' } else { b'a' };
                    body
                }
                "format" => b"invalid-chunk-size\r\n".to_vec(),
                "metadata-at-limit" | "metadata-over-limit" => {
                    let size = if case == "metadata-at-limit" { 1024 } else { 1025 };
                    let mut body = vec![b'z'; size - 2];
                    body.extend_from_slice(b"\r\n");
                    body
                }
                "chunk-over-limit" => format!("10000001;chunk-signature={}\r\n", "0".repeat(64)).into_bytes(),
                "trailers-over-limit" | "too-many-trailers" => {
                    let mut body = format!("{:x}\r\n", decoded.len()).into_bytes();
                    body.extend_from_slice(decoded);
                    body.extend_from_slice(b"\r\n0\r\n");
                    if case == "trailers-over-limit" {
                        body.extend_from_slice(format!("x-private:{}\r\n\r\n", "v".repeat(16385 - 14)).as_bytes());
                    } else {
                        body.extend_from_slice("x-private:v\r\n".repeat(101).as_bytes());
                        body.extend_from_slice(b"\r\n");
                    }
                    body
                }
                _ => unreachable!("all fixtures are enumerated"),
            };
            let mut request = local_http_client()
                .put(format!("{}{target}", env.url))
                .header("authorization", &headers.authorization)
                .header("x-amz-content-sha256", &headers.content_sha256)
                .header("x-amz-date", &headers.amz_date);
            for (name, value) in extra {
                request = request.header(name, value);
            }
            let request = request.body(encoded).timeout(std::time::Duration::from_secs(20));
            let overwrite = (multipart && matches!(case, "signature" | "final-signature"))
                .then(|| request.try_clone().expect("the request body is held in memory"));
            let response = request.send().await?;
            let status = response.status().as_u16();
            let body = response.text().await?;
            eprintln!("aws-chunked {case} multipart={multipart}: HTTP {status}, {body}");
            if status != expected_status || !body.contains(&format!("<Code>{expected_code}</Code>")) {
                failures.push(format!(
                    "{case} multipart={multipart}: expected {expected_status} {expected_code}, got {status} {body}"
                ));
            }
            for private in [
                "private-chunked-fixture-body",
                "chunk-signature=",
                "AwsChunkedStreamError",
                "x-private",
            ] {
                if body.contains(private) {
                    failures.push(format!("{case}: response exposed {private}"));
                }
            }
            let absent = client
                .get_object()
                .bucket(BUCKET)
                .key(&key)
                .send()
                .await
                .expect_err("a rejected body must not publish an object");
            assert_eq!(absent.as_service_error().and_then(ProvideErrorMetadata::code), Some("NoSuchKey"));
            if let Some(id) = upload_id {
                let parts = client.list_parts().bucket(BUCKET).key(&key).upload_id(&id).send().await?;
                assert!(parts.parts().is_empty(), "{case}: rejected UploadPart published a part");
                if let Some(overwrite) = overwrite {
                    assert_signature_refusal_preserves_part(&client, &key, &id, overwrite).await?;
                    continue;
                }
                client
                    .abort_multipart_upload()
                    .bucket(BUCKET)
                    .key(&key)
                    .upload_id(id)
                    .send()
                    .await?;
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// Covers the remaining two `backlog#1151` `sec-3` streaming signed-chunk negative
/// cases across both `PutObject` and `UploadPart`:
/// 1. Truncated terminating 0-length chunk (stream ends after data chunks with no
///    terminating `0;chunk-signature=...` frame, or cuts off mid-terminator).
/// 2. Reordered signed chunks (two validly signed chunks swapped on the wire so
///    the `previous_signature` HMAC chain breaks -> `403 SignatureDoesNotMatch`).
#[tokio::test]
async fn aws_chunked_signed_truncated_terminator_and_reordered_chunks_are_rejected()
-> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;
    let client = env.create_s3_client();
    let chunk_a = b"sec3-signed-chunk-alpha|";
    let chunk_b = b"sec3-signed-chunk-beta!";
    let mut combined = Vec::with_capacity(chunk_a.len() + chunk_b.len());
    combined.extend_from_slice(chunk_a);
    combined.extend_from_slice(chunk_b);
    let decoded_len = combined.len().to_string();

    // Positive multi-chunk control: validly ordered signed chunks + terminator succeed.
    {
        let key = "sec3-signed-multichunk-valid.bin";
        let path = format!("/{BUCKET}/{key}");
        let signer = SigV4::new(&env);
        let extra = [
            ("content-encoding", "aws-chunked"),
            ("x-amz-decoded-content-length", decoded_len.as_str()),
        ];
        let headers = signer.sign_with_extra_headers("PUT", &path, "", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", &extra);
        let body: Vec<u8> = encode_signed_aws_chunked_frames(&signer, &headers, &[chunk_a, chunk_b])
            .into_iter()
            .flatten()
            .collect();
        let resp = local_http_client()
            .put(format!("{}{path}", env.url))
            .header("authorization", &headers.authorization)
            .header("x-amz-content-sha256", &headers.content_sha256)
            .header("x-amz-date", &headers.amz_date)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-decoded-content-length", &decoded_len)
            .body(body)
            .timeout(std::time::Duration::from_secs(20))
            .send()
            .await?;
        assert_eq!(resp.status().as_u16(), 200, "valid 2-chunk signed control must succeed");
        let stored = client.get_object().bucket(BUCKET).key(key).send().await?;
        assert_eq!(stored.body.collect().await?.into_bytes().as_ref(), combined.as_slice());
    }

    for multipart in [false, true] {
        for case in ["truncated-terminator", "partial-terminator", "reordered-chunks"] {
            let key = format!("sec3-{case}-{multipart}.bin");
            let upload_id = if multipart {
                Some(
                    client
                        .create_multipart_upload()
                        .bucket(BUCKET)
                        .key(&key)
                        .send()
                        .await?
                        .upload_id()
                        .ok_or("missing upload ID")?
                        .to_owned(),
                )
            } else {
                None
            };
            let query = upload_id
                .as_ref()
                .map(|id| format!("partNumber=1&uploadId={}", urlencoding::encode(id)))
                .unwrap_or_default();
            let path = format!("/{BUCKET}/{key}");
            let target = if query.is_empty() {
                path.clone()
            } else {
                format!("{path}?{query}")
            };
            let signer = SigV4::new(&env);
            let extra = [
                ("content-encoding", "aws-chunked"),
                ("x-amz-decoded-content-length", decoded_len.as_str()),
            ];
            let headers = signer.sign_with_extra_headers("PUT", &path, &query, "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", &extra);
            let frames = encode_signed_aws_chunked_frames(&signer, &headers, &[chunk_a, chunk_b]);
            assert_eq!(frames.len(), 3, "expected 2 data frames + 1 terminating 0-length frame");

            let body = match case {
                // Omit the terminating 0-length signed chunk completely.
                "truncated-terminator" => [frames[0].as_slice(), frames[1].as_slice()].concat(),
                // Cut off halfway through the terminating 0-length chunk header.
                "partial-terminator" => [frames[0].as_slice(), frames[1].as_slice(), b"0;chunk-signature=deadbeef"].concat(),
                // Swap chunk 1 and chunk 2 while keeping each chunk's original signature.
                "reordered-chunks" => [frames[1].as_slice(), frames[0].as_slice(), frames[2].as_slice()].concat(),
                _ => unreachable!("enumerated sec-3 negative cases"),
            };

            let resp = local_http_client()
                .put(format!("{}{target}", env.url))
                .header("authorization", &headers.authorization)
                .header("x-amz-content-sha256", &headers.content_sha256)
                .header("x-amz-date", &headers.amz_date)
                .header("content-encoding", "aws-chunked")
                .header("x-amz-decoded-content-length", &decoded_len)
                .body(body)
                .timeout(std::time::Duration::from_secs(20))
                .send()
                .await?;
            let status = resp.status().as_u16();
            let text = resp.text().await?;
            match case {
                "reordered-chunks" => {
                    assert_eq!(
                        status, 403,
                        "reordered signed chunks (multipart={multipart}) must return 403, got {status}: {text}"
                    );
                    assert_error_code(&text, "SignatureDoesNotMatch");
                }
                "truncated-terminator" | "partial-terminator" => {
                    assert_eq!(
                        status, 400,
                        "{case} (multipart={multipart}) must return 400 client error, got {status}: {text}"
                    );
                    assert_error_code(&text, "IncompleteBody");
                }
                _ => unreachable!(),
            }

            let absent = client
                .get_object()
                .bucket(BUCKET)
                .key(&key)
                .send()
                .await
                .expect_err("rejected signed-chunk request must not publish an object");
            assert_eq!(absent.as_service_error().and_then(ProvideErrorMetadata::code), Some("NoSuchKey"));
            if let Some(id) = upload_id {
                let parts = client.list_parts().bucket(BUCKET).key(&key).upload_id(&id).send().await?;
                assert!(parts.parts().is_empty(), "{case}: rejected UploadPart published a part");
                client
                    .abort_multipart_upload()
                    .bucket(BUCKET)
                    .key(&key)
                    .upload_id(id)
                    .send()
                    .await?;
            }
        }
    }

    Ok(())
}

#[tokio::test]
async fn aws_chunked_valid_signed_and_trailer_boundaries_succeed() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;
    let client = env.create_s3_client();
    let decoded = b"valid-chunked-control";
    for (case, multipart) in ["signed", "signed-trailer", "trailer-size-limit", "trailer-count-limit"]
        .into_iter()
        .flat_map(|case| [false, true].map(|multipart| (case, multipart)))
    {
        let key = format!("{case}-{multipart}");
        let upload_id = if multipart {
            Some(
                client
                    .create_multipart_upload()
                    .bucket(BUCKET)
                    .key(&key)
                    .send()
                    .await?
                    .upload_id()
                    .ok_or("missing upload ID")?
                    .to_owned(),
            )
        } else {
            None
        };
        let query = upload_id
            .as_ref()
            .map(|id| format!("partNumber=1&uploadId={}", urlencoding::encode(id)))
            .unwrap_or_default();
        let signer = SigV4::new(&env);
        let path = format!("/{BUCKET}/{key}");
        let target = if query.is_empty() {
            path.clone()
        } else {
            format!("{path}?{query}")
        };
        let length = decoded.len().to_string();
        let mode = match case {
            "signed" => "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            "signed-trailer" => "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
            _ => UNSIGNED_PAYLOAD_TRAILER,
        };
        let mut extra = vec![
            ("content-encoding", "aws-chunked"),
            ("x-amz-decoded-content-length", length.as_str()),
        ];
        if case != "signed" {
            extra.push(("x-amz-trailer", "x-amz-checksum-sha256"));
        }
        let headers = signer.sign_with_extra_headers("PUT", &path, &query, mode, &extra);
        let mut encoded = if case.starts_with("signed") {
            encode_signed_aws_chunked(&signer, &headers, decoded, case == "signed-trailer")
        } else {
            encode_unsigned_aws_chunked_with_sha256_trailer(decoded)
        };
        if !case.starts_with("signed") {
            encoded.truncate(encoded.len() - 2);
            if case == "trailer-size-limit" {
                let checksum_line_size = format!("x-amz-checksum-sha256:{}\r\n", sha256_base64(decoded)).len();
                encoded.extend_from_slice(format!("x-padding:{}\r\n", "v".repeat(16384 - checksum_line_size - 14)).as_bytes());
            } else {
                encoded.extend_from_slice("x-padding:v\r\n".repeat(99).as_bytes());
            }
            encoded.extend_from_slice(b"\r\n");
        }
        let mut request = local_http_client()
            .put(format!("{}{target}", env.url))
            .header("authorization", &headers.authorization)
            .header("x-amz-content-sha256", &headers.content_sha256)
            .header("x-amz-date", &headers.amz_date);
        for (name, value) in extra {
            request = request.header(name, value);
        }
        let response = request
            .body(encoded)
            .timeout(std::time::Duration::from_secs(20))
            .send()
            .await?;
        let status = response.status();
        let etag = response
            .headers()
            .get("etag")
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let body = response.text().await?;
        assert_eq!(status.as_u16(), 200, "{case}: {body}");
        if let Some(id) = upload_id {
            let part = aws_sdk_s3::types::CompletedPart::builder()
                .part_number(1)
                .e_tag(etag.ok_or("successful UploadPart omitted ETag")?)
                .build();
            client
                .complete_multipart_upload()
                .bucket(BUCKET)
                .key(&key)
                .upload_id(id)
                .multipart_upload(aws_sdk_s3::types::CompletedMultipartUpload::builder().parts(part).build())
                .send()
                .await?;
        }
        let object = client.get_object().bucket(BUCKET).key(&key).send().await?;
        assert_eq!(object.body.collect().await?.into_bytes().as_ref(), decoded, "{case}");
    }
    Ok(())
}

/// Positive control: a correctly hand-signed request must succeed. Without
/// this, every negative assertion below could pass for the wrong reason (a
/// broken signer that never produces a valid signature).
#[tokio::test]
async fn valid_header_sigv4_request_succeeds() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let key = "valid-control.txt";
    let expected = b"valid-sigv4-control-body";
    env.create_s3_client()
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(ByteStream::from_static(expected))
        .send()
        .await?;

    let path = format!("/{BUCKET}/{key}");
    let signer = SigV4::new(&env);
    let headers = signer.sign("GET", &path, "", UNSIGNED_PAYLOAD);
    let resp = send_signed(&env, reqwest::Method::GET, &path, &headers, None).await?;

    assert_eq!(resp.status().as_u16(), 200, "correctly signed GET should succeed");
    let bytes = resp.bytes().await?;
    assert_eq!(bytes.as_ref(), expected, "GET body must match stored object");

    let no_proxy_http = aws_smithy_http_client::Builder::new().build_with_connector_fn(|settings, components| {
        let mut builder =
            aws_smithy_http_client::Connector::builder().proxy_config(aws_smithy_http_client::proxy::ProxyConfig::disabled());
        builder.set_connector_settings(settings.cloned());
        builder.set_sleep_impl(components.and_then(|runtime| runtime.sleep_impl()));
        builder.build_http()
    });
    let vector_client = aws_sdk_s3vectors::Client::from_conf(
        aws_sdk_s3vectors::Config::builder()
            .behavior_version(aws_sdk_s3vectors::config::BehaviorVersion::latest())
            .region(aws_sdk_s3vectors::config::Region::new(REGION))
            .endpoint_url(&env.url)
            .credentials_provider(aws_sdk_s3vectors::config::Credentials::new(
                &env.access_key,
                &env.secret_key,
                None,
                None,
                "live-e2e-active-vector",
            ))
            .http_client(no_proxy_http)
            .retry_config(aws_smithy_types::retry::RetryConfig::disabled())
            .build(),
    );
    let vec_bucket = "live-e2e-vector-bucket";
    let initial_vec_list = vector_client.list_vector_buckets().prefix(vec_bucket).send().await?;
    assert!(
        initial_vec_list.vector_buckets().is_empty(),
        "fresh live server must have no {vec_bucket} Vector bucket"
    );
    let created_vec = vector_client
        .create_vector_bucket()
        .vector_bucket_name(vec_bucket)
        .send()
        .await?;
    let expected_arn = format!("arn:aws:s3vectors:{REGION}::bucket/{vec_bucket}");
    assert_eq!(created_vec.vector_bucket_arn(), Some(expected_arn.as_str()));

    let listed_vec = vector_client.list_vector_buckets().prefix(vec_bucket).send().await?;
    assert_eq!(listed_vec.vector_buckets().len(), 1);
    assert_eq!(listed_vec.vector_buckets()[0].vector_bucket_name(), vec_bucket);

    let s3_buckets = env.create_s3_client().list_buckets().send().await?;
    assert!(s3_buckets.buckets().iter().any(|b| b.name() == Some(BUCKET)));
    assert!(
        !s3_buckets.buckets().iter().any(|b| b.name() == Some(vec_bucket)),
        "Vector buckets must stay isolated from ordinary S3 ListBuckets"
    );

    vector_client
        .delete_vector_bucket()
        .vector_bucket_name(vec_bucket)
        .send()
        .await?;
    let after_delete_vec = vector_client.list_vector_buckets().prefix(vec_bucket).send().await?;
    assert!(after_delete_vec.vector_buckets().is_empty());

    let post_vector_resp = send_signed(&env, reqwest::Method::GET, &path, &headers, None).await?;
    assert_eq!(
        post_vector_resp.status().as_u16(),
        200,
        "ordinary S3 GET must remain healthy alongside active Vector calls"
    );
    assert_eq!(post_vector_resp.bytes().await?.as_ref(), expected);

    info!("valid header SigV4 control passed");
    Ok(())
}

/// A client that percent-encodes a semicolon in the key signs the encoded
/// canonical URI. Veeam block-set keys such as `[0;499999]` depend on the
/// server verifying the URI it received rather than a rewritten spelling.
#[tokio::test]
async fn header_sigv4_verifies_the_percent_encoded_semicolon_key() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let key = "semicolon;key.txt";
    let expected = b"semicolon-key-body";
    env.create_s3_client()
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(ByteStream::from_static(expected))
        .send()
        .await?;

    let signer = SigV4::new(&env);
    let encoded = format!("/{BUCKET}/semicolon%3Bkey.txt");
    let encoded_headers = signer.sign("GET", &encoded, "", UNSIGNED_PAYLOAD);
    let response = send_signed(&env, reqwest::Method::GET, &encoded, &encoded_headers, None).await?;
    assert_eq!(
        response.status().as_u16(),
        200,
        "a signature over the percent-encoded canonical URI must verify"
    );
    assert_eq!(response.bytes().await?.as_ref(), expected);

    // Signing the literal `;` while the wire URI carries `%3B` is a mismatch.
    let literal = format!("/{BUCKET}/semicolon;key.txt");
    let literal_headers = signer.sign("GET", &literal, "", UNSIGNED_PAYLOAD);
    let mismatch = send_signed(&env, reqwest::Method::GET, &encoded, &literal_headers, None).await?;
    assert_eq!(
        mismatch.status().as_u16(),
        403,
        "a signature over the literal semicolon must not verify the encoded URI"
    );
    assert_error_code(&mismatch.text().await?, "SignatureDoesNotMatch");
    Ok(())
}

/// A request whose query string is present but empty (`?`) canonicalizes to
/// the empty query. The signer and verifier must agree without panicking on an
/// empty query map.
#[tokio::test]
async fn header_sigv4_accepts_an_empty_canonical_query() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let signer = SigV4::new(&env);
    let canonical_uri = format!("/{BUCKET}");
    let headers = signer.sign("GET", &canonical_uri, "", UNSIGNED_PAYLOAD);

    let empty_query = format!("/{BUCKET}?");
    let response = send_signed(&env, reqwest::Method::GET, &empty_query, &headers, None).await?;
    assert_eq!(
        response.status().as_u16(),
        200,
        "an empty query with an empty canonical query must verify"
    );

    // A signature over the empty query must not verify a non-empty one.
    let with_query = format!("/{BUCKET}?max-keys=1");
    let mismatch = send_signed(&env, reqwest::Method::GET, &with_query, &headers, None).await?;
    assert_eq!(
        mismatch.status().as_u16(),
        403,
        "an empty canonical query must not verify a non-empty query"
    );
    assert_error_code(&mismatch.text().await?, "SignatureDoesNotMatch");

    // Positive control for the same request with the query signed.
    let signed_query = signer.sign("GET", &canonical_uri, "max-keys=1", UNSIGNED_PAYLOAD);
    let accepted = send_signed(&env, reqwest::Method::GET, &with_query, &signed_query, None).await?;
    assert_eq!(accepted.status().as_u16(), 200, "a signed non-empty query must verify");
    Ok(())
}

const XM99_SOURCE_BUCKET: &str = "xm99-private-source";
const XM99_SOURCE_BODY: &[u8] = b"private source object";
const XM99_TARGET_BODY: &[u8] = b"original target object";

/// Seed a private source object and upload the target with a plain
/// header-signed PutObject, returning the target path and the copy source.
async fn xm99_seed_target(
    env: &RustFSTestEnvironment,
    signer: &SigV4,
) -> Result<(String, String), Box<dyn std::error::Error + Send + Sync>> {
    env.create_test_bucket(XM99_SOURCE_BUCKET).await?;
    env.create_s3_client()
        .put_object()
        .bucket(XM99_SOURCE_BUCKET)
        .key("secret")
        .body(ByteStream::from_static(XM99_SOURCE_BODY))
        .send()
        .await?;

    let path = format!("/{BUCKET}/xm99-target");
    let signed = signer.sign("PUT", &path, "", UNSIGNED_PAYLOAD);
    let resp = send_signed(env, reqwest::Method::PUT, &path, &signed, Some(XM99_TARGET_BODY.to_vec())).await?;
    assert_eq!(resp.status().as_u16(), 200, "plain header-signed upload must succeed");
    Ok((path, format!("/{XM99_SOURCE_BUCKET}/secret")))
}

async fn xm99_target_body(env: &RustFSTestEnvironment) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
    let object = env
        .create_s3_client()
        .get_object()
        .bucket(BUCKET)
        .key("xm99-target")
        .send()
        .await?;
    Ok(object.body.collect().await?.into_bytes().to_vec())
}

/// GHSA-xm99-m3gq-83g8: replaying a header-signed PutObject with an unsigned
/// `x-amz-copy-source` must not become a CopyObject that reads another bucket
/// with the signer's permissions, and swapping the algorithm token must not
/// route the request around the check.
#[tokio::test]
async fn ghsa_xm99_header_sigv4_rejects_unsigned_copy_source() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;
    let signer = SigV4::new(&env);
    let (path, copy_source) = xm99_seed_target(&env, &signer).await?;

    // The PutObject signature covers host, payload hash and date only.
    let signed = signer.sign("PUT", &path, "", UNSIGNED_PAYLOAD);
    let variants = [
        (
            signed.authorization.clone(),
            "There were headers present in the request which were not signed",
        ),
        (
            signed.authorization.replacen(SIGN_V4_ALGORITHM, "OTHER", 1),
            "Unsupported SigV4 authorization algorithm",
        ),
    ];
    for (authorization, message) in variants {
        let resp = local_http_client()
            .put(format!("{}{path}", env.url))
            .header("authorization", &authorization)
            .header("x-amz-date", &signed.amz_date)
            .header("x-amz-content-sha256", &signed.content_sha256)
            .header("x-amz-copy-source", &copy_source)
            .send()
            .await?;
        let status = resp.status().as_u16();
        let body = resp.text().await?;
        assert_eq!(status, 403, "unsigned x-amz-copy-source must be denied, got body:\n{body}");
        assert_error_code(&body, "AccessDenied");
        assert!(body.contains(message), "expected {message:?} in response body, got:\n{body}");
    }

    assert_eq!(
        xm99_target_body(&env).await?,
        XM99_TARGET_BODY,
        "a rejected copy must leave the destination object unchanged"
    );
    Ok(())
}

/// Positive control for GHSA-xm99-m3gq-83g8: the same CopyObject succeeds when
/// the credential holder signs `x-amz-copy-source`.
#[tokio::test]
async fn ghsa_xm99_header_sigv4_accepts_signed_copy_source() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;
    let signer = SigV4::new(&env);
    let (path, copy_source) = xm99_seed_target(&env, &signer).await?;

    let signed = signer.sign_with_extra_headers("PUT", &path, "", UNSIGNED_PAYLOAD, &[("x-amz-copy-source", &copy_source)]);
    let resp = local_http_client()
        .put(format!("{}{path}", env.url))
        .header("authorization", &signed.authorization)
        .header("x-amz-date", &signed.amz_date)
        .header("x-amz-content-sha256", &signed.content_sha256)
        .header("x-amz-copy-source", &copy_source)
        .send()
        .await?;
    let status = resp.status().as_u16();
    let body = resp.text().await?;
    assert_eq!(status, 200, "signed copy must succeed, got body:\n{body}");
    assert!(body.contains("CopyObjectResult"), "expected CopyObjectResult, got:\n{body}");
    assert_eq!(xm99_target_body(&env).await?, XM99_SOURCE_BODY, "signed copy must replace the target");
    Ok(())
}

/// (a) Tampering the `Signature=` component must be rejected with
/// SignatureDoesNotMatch / 403.
#[tokio::test]
async fn tampered_signature_returns_signature_does_not_match() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let path = format!("/{BUCKET}/any-key.txt");
    let signer = SigV4::new(&env);
    let mut headers = signer.sign("GET", &path, "", UNSIGNED_PAYLOAD);

    // Flip bytes inside the Signature= hex without changing its length/shape.
    let marker = "Signature=";
    let idx = headers
        .authorization
        .find(marker)
        .expect("authorization must carry Signature=")
        + marker.len();
    let (head, sig) = headers.authorization.split_at(idx);
    let tampered: String = sig
        .chars()
        .map(|c| match c {
            '0' => 'f',
            'a' => '0',
            other => other,
        })
        .collect();
    assert_ne!(sig, tampered, "tamper must actually change the signature hex");
    headers.authorization = format!("{head}{tampered}");

    let resp = send_signed(&env, reqwest::Method::GET, &path, &headers, None).await?;
    let status = resp.status();
    let body = resp.text().await?;
    assert_eq!(status.as_u16(), 403, "tampered signature must be 403, body:\n{body}");
    assert_error_code(&body, "SignatureDoesNotMatch");
    Ok(())
}

/// `STREAMING-UNSIGNED-PAYLOAD-TRAILER` disables per-chunk signatures, not the
/// seed/header SigV4 signature. A forged request must be rejected before the
/// Snowball handler can publish any archive member.
#[tokio::test]
async fn snowball_streaming_unsigned_trailer_rejects_forged_signature() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let archive_key = "forged-streaming-snowball.tar";
    let member_key = "must-not-be-published.txt";
    let archive = build_single_member_archive(member_key, b"forged request payload").await?;
    let decoded_content_length = archive.len().to_string();
    let encoded_body = encode_unsigned_aws_chunked_with_sha256_trailer(&archive);
    let path = format!("/{BUCKET}/{archive_key}");

    let mut signer = SigV4::new(&env);
    signer.secret_key = "wrong-secret-for-forged-streaming-request".to_string();
    let extra_signed_headers = [
        ("content-encoding", "aws-chunked"),
        ("x-amz-decoded-content-length", decoded_content_length.as_str()),
        ("x-amz-meta-snowball-auto-extract", "true"),
        ("x-amz-trailer", "x-amz-checksum-sha256"),
    ];
    let headers = signer.sign_with_extra_headers("PUT", &path, "", UNSIGNED_PAYLOAD_TRAILER, &extra_signed_headers);

    let response = local_http_client()
        .put(format!("{}{}", env.url, path))
        .header("authorization", &headers.authorization)
        .header("content-encoding", "aws-chunked")
        .header("x-amz-content-sha256", &headers.content_sha256)
        .header("x-amz-date", &headers.amz_date)
        .header("x-amz-decoded-content-length", &decoded_content_length)
        .header("x-amz-meta-snowball-auto-extract", "true")
        .header("x-amz-trailer", "x-amz-checksum-sha256")
        .body(encoded_body)
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    assert_eq!(status.as_u16(), 403, "forged streaming signature must be 403, body:\n{body}");
    assert_error_code(&body, "SignatureDoesNotMatch");

    let absent = env
        .create_s3_client()
        .get_object()
        .bucket(BUCKET)
        .key(member_key)
        .send()
        .await
        .expect_err("a forged streaming request must not publish a Snowball member");
    assert_eq!(absent.raw_response().map(|response| response.status().as_u16()), Some(404));
    assert_eq!(absent.as_service_error().and_then(ProvideErrorMetadata::code), Some("NoSuchKey"));

    env.stop_server();
    Ok(())
}

/// Snowball must consume the complete aws-chunked body before reading the
/// trailing checksum exported by s3s into the PutObject response.
#[tokio::test]
async fn snowball_streaming_unsigned_trailer_returns_sha256_checksum() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let archive_key = "valid-streaming-snowball.tar";
    let member_key = "streaming-checksum-member.txt";
    let member_body = b"valid streaming Snowball payload";
    let archive = build_single_member_archive(member_key, member_body).await?;
    let expected_checksum = sha256_base64(&archive);
    let decoded_content_length = archive.len().to_string();
    let encoded_body = encode_unsigned_aws_chunked_with_sha256_trailer(&archive);
    let path = format!("/{BUCKET}/{archive_key}");

    let signer = SigV4::new(&env);
    let extra_signed_headers = [
        ("content-encoding", "aws-chunked"),
        ("x-amz-decoded-content-length", decoded_content_length.as_str()),
        ("x-amz-meta-snowball-auto-extract", "true"),
        ("x-amz-sdk-checksum-algorithm", "SHA256"),
        ("x-amz-trailer", "x-amz-checksum-sha256"),
    ];
    let headers = signer.sign_with_extra_headers("PUT", &path, "", UNSIGNED_PAYLOAD_TRAILER, &extra_signed_headers);

    let response = local_http_client()
        .put(format!("{}{}", env.url, path))
        .header("authorization", &headers.authorization)
        .header("content-encoding", "aws-chunked")
        .header("x-amz-content-sha256", &headers.content_sha256)
        .header("x-amz-date", &headers.amz_date)
        .header("x-amz-decoded-content-length", &decoded_content_length)
        .header("x-amz-meta-snowball-auto-extract", "true")
        .header("x-amz-sdk-checksum-algorithm", "SHA256")
        .header("x-amz-trailer", "x-amz-checksum-sha256")
        .body(encoded_body)
        .send()
        .await?;
    let status = response.status();
    let response_checksum = response
        .headers()
        .get("x-amz-checksum-sha256")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let response_body = response.text().await?;
    assert_eq!(status.as_u16(), 200, "valid streaming Snowball PUT failed, body:\n{response_body}");
    assert_eq!(response_checksum.as_deref(), Some(expected_checksum.as_str()));

    let member = env
        .create_s3_client()
        .get_object()
        .bucket(BUCKET)
        .key(member_key)
        .send()
        .await?;
    let stored = member.body.collect().await?.into_bytes();
    assert_eq!(stored.as_ref(), member_body);

    env.stop_server();
    Ok(())
}

/// (b) A valid AccessKeyId paired with the wrong secret key must be rejected
/// with SignatureDoesNotMatch / 403.
#[tokio::test]
async fn wrong_secret_key_returns_signature_does_not_match() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let path = format!("/{BUCKET}/any-key.txt");
    let mut signer = SigV4::new(&env);
    // Correct, existing access key; wrong (but validly-shaped) secret.
    signer.secret_key = "totally-wrong-secret-key".to_string();
    let headers = signer.sign("GET", &path, "", UNSIGNED_PAYLOAD);

    let resp = send_signed(&env, reqwest::Method::GET, &path, &headers, None).await?;
    let status = resp.status();
    let body = resp.text().await?;
    assert_eq!(status.as_u16(), 403, "wrong secret must be 403, body:\n{body}");
    assert_error_code(&body, "SignatureDoesNotMatch");
    Ok(())
}

/// (c) A correctly signed request whose actual body differs from the signed
/// `x-amz-content-sha256` must NOT be accepted (must not return 200). The
/// signature itself is valid (it covers the *declared* hash), so the server is
/// forced to detect the payload/hash mismatch while streaming the body.
#[tokio::test]
async fn tampered_payload_is_rejected() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    use md5::{Digest, Md5};

    let signer = SigV4::new(&env);
    let client = env.create_s3_client();
    // Empty, small-eager, zero-copy, and streaming PUTs must share the error contract.
    for size in [0, 24, 2 * 1024 * 1024, 17 * 1024 * 1024] {
        let actual_body = vec![b'a'; size];
        let wrong_hash = sha256_hex(b"a different payload");
        let content_md5 = base64_simd::STANDARD.encode_to_string(Md5::digest(&actual_body));
        for with_md5 in [false, true] {
            let key = format!("tampered-payload-{size}-{with_md5}.txt");
            let path = format!("/{BUCKET}/{key}");
            let extra = if with_md5 {
                vec![("content-md5", content_md5.as_str())]
            } else {
                vec![]
            };
            let headers = signer.sign_with_extra_headers("PUT", &path, "", &wrong_hash, &extra);
            let mut request = local_http_client()
                .put(format!("{}{}", env.url, path))
                .header("x-amz-date", &headers.amz_date)
                .header("x-amz-content-sha256", &headers.content_sha256)
                .header("authorization", &headers.authorization);
            for (name, value) in extra {
                request = request.header(name, value);
            }
            let response = request.body(actual_body.clone()).send().await?;
            let status = response.status();
            let body = response.text().await?;
            assert_eq!(status, reqwest::StatusCode::BAD_REQUEST, "payload mismatch: {body}");
            assert_error_code(&body, "XAmzContentSHA256Mismatch");
            assert!(
                body.replace("&apos;", "'")
                    .contains("<Message>The provided 'x-amz-content-sha256' header does not match what was computed.</Message>"),
                "wrong message: {body}"
            );

            let absent = client
                .get_object()
                .bucket(BUCKET)
                .key(&key)
                .send()
                .await
                .expect_err("a tampered payload must not publish an object");
            assert_eq!(absent.raw_response().map(|response| response.status().as_u16()), Some(404));
            assert_eq!(absent.as_service_error().and_then(ProvideErrorMetadata::code), Some("NoSuchKey"));
        }
    }
    Ok(())
}

/// A signed UploadPart body must pass the same payload-hash gate as PutObject.
/// Rejection must happen before the part is published into the multipart upload.
#[tokio::test]
async fn tampered_upload_part_payload_is_rejected() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let key = "tampered-upload-part.bin";
    let client = env.create_s3_client();
    let upload = client.create_multipart_upload().bucket(BUCKET).key(key).send().await?;
    let upload_id = upload.upload_id().ok_or("create multipart upload omitted upload_id")?;

    let path = format!("/{BUCKET}/{key}");
    let canonical_query = format!("partNumber=1&uploadId={}", urlencoding::encode(upload_id));
    let request_target = format!("{path}?{canonical_query}");
    let claimed_body = b"the-part-i-claim-to-send";
    let actual_body = b"the-part-i-really-send!!";
    assert_eq!(claimed_body.len(), actual_body.len(), "keep content-length stable for the mismatch");

    let signer = SigV4::new(&env);
    let headers = signer.sign("PUT", &path, &canonical_query, &sha256_hex(claimed_body));
    let resp = send_signed(&env, reqwest::Method::PUT, &request_target, &headers, Some(actual_body.to_vec())).await?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    assert_eq!(
        status,
        reqwest::StatusCode::BAD_REQUEST,
        "multipart payload mismatch must be rejected as XAmzContentSHA256Mismatch, body:\n{body}"
    );
    assert_error_code(&body, "XAmzContentSHA256Mismatch");

    let parts = client
        .list_parts()
        .bucket(BUCKET)
        .key(key)
        .upload_id(upload_id)
        .send()
        .await?;
    assert!(parts.parts().is_empty(), "a tampered UploadPart must not publish a part");

    client
        .abort_multipart_upload()
        .bucket(BUCKET)
        .key(key)
        .upload_id(upload_id)
        .send()
        .await?;
    Ok(())
}

/// s3s v0.16 validates the aws-chunked decoded length while RustFS consumes the
/// body stream. Mismatches are client body errors and must not leak as 500s.
#[tokio::test]
async fn aws_chunked_decoded_length_mismatch_returns_incomplete_body() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    for (key, declared_len) in [
        ("decoded-length-overrun.bin", 3_usize),
        ("decoded-length-shortfall.bin", 9_usize),
    ] {
        let decoded = b"decoded";
        assert_ne!(declared_len, decoded.len(), "test case must exercise a mismatch");
        let encoded_body = encode_unsigned_aws_chunked_with_sha256_trailer(decoded);
        let decoded_content_length = declared_len.to_string();
        let path = format!("/{BUCKET}/{key}");
        let signer = SigV4::new(&env);
        let extra_signed_headers = [
            ("content-encoding", "aws-chunked"),
            ("x-amz-decoded-content-length", decoded_content_length.as_str()),
            ("x-amz-trailer", "x-amz-checksum-sha256"),
        ];
        let headers = signer.sign_with_extra_headers("PUT", &path, "", UNSIGNED_PAYLOAD_TRAILER, &extra_signed_headers);

        let response = local_http_client()
            .put(format!("{}{}", env.url, path))
            .header("authorization", &headers.authorization)
            .header("content-encoding", "aws-chunked")
            .header("x-amz-content-sha256", &headers.content_sha256)
            .header("x-amz-date", &headers.amz_date)
            .header("x-amz-decoded-content-length", &decoded_content_length)
            .header("x-amz-trailer", "x-amz-checksum-sha256")
            .body(encoded_body)
            .timeout(std::time::Duration::from_secs(10))
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        assert_eq!(
            status,
            reqwest::StatusCode::BAD_REQUEST,
            "decoded length mismatch must be a client error, body:\n{body}"
        );
        assert_error_code(&body, "IncompleteBody");

        let absent = env
            .create_s3_client()
            .get_object()
            .bucket(BUCKET)
            .key(key)
            .send()
            .await
            .expect_err("decoded length mismatch must not publish an object");
        assert_eq!(absent.raw_response().map(|response| response.status().as_u16()), Some(404));
        assert_eq!(absent.as_service_error().and_then(ProvideErrorMetadata::code), Some("NoSuchKey"));
    }

    env.stop_server();
    Ok(())
}

/// (e) A request whose `x-amz-date` is skewed beyond the server's tolerance
/// (s3s default 900s / 15 min) must be rejected with RequestTimeTooSkewed /
/// 403. The signature is otherwise valid: the credential-scope date and
/// x-amz-date both derive from the same skewed timestamp, so skew — not a
/// signature mismatch — is the failure.
#[tokio::test]
async fn skewed_date_returns_request_time_too_skewed() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let path = format!("/{BUCKET}/any-key.txt");
    let mut signer = SigV4::new(&env);
    signer.time = OffsetDateTime::now_utc() - Duration::minutes(20); // > 15 min window
    let headers = signer.sign("GET", &path, "", UNSIGNED_PAYLOAD);

    let resp = send_signed(&env, reqwest::Method::GET, &path, &headers, None).await?;
    let status = resp.status();
    let body = resp.text().await?;
    assert_eq!(status.as_u16(), 403, "skewed date must be 403, body:\n{body}");
    assert_error_code(&body, "RequestTimeTooSkewed");
    Ok(())
}

/// (d) Malformed (but PRESENT, not missing) Authorization headers must produce
/// clean 4xx errors — never a 5xx and never a panic/hang. Each variant is a
/// structurally invalid SigV4 header that must be rejected before any
/// credential/service handling.
#[tokio::test]
async fn malformed_authorization_header_returns_clean_4xx() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    setup(&mut env).await?;

    let path = format!("/{BUCKET}/any-key.txt");
    let variants = [
        // Algorithm token only, nothing else.
        "AWS4-HMAC-SHA256",
        // Well-formed algorithm but unparseable remainder.
        "AWS4-HMAC-SHA256 total-garbage-not-sigv4",
        // Missing the Signature= component entirely.
        "AWS4-HMAC-SHA256 Credential=rustfsadmin/20240101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date",
        // Credential scope is not the required access/date/region/service/aws4_request shape.
        "AWS4-HMAC-SHA256 Credential=not-a-valid-scope, SignedHeaders=host, Signature=deadbeef",
        // Empty value.
        "AWS4-HMAC-SHA256 ",
    ];

    for variant in variants {
        let resp = send_raw_authorization(&env, reqwest::Method::GET, &path, variant).await?;
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        assert!(
            status.is_client_error(),
            "malformed Authorization {variant:?} must yield a 4xx (got {status}); body:\n{body}"
        );
        assert!(
            !status.is_server_error(),
            "malformed Authorization {variant:?} must never yield a 5xx (got {status})"
        );
        info!(%status, variant, "malformed Authorization rejected with clean 4xx");
    }
    Ok(())
}
