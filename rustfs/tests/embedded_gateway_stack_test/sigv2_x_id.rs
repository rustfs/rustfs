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

//! GHSA-47wx-45hh-m53c regression tests: SigV2 requests must reject `x-id`
//! operation overrides while preserving SigV2 URLs without `x-id` and SigV4
//! presigned/header-signed `x-id` requests.

use super::{GATEWAY, create_bucket_in_the_store, s3_client, with_stack};
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use http::header::{CONTENT_LENGTH, DATE, HOST};
use http::{HeaderMap, Method, StatusCode};
use rustfs::embedded::RustFSServer;
use sha2::{Digest, Sha256};
use std::time::Duration;
use time::{OffsetDateTime, macros::format_description};

const BUCKET: &str = "ghsa-47wx-uploads";

fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .build()
        .expect("build local HTTP test client")
}

fn http_gmt_now() -> String {
    OffsetDateTime::now_utc()
        .format(format_description!(
            "[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT"
        ))
        .expect("format HTTP GMT date")
}

fn presign_sigv2_url(endpoint: &str, method: Method, path_and_query: &str, access_key: &str, secret_key: &str) -> String {
    let uri: http::Uri = format!("{endpoint}{path_and_query}").parse().expect("valid SigV2 URI");
    let host = uri.authority().expect("URI authority").as_str().to_owned();
    let req = http::Request::builder()
        .method(method)
        .uri(&uri)
        .header(HOST, host)
        .body(())
        .expect("build SigV2 presign template");
    let signed = rustfs_signer::try_pre_sign_v2(req, access_key, secret_key, 3600, false).expect("presign SigV2 URL");
    let raw_uri = signed.uri().to_string();
    let (prefix, signature) = raw_uri.rsplit_once("&Signature=").expect("SigV2 Signature parameter");
    let encoded_sig = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("Signature", signature)
        .finish();
    format!("{prefix}&{encoded_sig}")
}

fn sign_sigv2_headers(
    endpoint: &str,
    method: Method,
    path_and_query: &str,
    body_len: usize,
    access_key: &str,
    secret_key: &str,
) -> HeaderMap {
    let uri: http::Uri = format!("{endpoint}{path_and_query}").parse().expect("valid SigV2 URI");
    let host = uri.authority().expect("URI authority").as_str().to_owned();
    let req = http::Request::builder()
        .method(method)
        .uri(&uri)
        .header(HOST, host)
        .header(DATE, http_gmt_now())
        .header(CONTENT_LENGTH, body_len.to_string())
        .body(())
        .expect("build SigV2 header-signed request");
    rustfs_signer::try_sign_v2(req, body_len as i64, access_key, secret_key, false)
        .expect("sign SigV2 request")
        .into_parts()
        .0
        .headers
}

fn presign_sigv4_url(endpoint: &str, method: Method, path_and_query: &str, access_key: &str, secret_key: &str) -> String {
    let uri: http::Uri = format!("{endpoint}{path_and_query}")
        .parse()
        .expect("valid SigV4 presign URI");
    let host = uri.authority().expect("URI authority").as_str().to_owned();
    let req = http::Request::builder()
        .method(method)
        .uri(&uri)
        .header(HOST, host)
        .body(())
        .expect("build SigV4 presign template");
    rustfs_signer::try_pre_sign_v4(req, access_key, secret_key, "", "us-east-1", 600, OffsetDateTime::now_utc())
        .expect("presign SigV4 URL")
        .uri()
        .to_string()
}

fn sign_sigv4_headers(
    endpoint: &str,
    method: Method,
    path_and_query: &str,
    body: &[u8],
    access_key: &str,
    secret_key: &str,
) -> (String, HeaderMap) {
    let url = format!("{endpoint}{path_and_query}");
    let uri: http::Uri = url.parse().expect("valid SigV4 URI");
    let host = uri.authority().expect("URI authority").as_str().to_owned();
    let payload_sha256 = hex_simd::encode_to_string(Sha256::digest(body), hex_simd::AsciiCase::Lower);
    let req = http::Request::builder()
        .method(method)
        .uri(&uri)
        .header(HOST, host)
        .header(CONTENT_LENGTH, body.len().to_string())
        .header("x-amz-content-sha256", payload_sha256)
        .body(())
        .expect("build SigV4 header-signed request");
    let headers = rustfs_signer::try_sign_v4(req, body.len() as i64, access_key, secret_key, "", "us-east-1")
        .expect("sign SigV4 request")
        .into_parts()
        .0
        .headers;
    (url, headers)
}

async fn assert_access_denied(resp: reqwest::Response, context: &str) {
    let status = resp.status();
    let body = resp.text().await.expect("read refusal body");
    assert_eq!(status, StatusCode::FORBIDDEN, "{context}: expected 403, got {status}: {body}");
    assert!(
        body.contains("<Code>AccessDenied</Code>"),
        "{context}: expected AccessDenied XML code, got: {body}"
    );
}

#[test]
fn ghsa_47wx_sigv2_presigned_and_header_requests_reject_x_id_operation_override() {
    with_stack(GATEWAY, |server: RustFSServer| async move {
        create_bucket_in_the_store(BUCKET).await;
        let endpoint = server.endpoint();
        let access_key = server.access_key();
        let secret_key = server.secret_key();
        let sdk = s3_client(&endpoint, access_key, secret_key);
        let http = http_client();

        // 1. Verify SigV2 presigned URLs WITHOUT `x-id` work across PutObject, GetObject,
        //    UploadPart, ListParts, and AbortMultipartUpload.
        let direct_put = presign_sigv2_url(&endpoint, Method::PUT, &format!("/{BUCKET}/direct.txt"), access_key, secret_key);
        let direct_get = presign_sigv2_url(&endpoint, Method::GET, &format!("/{BUCKET}/direct.txt"), access_key, secret_key);

        let put_resp = http
            .put(&direct_put)
            .body("direct-sigv2\n")
            .send()
            .await
            .expect("SigV2 PutObject");
        assert_eq!(put_resp.status(), StatusCode::OK);

        let get_resp = http.get(&direct_get).send().await.expect("SigV2 GetObject");
        assert_eq!(get_resp.status(), StatusCode::OK);
        assert_eq!(get_resp.text().await.expect("read SigV2 GetObject"), "direct-sigv2\n");

        let abort_target = sdk
            .create_multipart_upload()
            .bucket(BUCKET)
            .key("abort-check.txt")
            .send()
            .await
            .expect("create upload for SigV2 AbortMultipartUpload");
        let abort_only_id = abort_target.upload_id().expect("upload id");
        let abort_only_url = presign_sigv2_url(
            &endpoint,
            Method::DELETE,
            &format!("/{BUCKET}/abort-check.txt?uploadId={abort_only_id}"),
            access_key,
            secret_key,
        );
        let abort_only_resp = http
            .delete(&abort_only_url)
            .send()
            .await
            .expect("SigV2 AbortMultipartUpload without x-id");
        assert_eq!(abort_only_resp.status(), StatusCode::NO_CONTENT);

        // Start the advisory PoC multipart upload on `report.txt`, sign UploadPart, ListParts,
        // and AbortMultipartUpload with SigV2, use UploadPart + ListParts, then complete it.
        let upload = sdk
            .create_multipart_upload()
            .bucket(BUCKET)
            .key("report.txt")
            .send()
            .await
            .expect("create PoC multipart upload");
        let upload_id = upload.upload_id().expect("PoC upload id");

        let part_url = presign_sigv2_url(
            &endpoint,
            Method::PUT,
            &format!("/{BUCKET}/report.txt?partNumber=1&uploadId={upload_id}"),
            access_key,
            secret_key,
        );
        let list_url = presign_sigv2_url(
            &endpoint,
            Method::GET,
            &format!("/{BUCKET}/report.txt?uploadId={upload_id}"),
            access_key,
            secret_key,
        );
        let abort_url = presign_sigv2_url(
            &endpoint,
            Method::DELETE,
            &format!("/{BUCKET}/report.txt?uploadId={upload_id}"),
            access_key,
            secret_key,
        );

        let upload_part_resp = http
            .put(&part_url)
            .body("original\n")
            .send()
            .await
            .expect("SigV2 UploadPart without x-id");
        assert_eq!(upload_part_resp.status(), StatusCode::OK);
        let part_etag = upload_part_resp
            .headers()
            .get(http::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .expect("UploadPart ETag")
            .to_owned();

        let list_parts_resp = http.get(&list_url).send().await.expect("SigV2 ListParts without x-id");
        assert_eq!(list_parts_resp.status(), StatusCode::OK);
        let list_xml = list_parts_resp.text().await.expect("read ListParts XML");
        assert!(list_xml.contains("<PartNumber>1</PartNumber>"), "{list_xml}");

        sdk.complete_multipart_upload()
            .bucket(BUCKET)
            .key("report.txt")
            .upload_id(upload_id)
            .multipart_upload(
                CompletedMultipartUpload::builder()
                    .parts(CompletedPart::builder().part_number(1).e_tag(part_etag).build())
                    .build(),
            )
            .send()
            .await
            .expect("complete PoC multipart upload");

        // Unmodified URLs now target a completed upload and must return 404 NoSuchUpload.
        assert_eq!(
            http.get(&list_url).send().await.expect("completed ListParts").status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            http.put(&part_url)
                .body("changed\n")
                .send()
                .await
                .expect("completed UploadPart")
                .status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            http.delete(&abort_url).send().await.expect("completed Abort").status(),
            StatusCode::NOT_FOUND
        );

        // 2. GHSA-47wx-45hh-m53c PoC & Red-Team bypasses on SigV2 presigned URLs:
        //    appending `x-id` (including percent-encoded values) must return 403 AccessDenied
        //    and leave `report.txt` intact.
        assert_access_denied(
            http.get(format!("{list_url}&x-id=GetObject"))
                .send()
                .await
                .expect("ListParts -> GetObject"),
            "SigV2 presigned ListParts + x-id=GetObject",
        )
        .await;
        assert_access_denied(
            http.get(format!("{list_url}&x-id=%47etObject"))
                .send()
                .await
                .expect("ListParts -> %47etObject"),
            "SigV2 presigned ListParts + percent-encoded x-id=%47etObject",
        )
        .await;
        assert_access_denied(
            http.put(format!("{part_url}&x-id=PutObject"))
                .body("changed\n")
                .send()
                .await
                .expect("UploadPart -> PutObject"),
            "SigV2 presigned UploadPart + x-id=PutObject",
        )
        .await;
        assert_access_denied(
            http.delete(format!("{abort_url}&x-id=DeleteObject"))
                .send()
                .await
                .expect("AbortMultipartUpload -> DeleteObject"),
            "SigV2 presigned AbortMultipartUpload + x-id=DeleteObject",
        )
        .await;
        assert_access_denied(
            http.get(format!("{direct_get}&x-id=GetObject"))
                .send()
                .await
                .expect("SigV2 GetObject + x-id=GetObject"),
            "SigV2 presigned GetObject + x-id=GetObject",
        )
        .await;
        assert_access_denied(
            http.put(format!("{direct_put}&x-id=PutObject"))
                .body("changed\n")
                .send()
                .await
                .expect("SigV2 PutObject + x-id=PutObject"),
            "SigV2 presigned PutObject + x-id=PutObject",
        )
        .await;

        // Percent-encoded parameter names (`%78-id`, `x-%69d`) are also rejected on the wire
        // (400 InvalidArgument at WireRequest::accept, and 403 AccessDenied at admission).
        for encoded_suffix in ["&%78-id=GetObject", "&x-%69d=GetObject"] {
            let resp = http
                .get(format!("{list_url}{encoded_suffix}"))
                .send()
                .await
                .expect("percent-encoded x-id key");
            assert!(
                matches!(resp.status(), StatusCode::BAD_REQUEST | StatusCode::FORBIDDEN),
                "percent-encoded key {encoded_suffix} must be refused, got {}",
                resp.status()
            );
        }

        // 3. Captured SigV2 header-signed requests replayed with `&x-id=...` must also be
        //    refused with 403 AccessDenied.
        let list_hdrs = sign_sigv2_headers(
            &endpoint,
            Method::GET,
            &format!("/{BUCKET}/report.txt?uploadId={upload_id}"),
            0,
            access_key,
            secret_key,
        );
        assert_access_denied(
            http.get(format!("{endpoint}/{BUCKET}/report.txt?uploadId={upload_id}&x-id=GetObject"))
                .headers(list_hdrs)
                .send()
                .await
                .expect("SigV2 header ListParts + x-id=GetObject"),
            "SigV2 header-signed ListParts + x-id=GetObject",
        )
        .await;

        let overwrite_body = "header-overwrite\n";
        let part_hdrs = sign_sigv2_headers(
            &endpoint,
            Method::PUT,
            &format!("/{BUCKET}/report.txt?partNumber=1&uploadId={upload_id}"),
            overwrite_body.len(),
            access_key,
            secret_key,
        );
        assert_access_denied(
            http.put(format!("{endpoint}/{BUCKET}/report.txt?partNumber=1&uploadId={upload_id}&x-id=PutObject"))
                .headers(part_hdrs)
                .body(overwrite_body)
                .send()
                .await
                .expect("SigV2 header UploadPart + x-id=PutObject"),
            "SigV2 header-signed UploadPart + x-id=PutObject",
        )
        .await;

        let abort_hdrs = sign_sigv2_headers(
            &endpoint,
            Method::DELETE,
            &format!("/{BUCKET}/report.txt?uploadId={upload_id}"),
            0,
            access_key,
            secret_key,
        );
        assert_access_denied(
            http.delete(format!("{endpoint}/{BUCKET}/report.txt?uploadId={upload_id}&x-id=DeleteObject"))
                .headers(abort_hdrs)
                .send()
                .await
                .expect("SigV2 header AbortMultipartUpload + x-id=DeleteObject"),
            "SigV2 header-signed AbortMultipartUpload + x-id=DeleteObject",
        )
        .await;

        // Confirm `report.txt` survived every read/overwrite/delete bypass attempt intact.
        let intact = sdk
            .get_object()
            .bucket(BUCKET)
            .key("report.txt")
            .send()
            .await
            .expect("report.txt must still exist")
            .body
            .collect()
            .await
            .expect("collect report.txt")
            .into_bytes();
        assert_eq!(intact.as_ref(), b"original\n");

        server.shutdown().await;
    });
}

#[test]
fn ghsa_47wx_sigv4_presigned_and_header_x_id_operations_still_succeed() {
    with_stack(GATEWAY, |server: RustFSServer| async move {
        create_bucket_in_the_store(BUCKET).await;
        let endpoint = server.endpoint();
        let access_key = server.access_key();
        let secret_key = server.secret_key();
        let sdk = s3_client(&endpoint, access_key, secret_key);
        let http = http_client();
        let presign_cfg = || PresigningConfig::expires_in(Duration::from_secs(600)).expect("valid presign window");

        // 1. SigV4 presigned URLs carrying signed `x-id` across PutObject, GetObject,
        //    UploadPart, ListParts, and AbortMultipartUpload must continue to work.
        let presigned_put = sdk
            .put_object()
            .bucket(BUCKET)
            .key("sigv4-presigned.txt")
            .presigned(presign_cfg())
            .await
            .expect("presign SigV4 PutObject");
        assert!(presigned_put.uri().contains("x-id=PutObject"), "{}", presigned_put.uri());
        let resp = http
            .put(presigned_put.uri())
            .body("sigv4-presigned-payload\n")
            .send()
            .await
            .expect("send SigV4 presigned PutObject");
        assert_eq!(resp.status(), StatusCode::OK);

        let presigned_get = sdk
            .get_object()
            .bucket(BUCKET)
            .key("sigv4-presigned.txt")
            .presigned(presign_cfg())
            .await
            .expect("presign SigV4 GetObject");
        assert!(presigned_get.uri().contains("x-id=GetObject"), "{}", presigned_get.uri());
        let resp = http
            .get(presigned_get.uri())
            .send()
            .await
            .expect("send SigV4 presigned GetObject");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await.expect("read SigV4 GetObject"), "sigv4-presigned-payload\n");

        let mpu = sdk
            .create_multipart_upload()
            .bucket(BUCKET)
            .key("sigv4-mpu.txt")
            .send()
            .await
            .expect("create SigV4 multipart upload");
        let upload_id = mpu.upload_id().expect("SigV4 upload id");

        let presigned_part = sdk
            .upload_part()
            .bucket(BUCKET)
            .key("sigv4-mpu.txt")
            .upload_id(upload_id)
            .part_number(1)
            .presigned(presign_cfg())
            .await
            .expect("presign SigV4 UploadPart");
        assert!(presigned_part.uri().contains("x-id=UploadPart"), "{}", presigned_part.uri());
        let resp = http
            .put(presigned_part.uri())
            .body("sigv4-part-1\n")
            .send()
            .await
            .expect("send SigV4 presigned UploadPart");
        assert_eq!(resp.status(), StatusCode::OK);

        let presigned_list_url = presign_sigv4_url(
            &endpoint,
            Method::GET,
            &format!("/{BUCKET}/sigv4-mpu.txt?uploadId={upload_id}&x-id=ListParts"),
            access_key,
            secret_key,
        );
        assert!(presigned_list_url.contains("x-id=ListParts"), "{presigned_list_url}");
        let resp = http
            .get(&presigned_list_url)
            .send()
            .await
            .expect("send SigV4 presigned ListParts");
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            resp.text()
                .await
                .expect("ListParts XML")
                .contains("<PartNumber>1</PartNumber>")
        );

        // Mutating signed `x-id=ListParts` to `x-id=GetObject` on SigV4 breaks the signature.
        let tampered_sigv4 = presigned_list_url.replace("x-id=ListParts", "x-id=GetObject");
        let tampered_resp = http.get(tampered_sigv4).send().await.expect("tampered SigV4 x-id");
        assert_eq!(tampered_resp.status(), StatusCode::FORBIDDEN);
        assert!(
            tampered_resp
                .text()
                .await
                .expect("tampered SigV4 body")
                .contains("<Code>SignatureDoesNotMatch</Code>")
        );

        let presigned_abort_url = presign_sigv4_url(
            &endpoint,
            Method::DELETE,
            &format!("/{BUCKET}/sigv4-mpu.txt?uploadId={upload_id}&x-id=AbortMultipartUpload"),
            access_key,
            secret_key,
        );
        assert!(presigned_abort_url.contains("x-id=AbortMultipartUpload"), "{presigned_abort_url}");
        let resp = http
            .delete(&presigned_abort_url)
            .send()
            .await
            .expect("send SigV4 presigned AbortMultipartUpload");
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);

        // 2. SigV4 header-signed requests with explicit signed `x-id` query parameters across
        //    PutObject, GetObject, UploadPart, ListParts, and AbortMultipartUpload must also work.
        let hdr_body = b"sigv4-header-x-id\n";
        let (put_url, put_hdrs) = sign_sigv4_headers(
            &endpoint,
            Method::PUT,
            &format!("/{BUCKET}/sigv4-header.txt?x-id=PutObject"),
            hdr_body,
            access_key,
            secret_key,
        );
        let resp = http
            .put(put_url)
            .headers(put_hdrs)
            .body(hdr_body.as_slice())
            .send()
            .await
            .expect("SigV4 header PutObject with x-id");
        assert_eq!(resp.status(), StatusCode::OK);

        let (get_url, get_hdrs) = sign_sigv4_headers(
            &endpoint,
            Method::GET,
            &format!("/{BUCKET}/sigv4-header.txt?x-id=GetObject"),
            b"",
            access_key,
            secret_key,
        );
        let resp = http
            .get(get_url)
            .headers(get_hdrs)
            .send()
            .await
            .expect("SigV4 header GetObject with x-id");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.bytes().await.expect("read SigV4 header GetObject").as_ref(), hdr_body.as_slice());

        let hdr_mpu = sdk
            .create_multipart_upload()
            .bucket(BUCKET)
            .key("sigv4-header-mpu.txt")
            .send()
            .await
            .expect("create SigV4 header multipart upload");
        let hdr_upload_id = hdr_mpu.upload_id().expect("SigV4 header upload id");

        let part_bytes = b"sigv4-header-part\n";
        let (part_url, part_hdrs) = sign_sigv4_headers(
            &endpoint,
            Method::PUT,
            &format!("/{BUCKET}/sigv4-header-mpu.txt?partNumber=1&uploadId={hdr_upload_id}&x-id=UploadPart"),
            part_bytes,
            access_key,
            secret_key,
        );
        let resp = http
            .put(part_url)
            .headers(part_hdrs)
            .body(part_bytes.as_slice())
            .send()
            .await
            .expect("SigV4 header UploadPart with x-id");
        assert_eq!(resp.status(), StatusCode::OK);

        let (list_url, list_hdrs) = sign_sigv4_headers(
            &endpoint,
            Method::GET,
            &format!("/{BUCKET}/sigv4-header-mpu.txt?uploadId={hdr_upload_id}&x-id=ListParts"),
            b"",
            access_key,
            secret_key,
        );
        let resp = http
            .get(list_url)
            .headers(list_hdrs)
            .send()
            .await
            .expect("SigV4 header ListParts with x-id");
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            resp.text()
                .await
                .expect("SigV4 header ListParts XML")
                .contains("<PartNumber>1</PartNumber>")
        );

        let (abort_url, abort_hdrs) = sign_sigv4_headers(
            &endpoint,
            Method::DELETE,
            &format!("/{BUCKET}/sigv4-header-mpu.txt?uploadId={hdr_upload_id}&x-id=AbortMultipartUpload"),
            b"",
            access_key,
            secret_key,
        );
        let resp = http
            .delete(abort_url)
            .headers(abort_hdrs)
            .send()
            .await
            .expect("SigV4 header AbortMultipartUpload with x-id");
        assert_eq!(resp.status(), StatusCode::NO_CONTENT);

        // SDK header-signed PutObject check as well.
        sdk.put_object()
            .bucket(BUCKET)
            .key("sdk-check.txt")
            .body(ByteStream::from_static(b"ok"))
            .send()
            .await
            .expect("AWS SDK PutObject");

        server.shutdown().await;
    });
}
