// Copyright 2026 RustFS Team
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

//! End-to-end verification of AWS S3 Express One Zone (Directory Buckets) & S3 Control APIs
//! covering E2E-01 through E2E-11 against a real spawned RustFS server.

use crate::common::{RustFSTestEnvironment, admin_ok, init_logging};
use hmac::{Hmac, KeyInit, Mac};
use http::{HeaderMap, HeaderName, HeaderValue, Method};
use reqwest::Client;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use time::OffsetDateTime;

type HmacSha256 = Hmac<Sha256>;

const REGION: &str = "us-east-1";
const AZ_ID: &str = "use1-az1";
const ACCOUNT_ID: &str = "123456789012";

fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC key");
    mac.update(msg);
    let bytes = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    out
}

fn hex_lower(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn sha256_hex(data: &[u8]) -> String {
    hex_lower(&Sha256::digest(data))
}

fn xml_extract(xml: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = xml.find(&open)? + open.len();
    let end = xml[start..].find(&close)? + start;
    Some(xml[start..end].to_owned())
}

struct ExpressHttpClient {
    base_url: String,
    access_key: String,
    secret_key: String,
    http: Client,
}

struct ExpressResponse {
    status: u16,
    headers: HeaderMap,
    body: Vec<u8>,
}

impl ExpressResponse {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }

    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

impl ExpressHttpClient {
    fn new(env: &RustFSTestEnvironment) -> Self {
        Self {
            base_url: env.url.trim_end_matches('/').to_owned(),
            access_key: env.access_key.clone(),
            secret_key: env.secret_key.clone(),
            http: Client::builder().no_proxy().build().expect("reqwest client"),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn signed_request(
        &self,
        method: Method,
        host: &str,
        path: &str,
        query_pairs: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        body: &[u8],
        service: &str,
        access_key: &str,
        secret_key: &str,
        s3_session_token: Option<&str>,
    ) -> ExpressResponse {
        let now = OffsetDateTime::now_utc();
        let amz_date = format!(
            "{:04}{:02}{:02}T{:02}{:02}{:02}Z",
            now.year(),
            now.month() as u8,
            now.day(),
            now.hour(),
            now.minute(),
            now.second()
        );
        let date_stamp = &amz_date[..8];
        let payload_hash = sha256_hex(body);

        let mut hdrs: BTreeMap<String, String> = BTreeMap::new();
        hdrs.insert("host".to_owned(), host.to_owned());
        hdrs.insert("x-amz-date".to_owned(), amz_date.clone());
        hdrs.insert("x-amz-content-sha256".to_owned(), payload_hash.clone());
        if let Some(tok) = s3_session_token {
            hdrs.insert("x-amz-s3session-token".to_owned(), tok.to_owned());
        }
        for (k, v) in extra_headers {
            hdrs.insert(k.to_ascii_lowercase(), (*v).to_owned());
        }

        let mut sorted_q: Vec<(String, String)> = query_pairs
            .iter()
            .map(|(k, v)| (urlencoding::encode(k).into_owned(), urlencoding::encode(v).into_owned()))
            .collect();
        sorted_q.sort();
        let canonical_query = sorted_q.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");

        let mut canonical_headers = String::new();
        let mut signed_keys = Vec::with_capacity(hdrs.len());
        for (k, v) in &hdrs {
            canonical_headers.push_str(k);
            canonical_headers.push(':');
            canonical_headers.push_str(v.trim());
            canonical_headers.push('\n');
            signed_keys.push(k.as_str());
        }
        let signed_headers = signed_keys.join(";");
        let canonical_req = format!(
            "{}\n{}\n{}\n{}\n{}\n{}",
            method.as_str(),
            path,
            canonical_query,
            canonical_headers,
            signed_headers,
            payload_hash
        );
        let scope = format!("{date_stamp}/{REGION}/{service}/aws4_request");
        let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}", sha256_hex(canonical_req.as_bytes()));

        let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date_stamp.as_bytes());
        let k_region = hmac_sha256(&k_date, REGION.as_bytes());
        let k_service = hmac_sha256(&k_region, service.as_bytes());
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

        let auth =
            format!("AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}");

        let url = if canonical_query.is_empty() {
            format!("{}{}", self.base_url, path)
        } else {
            format!("{}{}?{}", self.base_url, path, canonical_query)
        };

        let mut req_headers = HeaderMap::new();
        for (k, v) in &hdrs {
            req_headers.insert(
                HeaderName::from_bytes(k.as_bytes()).expect("header name"),
                HeaderValue::from_str(v).expect("header value"),
            );
        }
        req_headers.insert(http::header::AUTHORIZATION, HeaderValue::from_str(&auth).expect("auth header"));

        let resp = self
            .http
            .request(method, url)
            .headers(req_headers)
            .body(body.to_vec())
            .send()
            .await
            .expect("HTTP request to RustFS");
        let status = resp.status().as_u16();
        let resp_headers = resp.headers().clone();
        let resp_body = resp.bytes().await.expect("response body").to_vec();
        ExpressResponse {
            status,
            headers: resp_headers,
            body: resp_body,
        }
    }
}

#[tokio::test]
async fn test_s3_express_full_lifecycle_e2e() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();

    let mut env = RustFSTestEnvironment::new().await?;
    let master_key = base64_simd::STANDARD.encode_to_string(rand::random::<[u8; 32]>());
    let settings = [
        ("RUSTFS_ZONE_ID", AZ_ID),
        ("RUSTFS_ACCOUNT_ID", ACCOUNT_ID),
        ("RUSTFS_SSE_S3_MASTER_KEY", master_key.as_str()),
    ];
    env.start_rustfs_server_with_env(vec![], &settings).await?;

    let client = ExpressHttpClient::new(&env);
    let regional_host = format!("s3express-control.{REGION}.amazonaws.com");
    let dir_bucket = format!("e2e-express--{AZ_ID}--x-s3");
    let zonal_host = format!("{dir_bucket}.s3express-{AZ_ID}.{REGION}.amazonaws.com");

    // ------------------------------------------------------------------
    // E2E-01: CreateBucket (Directory), ListDirectoryBuckets, HeadBucket, ListBuckets isolation
    // ------------------------------------------------------------------
    create_directory(&client, &regional_host, &dir_bucket).await;

    let list_dir = client
        .signed_request(
            Method::GET,
            &regional_host,
            "/",
            &[],
            &[],
            b"",
            "s3express",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(list_dir.status, 200, "ListDirectoryBuckets failed: {}", list_dir.text());
    assert!(
        list_dir.text().contains(&dir_bucket),
        "directory bucket missing from ListDirectoryBuckets"
    );

    let head = client
        .signed_request(
            Method::HEAD,
            &zonal_host,
            "/",
            &[],
            &[],
            b"",
            "s3express",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(head.status, 200, "HeadBucket failed");
    assert_eq!(head.header("x-amz-bucket-location-type"), Some("AvailabilityZone"));
    assert_eq!(head.header("x-amz-bucket-location-name"), Some(AZ_ID));
    assert_eq!(head.header("x-amz-bucket-region"), Some(REGION));

    // Verify general ListBuckets does NOT leak directory buckets
    let s3_client = env.create_s3_client();
    let gen_list = s3_client.list_buckets().send().await?;
    assert!(
        !gen_list.buckets().iter().any(|b| b.name() == Some(dir_bucket.as_str())),
        "ListBuckets must not return S3 Express directory buckets"
    );

    // ------------------------------------------------------------------
    // E2E-02: CreateSession (ReadWrite + ReadOnly) & Session Mode Isolation
    // ------------------------------------------------------------------
    let rw_resp = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/",
            &[("session", "")],
            &[("x-amz-create-session-mode", "ReadWrite")],
            b"",
            "s3express",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(rw_resp.status, 200, "CreateSession ReadWrite failed: {}", rw_resp.text());
    let rw_xml = rw_resp.text();
    let rw_ak = xml_extract(&rw_xml, "AccessKeyId").expect("AccessKeyId");
    let rw_sk = xml_extract(&rw_xml, "SecretAccessKey").expect("SecretAccessKey");
    let rw_tok = xml_extract(&rw_xml, "SessionToken").expect("SessionToken");

    let ro_resp = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/",
            &[("session", "")],
            &[("x-amz-create-session-mode", "ReadOnly")],
            b"",
            "s3express",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(ro_resp.status, 200, "CreateSession ReadOnly failed: {}", ro_resp.text());
    let ro_xml = ro_resp.text();
    let ro_ak = xml_extract(&ro_xml, "AccessKeyId").expect("RO AccessKeyId");
    let ro_sk = xml_extract(&ro_xml, "SecretAccessKey").expect("RO SecretAccessKey");
    let ro_tok = xml_extract(&ro_xml, "SessionToken").expect("RO SessionToken");

    // ReadOnly session MUST be denied on PutObject
    let ro_put = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/ro-denied.txt",
            &[],
            &[],
            b"nope",
            "s3express",
            &ro_ak,
            &ro_sk,
            Some(&ro_tok),
        )
        .await;
    assert_eq!(ro_put.status, 403, "ReadOnly PutObject must be 403: {}", ro_put.text());

    // Zonal session token MUST be refused on regional control-plane ops and CreateSession
    let sess_list_dir = client
        .signed_request(
            Method::GET,
            &regional_host,
            "/",
            &[],
            &[],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert!(
        sess_list_dir.status == 400 || sess_list_dir.status == 403,
        "Zonal session on ListDirectoryBuckets must be rejected: {} {}",
        sess_list_dir.status,
        sess_list_dir.text()
    );
    let sess_recreate = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/",
            &[("session", "")],
            &[],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert!(
        sess_recreate.status == 400 || sess_recreate.status == 403,
        "Zonal session on CreateSession must be rejected: {} {}",
        sess_recreate.status,
        sess_recreate.text()
    );

    // New general-purpose CreateBucket with reserved Express suffix MUST be rejected (400 InvalidBucketName)
    let gp_reserved = client
        .signed_request(
            Method::PUT,
            "127.0.0.1",
            &format!("/bad-gp--{AZ_ID}--x-s3"),
            &[],
            &[],
            b"",
            "s3",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(
        gp_reserved.status,
        400,
        "New GP bucket with reserved --x-s3 suffix must fail 400: {}",
        gp_reserved.text()
    );
    assert!(gp_reserved.text().contains("InvalidBucketName"));

    // ------------------------------------------------------------------
    // E2E-06: PutObject Append (WriteOffsetBytes) + Cross-Segment Range GET + InvalidWriteOffset
    // ------------------------------------------------------------------
    let p0 = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/dir/append.bin",
            &[],
            &[("x-amz-write-offset-bytes", "0")],
            b"hello-",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(p0.status, 200, "Append create failed: {}", p0.text());
    assert_eq!(p0.header("x-amz-object-size"), Some("6"));

    let p1 = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/dir/append.bin",
            &[],
            &[("x-amz-write-offset-bytes", "6")],
            b"express!",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(p1.status, 200, "Append segment 1 failed: {}", p1.text());
    assert_eq!(p1.header("x-amz-object-size"), Some("14"));

    // Wrong write offset -> 400 InvalidWriteOffset
    let bad_off = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/dir/append.bin",
            &[],
            &[("x-amz-write-offset-bytes", "99")],
            b"bad",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(bad_off.status, 400, "Wrong write offset must fail 400: {}", bad_off.text());
    assert!(bad_off.text().contains("InvalidWriteOffset"));

    // ReadOnly session CAN read the appended object and cross-segment Range
    let get_full = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/dir/append.bin",
            &[],
            &[],
            b"",
            "s3express",
            &ro_ak,
            &ro_sk,
            Some(&ro_tok),
        )
        .await;
    assert_eq!(get_full.status, 200);
    assert_eq!(get_full.body, b"hello-express!");

    let get_range = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/dir/append.bin",
            &[],
            &[("range", "bytes=3-9")],
            b"",
            "s3express",
            &ro_ak,
            &ro_sk,
            Some(&ro_tok),
        )
        .await;
    assert_eq!(get_range.status, 206);
    assert_eq!(get_range.body, b"lo-expr");

    // ------------------------------------------------------------------
    // E2E-07: Atomic RenameObject + ClientToken Idempotency
    // ------------------------------------------------------------------
    let ren1 = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/dir/renamed.bin",
            &[("renameObject", "")],
            &[
                ("x-amz-rename-source", "dir/append.bin"),
                ("x-amz-client-token", "e2e-tok-001"),
            ],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(ren1.status, 200, "RenameObject failed: {}", ren1.text());

    // Idempotent replay with same token & params -> 200
    let ren_replay = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/dir/renamed.bin",
            &[("renameObject", "")],
            &[
                ("x-amz-rename-source", "dir/append.bin"),
                ("x-amz-client-token", "e2e-tok-001"),
            ],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(ren_replay.status, 200, "RenameObject replay failed: {}", ren_replay.text());

    // Parameter mismatch with reused token -> 400 IdempotentParameterMismatch
    let ren_mismatch = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/dir/other.bin",
            &[("renameObject", "")],
            &[
                ("x-amz-rename-source", "dir/append.bin"),
                ("x-amz-client-token", "e2e-tok-001"),
            ],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(ren_mismatch.status, 400);
    assert!(ren_mismatch.text().contains("IdempotentParameterMismatch"));

    // ------------------------------------------------------------------
    // E2E-03: S3 Control Access Points + Scope + Tags + RenameObject via AP blocked
    // ------------------------------------------------------------------
    let ap_name = format!("e2eap--{AZ_ID}--xa-s3");
    let ap_xml = format!(
        r#"<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/">
            <Bucket>{dir_bucket}</Bucket>
            <Scope><Permissions><Permission>GetObject</Permission><Permission>PutObject</Permission></Permissions><Prefixes><Prefix>scoped/</Prefix></Prefixes></Scope>
        </CreateAccessPointRequest>"#
    );
    let ap_create = client
        .signed_request(
            Method::PUT,
            &regional_host,
            &format!("/v20180820/accesspoint/{ap_name}"),
            &[],
            &[("x-amz-account-id", ACCOUNT_ID), ("content-type", "application/xml")],
            ap_xml.as_bytes(),
            "s3control",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(ap_create.status, 200, "CreateAccessPoint failed: {}", ap_create.text());

    let ap_host = format!("{ap_name}.s3express-{AZ_ID}.{REGION}.amazonaws.com");
    let ap_sess_resp = client
        .signed_request(
            Method::GET,
            &ap_host,
            "/",
            &[("session", "")],
            &[("x-amz-create-session-mode", "ReadWrite")],
            b"",
            "s3express",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(ap_sess_resp.status, 200, "AP CreateSession failed: {}", ap_sess_resp.text());
    let ap_sess_xml = ap_sess_resp.text();
    let ap_ak = xml_extract(&ap_sess_xml, "AccessKeyId").expect("AP AK");
    let ap_sk = xml_extract(&ap_sess_xml, "SecretAccessKey").expect("AP SK");
    let ap_tok = xml_extract(&ap_sess_xml, "SessionToken").expect("AP Token");

    // In-scope PUT succeeds, out-of-scope PUT denied, RenameObject via AP -> 501 NotImplemented
    let in_scope = client
        .signed_request(
            Method::PUT,
            &ap_host,
            "/scoped/ok.txt",
            &[],
            &[],
            b"scoped-data",
            "s3express",
            &ap_ak,
            &ap_sk,
            Some(&ap_tok),
        )
        .await;
    assert_eq!(in_scope.status, 200, "In-scope AP PutObject failed: {}", in_scope.text());

    let out_scope = client
        .signed_request(
            Method::PUT,
            &ap_host,
            "/outside/nope.txt",
            &[],
            &[],
            b"denied",
            "s3express",
            &ap_ak,
            &ap_sk,
            Some(&ap_tok),
        )
        .await;
    assert_eq!(out_scope.status, 403, "Out-of-scope AP PutObject must be 403: {}", out_scope.text());

    let ap_rename = client
        .signed_request(
            Method::PUT,
            &ap_host,
            "/scoped/moved.txt",
            &[("renameObject", "")],
            &[("x-amz-rename-source", "scoped/ok.txt")],
            b"",
            "s3express",
            &ap_ak,
            &ap_sk,
            Some(&ap_tok),
        )
        .await;
    assert_eq!(ap_rename.status, 501, "RenameObject via AP must be 501: {}", ap_rename.text());

    // AP-scoped session token MUST NOT replay against the direct directory bucket host (AAD binding)
    let ap_replay = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/scoped/ok.txt",
            &[],
            &[],
            b"",
            "s3express",
            &ap_ak,
            &ap_sk,
            Some(&ap_tok),
        )
        .await;
    assert!(
        ap_replay.status == 400 || ap_replay.status == 403,
        "AP session token replayed against direct bucket must be rejected: {} {}",
        ap_replay.status,
        ap_replay.text()
    );

    // ------------------------------------------------------------------
    // E2E-06b: Large (>64 KiB) Non-Inline Append + Cross-Segment Range + ListObjectsV2 max-keys=0
    // ------------------------------------------------------------------
    let chunk_a = vec![b'A'; 96 * 1024];
    let chunk_b = vec![b'B'; 96 * 1024];
    let lg0 = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/large/stream.bin",
            &[],
            &[("x-amz-write-offset-bytes", "0"), ("x-amz-checksum-algorithm", "CRC32C")],
            &chunk_a,
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(lg0.status, 200, "Large append seg0 failed: {}", lg0.text());
    let lg1 = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/large/stream.bin",
            &[],
            &[
                ("x-amz-write-offset-bytes", &(96 * 1024).to_string()),
                ("x-amz-checksum-algorithm", "CRC32C"),
            ],
            &chunk_b,
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(lg1.status, 200, "Large append seg1 failed: {}", lg1.text());
    assert_eq!(lg1.header("x-amz-object-size"), Some("196608"));

    let lg_range = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/large/stream.bin",
            &[],
            &[("range", "bytes=98300-98307")],
            b"",
            "s3express",
            &ro_ak,
            &ro_sk,
            Some(&ro_tok),
        )
        .await;
    assert_eq!(lg_range.status, 206);
    assert_eq!(lg_range.body, b"AAAABBBB");

    // ListObjectsV2 max-keys=0 must return IsTruncated=false and zero Contents
    let list_zero = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/",
            &[("list-type", "2"), ("max-keys", "0")],
            &[],
            b"",
            "s3express",
            &ro_ak,
            &ro_sk,
            Some(&ro_tok),
        )
        .await;
    assert_eq!(list_zero.status, 200, "ListObjectsV2 max-keys=0 failed: {}", list_zero.text());
    assert!(list_zero.text().contains("<IsTruncated>false</IsTruncated>"));
    assert!(!list_zero.text().contains("<Contents>"));

    // ------------------------------------------------------------------
    // E2E-09b: MPU 5 MiB non-final part enforcement (EntityTooSmall)
    // ------------------------------------------------------------------
    let mpu_init = client
        .signed_request(
            Method::POST,
            &zonal_host,
            "/mpu/small-check.bin",
            &[("uploads", "")],
            &[],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(mpu_init.status, 200, "CreateMultipartUpload failed: {}", mpu_init.text());
    let mpu_id = xml_extract(&mpu_init.text(), "UploadId").expect("UploadId");
    let up1 = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/mpu/small-check.bin",
            &[("partNumber", "1"), ("uploadId", &mpu_id)],
            &[],
            &vec![b'x'; 1024],
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(up1.status, 200);
    let etag1 = up1.header("etag").expect("part1 etag").to_owned();
    let up2 = client
        .signed_request(
            Method::PUT,
            &zonal_host,
            "/mpu/small-check.bin",
            &[("partNumber", "2"), ("uploadId", &mpu_id)],
            &[],
            &vec![b'y'; 1024],
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(up2.status, 200);
    let etag2 = up2.header("etag").expect("part2 etag").to_owned();
    let comp_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag1}</ETag></Part><Part><PartNumber>2</PartNumber><ETag>{etag2}</ETag></Part></CompleteMultipartUpload>"
    );
    let comp_small = client
        .signed_request(
            Method::POST,
            &zonal_host,
            "/mpu/small-check.bin",
            &[("uploadId", &mpu_id)],
            &[("content-type", "application/xml")],
            comp_xml.as_bytes(),
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(
        comp_small.status,
        400,
        "Non-final MPU part < 5 MiB must fail 400 EntityTooSmall: {}",
        comp_small.text()
    );
    assert!(comp_small.text().contains("EntityTooSmall"));
    let abort_mpu = client
        .signed_request(
            Method::DELETE,
            &zonal_host,
            "/mpu/small-check.bin",
            &[("uploadId", &mpu_id)],
            &[],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(abort_mpu.status, 204);

    // ------------------------------------------------------------------
    // E2E-11: Server Restart Durability (directory bucket + >64 KiB non-inline object + AP survive restart)
    // ------------------------------------------------------------------
    env.restart_server_preserving_data(vec![], &settings).await?;
    let post_sess = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/",
            &[("session", "")],
            &[("x-amz-create-session-mode", "ReadWrite")],
            b"",
            "s3express",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(post_sess.status, 200, "Post-restart CreateSession failed: {}", post_sess.text());
    let post_xml = post_sess.text();
    let rw_ak = xml_extract(&post_xml, "AccessKeyId").expect("Post-restart AK");
    let rw_sk = xml_extract(&post_xml, "SecretAccessKey").expect("Post-restart SK");
    let rw_tok = xml_extract(&post_xml, "SessionToken").expect("Post-restart Token");
    let post_get = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/large/stream.bin",
            &[],
            &[],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(post_get.status, 200, "Post-restart GetObject failed: {}", post_get.text());
    assert_eq!(post_get.body.len(), 192 * 1024);
    assert_eq!(&post_get.body[..96 * 1024], chunk_a.as_slice());
    assert_eq!(&post_get.body[96 * 1024..], chunk_b.as_slice());

    // ------------------------------------------------------------------
    // E2E-10: Unsupported Operations Matrix (501 NotImplemented with zero side effects)
    // ------------------------------------------------------------------
    for subresource in ["versioning", "acl"] {
        // Both operations use the S3 signing service, even at the Express control endpoint.
        for (service, status, code) in [
            ("s3express", 400, "AuthorizationHeaderMalformed"),
            ("s3", 501, "NotImplemented"),
        ] {
            let response = client
                .signed_request(
                    Method::GET,
                    &regional_host,
                    &format!("/{dir_bucket}"),
                    &[(subresource, "")],
                    &[],
                    b"",
                    service,
                    &client.access_key,
                    &client.secret_key,
                    None,
                )
                .await;
            assert_eq!(response.status, status, "{subresource} signed with {service}: {}", response.text());
            assert_eq!(
                xml_extract(&response.text(), "Code").as_deref(),
                Some(code),
                "{subresource} signed with {service}"
            );
        }
    }

    // ------------------------------------------------------------------
    // E2E-08: Conditional DeleteObject (wrong size -> 412, right size -> 204) & Cleanup
    // ------------------------------------------------------------------
    let del_mismatch = client
        .signed_request(
            Method::DELETE,
            &zonal_host,
            "/dir/renamed.bin",
            &[],
            &[("x-amz-if-match-size", "999")],
            b"",
            "s3express",
            &rw_ak,
            &rw_sk,
            Some(&rw_tok),
        )
        .await;
    assert_eq!(del_mismatch.status, 412, "DeleteObject wrong size must be 412: {}", del_mismatch.text());

    for (key, sz) in [
        ("/dir/renamed.bin", "14"),
        ("/scoped/ok.txt", "11"),
        ("/large/stream.bin", "196608"),
    ] {
        let del_ok = client
            .signed_request(
                Method::DELETE,
                &zonal_host,
                key,
                &[],
                &[("x-amz-if-match-size", sz)],
                b"",
                "s3express",
                &rw_ak,
                &rw_sk,
                Some(&rw_tok),
            )
            .await;
        assert_eq!(del_ok.status, 204, "Conditional DeleteObject({key}) failed: {}", del_ok.text());
    }

    // Delete Access Point & Directory Bucket
    let del_ap = client
        .signed_request(
            Method::DELETE,
            &regional_host,
            &format!("/v20180820/accesspoint/{ap_name}"),
            &[],
            &[("x-amz-account-id", ACCOUNT_ID)],
            b"",
            "s3control",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(del_ap.status, 200, "DeleteAccessPoint failed: {}", del_ap.text());

    let del_bkt = client
        .signed_request(
            Method::DELETE,
            &regional_host,
            &format!("/{dir_bucket}"),
            &[],
            &[],
            b"",
            "s3express",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(del_bkt.status, 204, "DeleteBucket directory failed: {}", del_bkt.text());

    Ok(())
}

async fn create_directory(client: &ExpressHttpClient, regional_host: &str, dir_bucket: &str) -> String {
    let create_xml = format!(
        r#"<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
            <Location><Type>AvailabilityZone</Type><Name>{AZ_ID}</Name></Location>
            <Bucket><DataRedundancy>SingleAvailabilityZone</DataRedundancy><Type>Directory</Type></Bucket>
            <Tags><Tag><Key>env</Key><Value>e2e</Value></Tag></Tags>
        </CreateBucketConfiguration>"#
    );
    let r = client
        .signed_request(
            Method::PUT,
            regional_host,
            &format!("/{dir_bucket}"),
            &[],
            &[("content-type", "application/xml")],
            create_xml.as_bytes(),
            "s3express",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(r.status, 200, "CreateBucket directory failed: {}", r.text());
    let bucket_arn = r.header("x-amz-bucket-arn").expect("x-amz-bucket-arn header");
    assert!(bucket_arn.ends_with(&format!(":bucket/{dir_bucket}")), "unexpected ARN: {bucket_arn}");

    bucket_arn.to_owned()
}

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

impl ExpressHttpClient {
    async fn request(
        &self,
        host: &str,
        method: Method,
        path: &str,
        query: &[(&str, &str)],
        headers: &[(&str, &str)],
        body: &[u8],
    ) -> ExpressResponse {
        self.signed_request(
            method,
            host,
            path,
            query,
            headers,
            body,
            "s3express",
            &self.access_key,
            &self.secret_key,
            None,
        )
        .await
    }
}

fn segment_files(root: &str) -> std::io::Result<std::collections::BTreeSet<std::path::PathBuf>> {
    use std::io::ErrorKind;
    let mut paths = std::collections::BTreeSet::new();
    let mut stack = vec![std::path::Path::new(root).join(".rustfs.sys/__rustfs_dir_internal__")];
    while let Some(dir) = stack.pop() {
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == ErrorKind::NotFound => continue,
            Err(e) => return Err(e),
        };
        for entry in entries {
            let entry = entry?;
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => stack.push(entry.path()),
                Ok(kind) if kind.is_file() => {
                    paths.insert(entry.path());
                }
                Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
    }
    Ok(paths)
}

async fn verify_read_append_delete_and_gc(client: &ExpressHttpClient, host: &str, root: &str) -> TestResult {
    use tokio::time::{Duration, interval, timeout};
    let key = "/regression/checksum.bin";
    let initial = segment_files(root)?;
    let prefix = vec![b'x'; 96 * 1024];
    let put = client.request(host, Method::PUT, key, &[], &[], &prefix).await;
    assert_eq!(put.status, 200, "initial PUT: {}", put.text());
    let base = segment_files(root)?;
    assert!(base.difference(&initial).next().is_some(), "non-inline segment missing from storage");
    // Independent known CRC32 vectors for "123456789" and ("x" * 98304) + "123456789".
    let append = client
        .request(
            host,
            Method::PUT,
            key,
            &[],
            &[("x-amz-write-offset-bytes", "98304"), ("x-amz-checksum-crc32", "y/Q5Jg==")],
            b"123456789",
        )
        .await;
    assert_eq!(append.status, 200, "append: {}", append.text());
    assert_eq!(append.header("x-amz-checksum-crc32"), Some("ZLbz0w=="));
    let etag = append.header("etag").expect("append ETag");
    let full = client
        .request(
            host,
            Method::GET,
            key,
            &[("versionId", "null")],
            &[("x-amz-checksum-mode", "ENABLED")],
            b"",
        )
        .await;
    assert_eq!(full.status, 200, "GET versionId=null: {}", full.status);
    assert_eq!(full.header("x-amz-checksum-crc32"), Some("ZLbz0w=="));
    let head = client
        .request(host, Method::HEAD, key, &[], &[("x-amz-checksum-mode", "ENABLED")], b"")
        .await;
    assert_eq!(head.header("x-amz-checksum-crc32"), Some("ZLbz0w=="));
    assert_eq!(&full.body[..prefix.len()], prefix.as_slice());
    assert_eq!(&full.body[prefix.len()..], b"123456789");
    for method in [Method::GET, Method::HEAD] {
        let part = client
            .request(host, method.clone(), key, &[("partNumber", "2"), ("versionId", "null")], &[], b"")
            .await;
        assert_eq!(part.status, 206, "part GET/HEAD: {}", part.text());
        assert_eq!(part.header("content-length"), Some("9"));
        assert_eq!(part.header("x-amz-mp-parts-count"), Some("2"));
        if method == Method::GET {
            assert_eq!(part.body, b"123456789");
            assert_eq!(part.header("content-range"), Some("bytes 98304-98312/98313"));
        }
        let range = client
            .request(
                host,
                method.clone(),
                key,
                &[],
                &[
                    ("if-match", etag),
                    ("range", "bytes=98303-98305"),
                    ("x-amz-checksum-mode", "ENABLED"),
                ],
                b"",
            )
            .await;
        assert_eq!(range.status, 206, "conditional Range: {}", range.text());
        assert!(range.header("x-amz-checksum-crc32").is_none(), "full checksum is not a range checksum");
        assert_eq!(range.header("content-length"), Some("3"));
        if method == Method::GET {
            assert_eq!(range.body, b"x12");
        }
        let stale = client
            .request(host, method, key, &[], &[("if-match", "\"old\""), ("range", "bytes=0-1")], b"")
            .await;
        assert_eq!(stale.status, 412, "must reject stale conditional read");
    }
    let invalid = client.request(host, Method::GET, key, &[("partNumber", "3")], &[], b"").await;
    assert_eq!(invalid.status, 416, "missing part: {}", invalid.text());
    let batch = b"<Delete><Object><Key>regression/checksum.bin</Key></Object><Object><Key>   </Key></Object></Delete>";
    let checksum = base64_simd::STANDARD.encode_to_string(md5::Md5::digest(batch));
    let rejected = client
        .request(host, Method::POST, "/", &[("delete", "")], &[("content-md5", &checksum)], batch)
        .await;
    assert_eq!(rejected.status, 400, "whitespace key: {}", rejected.text());
    assert!(rejected.text().contains("MalformedXML"));
    let intact = client.request(host, Method::HEAD, key, &[], &[], b"").await;
    assert!(intact.header("x-amz-checksum-crc32").is_none(), "checksum mode was omitted");
    assert_eq!(intact.header("etag"), Some(etag), "batch validation must precede all deletes");

    let second = client.request(host, Method::PUT, key, &[], &[], &vec![b'y'; 96 * 1024]).await;
    assert_eq!(second.status, 200, "overwrite: {}", second.text());
    let overwritten = segment_files(root)?;
    let obsolete: Vec<_> = overwritten.difference(&initial).cloned().collect();
    assert!(overwritten.difference(&base).next().is_some(), "missing replacement segment");
    let deleted = client
        .request(host, Method::DELETE, key, &[("versionId", "null")], &[], b"")
        .await;
    assert_eq!(deleted.status, 204, "DELETE versionId=null: {}", deleted.text());
    let live = vec![b'z'; 96 * 1024];
    let recreated = client.request(host, Method::PUT, key, &[], &[], &live).await;
    assert_eq!(recreated.status, 200, "recreate: {}", recreated.text());
    timeout(Duration::from_secs(25), async {
        let mut ticks = interval(Duration::from_millis(500));
        while obsolete.iter().any(|file| file.exists()) {
            ticks.tick().await;
            // GC runs on each mutation. An idempotent DELETE avoids producing more segments.
            let pulse = client
                .request(host, Method::DELETE, "/regression/gc-pulse", &[], &[], b"")
                .await;
            assert_eq!(pulse.status, 204, "GC pulse: {}", pulse.text());
        }
    })
    .await
    .expect("old physical files must disappear after the GC grace period");
    let after = client.request(host, Method::GET, key, &[], &[], b"").await;
    assert_eq!(after.status, 200);
    assert!(after.body == live, "GC must preserve the recreated key's segments");
    assert_eq!(client.request(host, Method::DELETE, key, &[], &[], b"").await.status, 204);
    Ok(())
}

async fn verify_multipart_conditions(client: &ExpressHttpClient, host: &str) {
    let key = "/regression/mpu.bin";
    let mut uploads = Vec::new();
    for _ in 0..2 {
        let initiated = client
            .request(
                host,
                Method::POST,
                key,
                &[("uploads", "")],
                &[("x-amz-checksum-algorithm", "CRC32"), ("x-amz-checksum-type", "FULL_OBJECT")],
                b"",
            )
            .await;
        assert_eq!(initiated.status, 200, "MPU init: {}", initiated.text());
        uploads.push(xml_extract(&initiated.text(), "UploadId").expect("UploadId"));
    }
    for (limit, echo, count) in [("0", "0", 0), ("1001", "1000", 2), ("2147483647", "1000", 2)] {
        let query = [("uploads", ""), ("prefix", "regression/"), ("max-uploads", limit)];
        let page = client.request(host, Method::GET, "/", &query, &[], b"").await;
        assert_eq!(page.status, 200, "max-uploads={limit}: {}", page.text());
        let xml = page.text();
        assert_eq!(xml_extract(&xml, "MaxUploads").as_deref(), Some(echo));
        assert_eq!(xml_extract(&xml, "IsTruncated").as_deref(), Some("false"));
        assert_eq!(xml.matches("<UploadId>").count(), count);
        assert!(xml_extract(&xml, "NextKeyMarker").is_none());
        assert!(xml_extract(&xml, "NextUploadIdMarker").is_none());
    }
    for invalid in ["-1", "2147483648"] {
        let query = [("uploads", ""), ("max-uploads", invalid)];
        let refusal = client.request(host, Method::GET, "/", &query, &[], b"").await;
        assert_eq!(refusal.status, 400, "invalid max-uploads={invalid}: {}", refusal.text());
        assert_eq!(xml_extract(&refusal.text(), "Code").as_deref(), Some("InvalidArgument"));
    }
    let invalid_marker = [("uploads", ""), ("max-uploads", "0"), ("key-marker", "invalid-marker")];
    let refusal = client.request(host, Method::GET, "/", &invalid_marker, &[], b"").await;
    assert_eq!(refusal.status, 400, "zero page still validates the cursor: {}", refusal.text());
    let mut query = vec![("uploads", ""), ("prefix", "regression/"), ("max-uploads", "1")];
    let page1 = client.request(host, Method::GET, "/", &query, &[], b"").await;
    assert_eq!(page1.status, 200, "list uploads: {}", page1.text());
    let marker = xml_extract(&page1.text(), "NextKeyMarker").expect("truncated page must include a key marker");
    assert!(xml_extract(&page1.text(), "NextUploadIdMarker").is_none());
    query.push(("key-marker", &marker));
    let page2 = client.request(host, Method::GET, "/", &query, &[], b"").await;
    assert_eq!(page2.status, 200, "page 2: {}", page2.text());
    assert_eq!(xml_extract(&page2.text(), "IsTruncated").as_deref(), Some("false"));
    let mut listed = [
        xml_extract(&page1.text(), "UploadId").expect("first upload"),
        xml_extract(&page2.text(), "UploadId").expect("second upload"),
    ];
    listed.sort();
    uploads.sort();
    assert_eq!(&listed[..], uploads.as_slice());

    let upload = [("uploadId", uploads[0].as_str())];
    let stale = [("x-amz-if-match-initiated-time", "Thu, 01 Jan 1970 00:00:01 GMT")];
    let abort = client.request(host, Method::DELETE, key, &upload, &stale, b"").await;
    assert_eq!(abort.status, 412, "abort with wrong initiation time: {}", abort.text());
    assert_eq!(client.request(host, Method::GET, key, &upload, &[], b"").await.status, 200);
    assert_eq!(client.request(host, Method::DELETE, key, &upload, &[], b"").await.status, 204);
    assert_eq!(client.request(host, Method::DELETE, key, &upload, &stale, b"").await.status, 204);

    let conflict = client
        .request(
            host,
            Method::PUT,
            key,
            &[("uploadId", &uploads[1]), ("partNumber", "1")],
            &[("x-amz-checksum-crc32c", "4waSgw==")],
            b"123456789",
        )
        .await;
    assert_eq!(conflict.status, 400, "mismatched part algorithm: {}", conflict.text());
    assert!(conflict.text().contains("InvalidRequest"), "{}", conflict.text());

    let uploaded = client
        .request(
            host,
            Method::PUT,
            key,
            &[("uploadId", &uploads[1]), ("partNumber", "1")],
            &[("x-amz-checksum-crc32", "y/Q5Jg==")],
            b"123456789",
        )
        .await;
    assert_eq!(uploaded.status, 200, "upload part: {}", uploaded.text());
    let etag = uploaded.header("etag").expect("part ETag");
    let parts = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{etag}</ETag><ChecksumCRC32>y/Q5Jg==</ChecksumCRC32></Part></CompleteMultipartUpload>"
    );
    for (crc, status) in [("AAAAAA==", 400), ("y/Q5Jg==", 200)] {
        let complete = client
            .request(
                host,
                Method::POST,
                key,
                &[("uploadId", &uploads[1])],
                &[("x-amz-checksum-type", "FULL_OBJECT"), ("x-amz-checksum-crc32", crc)],
                parts.as_bytes(),
            )
            .await;
        assert_eq!(complete.status, status, "complete checksum: {}", complete.text());
        if status == 400 {
            assert!(complete.text().contains("BadDigest"), "{}", complete.text());
        } else {
            assert_eq!(xml_extract(&complete.text(), "ChecksumCRC32").as_deref(), Some("y/Q5Jg=="));
        }
    }
    assert_eq!(client.request(host, Method::GET, key, &[], &[], b"").await.body, b"123456789");
    assert_eq!(client.request(host, Method::DELETE, key, &[], &[], b"").await.status, 204);

    // SHA256 + FULL_OBJECT must be rejected upfront at CreateMultipartUpload (400 InvalidRequest)
    let bad_sha_full = client
        .request(
            host,
            Method::POST,
            key,
            &[("uploads", "")],
            &[("x-amz-checksum-algorithm", "SHA256"), ("x-amz-checksum-type", "FULL_OBJECT")],
            b"",
        )
        .await;
    assert_eq!(bad_sha_full.status, 400, "SHA256+FULL_OBJECT MPU init: {}", bad_sha_full.text());

    // COMPOSITE MPU must require per-part checksum in CompleteMultipartUpload XML (#10708 parity)
    let comp_init = client
        .request(
            host,
            Method::POST,
            key,
            &[("uploads", "")],
            &[("x-amz-checksum-algorithm", "CRC32"), ("x-amz-checksum-type", "COMPOSITE")],
            b"",
        )
        .await;
    assert_eq!(comp_init.status, 200, "COMPOSITE MPU init: {}", comp_init.text());
    let comp_uid = xml_extract(&comp_init.text(), "UploadId").expect("COMPOSITE UploadId");
    let comp_up = client
        .request(
            host,
            Method::PUT,
            key,
            &[("uploadId", &comp_uid), ("partNumber", "1")],
            &[("x-amz-checksum-crc32", "y/Q5Jg==")],
            b"123456789",
        )
        .await;
    assert_eq!(comp_up.status, 200, "COMPOSITE upload part: {}", comp_up.text());
    let comp_etag = comp_up.header("etag").expect("COMPOSITE part ETag");
    let missing_part_crc_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{comp_etag}</ETag></Part></CompleteMultipartUpload>"
    );
    let missing_crc_resp = client
        .request(host, Method::POST, key, &[("uploadId", &comp_uid)], &[], missing_part_crc_xml.as_bytes())
        .await;
    assert_eq!(
        missing_crc_resp.status,
        400,
        "COMPOSITE CompleteMultipartUpload missing part checksum must fail 400: {}",
        missing_crc_resp.text()
    );
    assert!(missing_crc_resp.text().contains("InvalidRequest"), "{}", missing_crc_resp.text());
    let with_part_crc_xml = format!(
        "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>{comp_etag}</ETag><ChecksumCRC32>y/Q5Jg==</ChecksumCRC32></Part></CompleteMultipartUpload>"
    );
    let ok_comp_resp = client
        .request(host, Method::POST, key, &[("uploadId", &comp_uid)], &[], with_part_crc_xml.as_bytes())
        .await;
    assert_eq!(ok_comp_resp.status, 200, "COMPOSITE CompleteMultipartUpload: {}", ok_comp_resp.text());
    assert_eq!(client.request(host, Method::DELETE, key, &[], &[], b"").await.status, 204);
}

async fn verify_part_and_copy_checksums(client: &ExpressHttpClient, host: &str, dir: &str) {
    let key = "/regression/checksum-source";
    let body = b"123456789";
    let initiated = client.request(host, Method::POST, key, &[("uploads", "")], &[], b"").await;
    assert_eq!(initiated.status, 200, "MPU init: {}", initiated.text());
    let id = xml_extract(&initiated.text(), "UploadId").expect("UploadId");
    let part = [("uploadId", id.as_str()), ("partNumber", "1")];
    let upload = [("uploadId", id.as_str())];
    let bad = client
        .request(host, Method::PUT, key, &part, &[("x-amz-checksum-crc32", "AAAAAA==")], body)
        .await;
    assert_eq!(bad.status, 400, "part with incorrect digest: {}", bad.text());
    assert!(bad.text().contains("BadDigest"), "{}", bad.text());
    let listed = client.request(host, Method::GET, key, &upload, &[], b"").await;
    assert_eq!(listed.status, 200);
    assert!(!listed.text().contains("<Part>"), "failed upload changed the part list");
    let crc = [("x-amz-checksum-crc32", "y/Q5Jg==")];
    let good = client.request(host, Method::PUT, key, &part, &crc, body).await;
    assert_eq!(good.status, 200, "part with correct digest: {}", good.text());
    assert_eq!(good.header("x-amz-checksum-crc32"), Some("y/Q5Jg=="));
    assert_eq!(client.request(host, Method::DELETE, key, &upload, &[], b"").await.status, 204);

    let target = "/regression/checksum-target";
    let put = client.request(host, Method::PUT, key, &[], &crc, body).await;
    assert_eq!(put.status, 200, "copy source: {}", put.text());
    let source = format!("/{dir}{key}");
    let sha = base64_simd::STANDARD.encode_to_string(Sha256::digest(body));
    for (algorithm, tag, name, expected) in [
        (None, "ChecksumCRC32", "x-amz-checksum-crc32", "y/Q5Jg=="),
        (Some("SHA256"), "ChecksumSHA256", "x-amz-checksum-sha256", sha.as_str()),
    ] {
        let mut headers = vec![("x-amz-copy-source", source.as_str())];
        if let Some(algorithm) = algorithm {
            headers.push(("x-amz-checksum-algorithm", algorithm));
        }
        let copied = client.request(host, Method::PUT, target, &[], &headers, b"").await;
        assert_eq!(copied.status, 200, "copy: {}", copied.text());
        assert_eq!(xml_extract(&copied.text(), tag).as_deref(), Some(expected));
        for method in [Method::HEAD, Method::GET] {
            let read = client
                .request(host, method.clone(), target, &[], &[("x-amz-checksum-mode", "ENABLED")], b"")
                .await;
            assert_eq!(read.status, 200, "read copied checksum: {}", read.text());
            assert_eq!(read.header(name), Some(expected));
            if method == Method::GET {
                assert_eq!(read.body, body);
            }
        }
    }
    for path in [key, target] {
        assert_eq!(client.request(host, Method::DELETE, path, &[], &[], b"").await.status, 204);
    }
}

async fn verify_copy_versions(client: &ExpressHttpClient, ordinary: &aws_sdk_s3::Client, host: &str, dir: &str) -> TestResult {
    use aws_sdk_s3::primitives::ByteStream;
    use aws_sdk_s3::types::{BucketVersioningStatus, VersioningConfiguration};
    let bucket = "express-source-versions";
    ordinary.create_bucket().bucket(bucket).send().await?;
    ordinary
        .put_bucket_versioning()
        .bucket(bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send()
        .await?;
    let mut ids = Vec::new();
    for bytes in [b"old", b"new"] {
        let put = ordinary
            .put_object()
            .bucket(bucket)
            .key("source")
            .body(ByteStream::from_static(bytes))
            .send()
            .await?;
        ids.push(put.version_id().expect("source version").to_owned());
    }
    let path = "/regression/copied";
    let source = format!("/{bucket}/source?versionId={}", ids[0]);
    let copied = client
        .request(host, Method::PUT, path, &[], &[("x-amz-copy-source", &source)], b"")
        .await;
    assert_eq!(copied.status, 200, "copy from historical version: {}", copied.text());
    assert_eq!(copied.header("x-amz-copy-source-version-id"), Some(ids[0].as_str()));
    assert_eq!(client.request(host, Method::GET, path, &[], &[], b"").await.body, b"old");
    let source = format!("/{dir}{path}");
    let local_host = client.base_url.strip_prefix("http://").expect("local test endpoint");
    let conflict = client
        .signed_request(
            Method::PUT,
            local_host,
            &format!("/{bucket}/source"),
            &[],
            &[("x-amz-copy-source", &source), ("if-none-match", "*")],
            b"",
            "s3",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(conflict.status, 412, "copy to existing target: {}", conflict.text());
    let latest = ordinary.get_object().bucket(bucket).key("source").send().await?;
    assert_eq!(latest.version_id(), Some(ids[1].as_str()));
    let expected_etag = latest.e_tag().expect("current version ETag").to_owned();
    assert_eq!(latest.body.collect().await?.into_bytes().as_ref(), b"new");
    let accepted = client
        .signed_request(
            Method::PUT,
            local_host,
            &format!("/{bucket}/source"),
            &[],
            &[("x-amz-copy-source", &source), ("if-match", &expected_etag)],
            b"",
            "s3",
            &client.access_key,
            &client.secret_key,
            None,
        )
        .await;
    assert_eq!(accepted.status, 200, "copy with matching target: {}", accepted.text());
    let version = accepted.header("x-amz-version-id").expect("new destination version");
    assert!(!ids.iter().any(|id| id == version));
    ids.push(version.to_owned());
    let restored = ordinary.get_object().bucket(bucket).key("source").send().await?;
    assert_eq!(restored.version_id(), Some(version));
    assert_eq!(restored.body.collect().await?.into_bytes().as_ref(), b"old");
    assert_eq!(client.request(host, Method::DELETE, path, &[], &[], b"").await.status, 204);
    for id in ids {
        ordinary
            .delete_object()
            .bucket(bucket)
            .key("source")
            .version_id(id)
            .send()
            .await?;
    }
    ordinary.delete_bucket().bucket(bucket).send().await?;

    // Path-style general-purpose bucket `v20180820` must not be shadowed by S3 Control middleware
    ordinary.create_bucket().bucket("v20180820").send().await?;
    ordinary
        .put_object()
        .bucket("v20180820")
        .key("accesspoint/object.txt")
        .body(ByteStream::from_static(b"gp-v20180820-payload"))
        .send()
        .await?;
    let gp_read = ordinary
        .get_object()
        .bucket("v20180820")
        .key("accesspoint/object.txt")
        .send()
        .await?;
    assert_eq!(gp_read.body.collect().await?.into_bytes().as_ref(), b"gp-v20180820-payload");
    ordinary
        .delete_object()
        .bucket("v20180820")
        .key("accesspoint/object.txt")
        .send()
        .await?;
    ordinary.delete_bucket().bucket("v20180820").send().await?;
    Ok(())
}

const INVENTORY_DESTINATION: &str = "express-inventory-destination";

async fn configure_inventory(
    client: &ExpressHttpClient,
    s3: &aws_sdk_s3::Client,
    regional: &str,
    dir: &str,
    arn: &str,
) -> TestResult {
    s3.create_bucket().bucket(INVENTORY_DESTINATION).send().await?;
    let policy = serde_json::json!({
        "Version":"2012-10-17",
        "Statement":[{
            "Effect":"Allow", "Principal":{"Service":"s3express.amazonaws.com"}, "Action":"s3:PutObject",
            "Resource":format!("arn:aws:s3:::{INVENTORY_DESTINATION}/reports/{dir}/*"),
            "Condition":{"StringEquals":{"aws:SourceAccount":ACCOUNT_ID,"s3:x-amz-acl":"bucket-owner-full-control"},"ArnLike":{"aws:SourceARN":arn}}
        }]
    });
    s3.put_bucket_policy()
        .bucket(INVENTORY_DESTINATION)
        .policy(policy.to_string())
        .send()
        .await?;
    let path = format!("/{dir}");
    for (id, enabled, encryption) in [("disabled", false, ""), ("daily", true, "<Encryption><SSE-S3/></Encryption>")] {
        let xml = format!(
            r#"<InventoryConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Destination><S3BucketDestination><AccountId>{ACCOUNT_ID}</AccountId>
        <Bucket>arn:aws:s3:::{INVENTORY_DESTINATION}</Bucket><Format>CSV</Format><Prefix>reports</Prefix>{encryption}</S3BucketDestination></Destination>
        <IsEnabled>{enabled}</IsEnabled><Filter><Prefix>large/</Prefix></Filter><Id>{id}</Id>
        <IncludedObjectVersions>Current</IncludedObjectVersions><OptionalFields><Field>Size</Field><Field>StorageClass</Field></OptionalFields>
        <Schedule><Frequency>Daily</Frequency></Schedule></InventoryConfiguration>"#
        );
        let query = [("inventory", ""), ("id", id)];
        let checksum = base64_simd::STANDARD.encode_to_string(md5::Md5::digest(xml.as_bytes()));
        let put = client
            .request(regional, Method::PUT, &path, &query, &[("content-md5", &checksum)], xml.as_bytes())
            .await;
        assert_eq!(put.status, 200, "PUT inventory: {}", put.text());
        let read = client.request(regional, Method::GET, &path, &query, &[], b"").await;
        assert_eq!(read.status, 200, "GET inventory: {}", read.text());
        assert_eq!(xml_extract(&read.text(), "AccountId").as_deref(), Some(ACCOUNT_ID));
        assert_eq!(xml_extract(&read.text(), "IncludedObjectVersions").as_deref(), Some("Current"));
        assert!(read.text().contains("<Field>Size</Field>") && read.text().contains("<Field>StorageClass</Field>"));
        assert_eq!(read.text().contains("<SSE-S3"), enabled);
    }
    Ok(())
}

async fn verify_inventory_delivery(client: &ExpressHttpClient, s3: &aws_sdk_s3::Client, regional: &str, dir: &str) -> TestResult {
    use std::io::Read;
    use tokio::time::{Duration, interval, timeout};
    let prefix = format!("reports/{dir}/daily/");
    let objects = timeout(Duration::from_secs(75), async {
        let mut ticks = interval(Duration::from_millis(500));
        loop {
            ticks.tick().await;
            let page = s3
                .list_objects_v2()
                .bucket(INVENTORY_DESTINATION)
                .send()
                .await
                .expect("list inventory objects");
            let keys: Vec<_> = page.contents().iter().filter_map(|o| o.key().map(str::to_owned)).collect();
            if keys.iter().any(|key| key.ends_with("/manifest.json")) {
                break keys;
            }
        }
    })
    .await
    .expect("enabled inventory must be delivered after restart");
    assert!(
        objects.iter().all(|k| k.starts_with(&prefix)),
        "unexpected or disabled inventory objects: {objects:?}"
    );
    assert_eq!(objects.len(), 4, "one CSV, symlink and manifest pair");
    let get = async |suffix: &str| {
        let key = objects
            .iter()
            .find(|key| key.ends_with(suffix))
            .expect("expected inventory artifact");
        let response = s3
            .get_object()
            .bucket(INVENTORY_DESTINATION)
            .key(key)
            .send()
            .await
            .expect("read inventory artifact");
        assert_eq!(response.server_side_encryption().map(|alg| alg.as_str()), Some("AES256"));
        response.body.collect().await.expect("inventory data").into_bytes()
    };
    let manifest = get("/manifest.json").await;
    let digest = hex_lower(&md5::Md5::digest(&manifest));
    assert_eq!(get("/manifest.checksum").await.as_ref(), digest.as_bytes());
    let doc: serde_json::Value = serde_json::from_slice(&manifest)?;
    assert_eq!(doc["sourceBucket"], dir);
    assert_eq!(doc["fileSchema"], "Bucket, Key, Size, StorageClass");
    let data = get(".csv.gz").await;
    assert_eq!(doc["files"][0]["MD5checksum"], hex_lower(&md5::Md5::digest(&data)));
    assert_eq!(doc["files"][0]["size"], data.len());
    let key = doc["files"][0]["key"].as_str().expect("inventory object key");
    assert!(objects.iter().any(|k| k == key));
    let mut rows = String::new();
    flate2::read::GzDecoder::new(data.as_ref()).read_to_string(&mut rows)?;
    assert_eq!(rows, format!("\"{dir}\",\"large%2Fstream.bin\",\"8\",\"EXPRESS_ONEZONE\"\n"));
    for id in ["disabled", "daily"] {
        let deleted = client
            .request(regional, Method::DELETE, &format!("/{dir}"), &[("inventory", ""), ("id", id)], &[], b"")
            .await;
        assert_eq!(deleted.status, 204, "DELETE inventory: {}", deleted.text());
    }
    for key in objects {
        s3.delete_object().bucket(INVENTORY_DESTINATION).key(key).send().await?;
    }
    s3.delete_bucket().bucket(INVENTORY_DESTINATION).send().await?;
    Ok(())
}

#[tokio::test]
async fn test_s3_express_protocol_gc_and_inventory_e2e() -> TestResult {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    let master_key = base64_simd::STANDARD.encode_to_string(rand::random::<[u8; 32]>());
    let settings = [
        ("RUSTFS_ZONE_ID", AZ_ID),
        ("RUSTFS_ACCOUNT_ID", ACCOUNT_ID),
        ("RUSTFS_SSE_S3_MASTER_KEY", master_key.as_str()),
    ];
    env.start_rustfs_server_with_env(vec![], &settings).await?;
    let client = ExpressHttpClient::new(&env);
    let s3_client = env.create_s3_client();
    let regional_host = format!("s3express-control.{REGION}.amazonaws.com");
    let dir_bucket = format!("e2e-protocol--{AZ_ID}--x-s3");
    let zonal_host = format!("{dir_bucket}.s3express-{AZ_ID}.{REGION}.amazonaws.com");
    let arn = create_directory(&client, &regional_host, &dir_bucket).await;
    verify_read_append_delete_and_gc(&client, &zonal_host, &env.temp_dir).await?;
    verify_multipart_conditions(&client, &zonal_host).await;
    verify_part_and_copy_checksums(&client, &zonal_host, &dir_bucket).await;
    verify_copy_versions(&client, &s3_client, &zonal_host, &dir_bucket).await?;

    let keys = ["/large/stream.bin", "/other/skip.bin"];
    for key in keys {
        let put = client.request(&zonal_host, Method::PUT, key, &[], &[], b"sentinel").await;
        assert_eq!(put.status, 200, "inventory source: {}", put.text());
    }
    configure_inventory(&client, &s3_client, &regional_host, &dir_bucket, &arn).await?;
    // Rotate only this disposable server's fixture credentials. The SSE-S3
    // master key stays constant, so old objects must remain readable.
    env.access_key = "rotatedroot".to_owned();
    env.secret_key = "rotatedrootsecret".to_owned();
    env.restart_server_preserving_data(vec![], &settings).await?;
    let client = ExpressHttpClient::new(&env);
    let existing = client.request(&zonal_host, Method::GET, keys[0], &[], &[], b"").await;
    assert_eq!(existing.status, 200, "read after rotation: {}", existing.text());
    assert_eq!(existing.body, b"sentinel");
    let s3_client = env.create_s3_client();
    verify_inventory_delivery(&client, &s3_client, &regional_host, &dir_bucket).await?;
    for key in keys {
        let delete = client.request(&zonal_host, Method::DELETE, key, &[], &[], b"").await;
        assert_eq!(delete.status, 204, "cleanup: {}", delete.text());
    }
    let deleted = client
        .request(&regional_host, Method::DELETE, &format!("/{dir_bucket}"), &[], &[], b"")
        .await;
    assert_eq!(deleted.status, 204, "directory cleanup: {}", deleted.text());
    Ok(())
}

async fn verify_paged_append_reads(client: &ExpressHttpClient, host: &str, key: &str, expected: &[u8]) -> String {
    let length = expected.len().to_string();
    let head = client.request(host, Method::HEAD, key, &[], &[], b"").await;
    assert_eq!(head.status, 200, "HEAD {key}");
    assert_eq!(head.header("content-length"), Some(length.as_str()));
    let etag = head.header("etag").expect("ETag after 131 appends");
    let full = client.request(host, Method::GET, key, &[], &[], b"").await;
    assert_eq!(full.status, 200, "GET {key}");
    assert_eq!(full.header("etag"), Some(etag));
    assert_eq!(full.body, expected, "full payload of {key}");

    // Cover both 64-segment boundaries separately and in one read reaching the last three parts.
    let page = 64 * 6;
    for (start, end) in [
        (page - 2, page + 3),
        (2 * page - 2, 2 * page + 3),
        (page - 2, expected.len() - 1),
    ] {
        let range = format!("bytes={start}-{end}");
        let read = client.request(host, Method::GET, key, &[], &[("range", &range)], b"").await;
        assert_eq!(read.status, 206, "GET {key} {range}");
        let content_range = format!("bytes {start}-{end}/{length}");
        assert_eq!(read.header("content-range"), Some(content_range.as_str()));
        assert_eq!(read.body, &expected[start..=end], "{key} {range}");
    }

    for number in [1usize, 64, 65, 128, 129, 131] {
        let start = (number - 1) * 6;
        let part = client
            .request(host, Method::GET, key, &[("partNumber", &number.to_string())], &[], b"")
            .await;
        assert_eq!(part.status, 206, "GET {key} part {number}");
        assert_eq!(part.header("x-amz-mp-parts-count"), Some("131"));
        let content_range = format!("bytes {start}-{}/{length}", start + 5);
        assert_eq!(part.header("content-range"), Some(content_range.as_str()));
        assert_eq!(part.body, &expected[start..start + 6], "{key} part {number}");
    }
    let past_end = client
        .request(host, Method::GET, key, &[("partNumber", "132")], &[], b"")
        .await;
    assert_eq!(past_end.status, 416, "part past the tail of {key}");

    // Use a wire page size different from the storage page size to expose gaps and duplicates.
    for (marker, last, next) in [(0, 65, Some("65")), (65, 130, Some("130")), (130, 131, None)] {
        let marker_text = marker.to_string();
        let attrs = client
            .request(
                host,
                Method::GET,
                key,
                &[("attributes", "")],
                &[
                    ("x-amz-object-attributes", "ObjectParts,ObjectSize"),
                    ("x-amz-max-parts", "65"),
                    ("x-amz-part-number-marker", &marker_text),
                ],
                b"",
            )
            .await;
        assert_eq!(attrs.status, 200, "GetObjectAttributes {key} after part {marker}");
        let xml = attrs.text();
        assert_eq!(xml_extract(&xml, "ObjectSize").as_deref(), Some(length.as_str()));
        let parts = xml_extract(&xml, "ObjectParts").expect("GetObjectAttributes ObjectParts");
        assert_eq!(xml_extract(&parts, "PartsCount").as_deref(), Some("131"));
        assert_eq!(xml_extract(&parts, "MaxParts").as_deref(), Some("65"));
        assert_eq!(xml_extract(&parts, "PartNumberMarker").as_deref(), Some(marker_text.as_str()));
        assert_eq!(xml_extract(&parts, "NextPartNumberMarker").as_deref(), next);
        assert_eq!(
            xml_extract(&parts, "IsTruncated").as_deref(),
            Some(if next.is_some() { "true" } else { "false" })
        );
        let mut entries = parts.split("<Part>").skip(1);
        for number in marker + 1..=last {
            let part = entries.next().expect("missing part on GetObjectAttributes page");
            assert_eq!(
                xml_extract(part, "PartNumber"),
                Some(number.to_string()),
                "part order after marker {marker}"
            );
            assert_eq!(xml_extract(part, "Size").as_deref(), Some("6"));
        }
        assert!(entries.next().is_none(), "extra part after {last}");
    }
    etag.to_owned()
}

async fn verify_admin_revocation_replay(env: &RustFSTestEnvironment) -> TestResult {
    let create = serde_json::json!({"secretKey": uuid::Uuid::new_v4().simple().to_string()});
    let created = admin_ok(env, Method::POST, "/rustfs/admin/v5/users?userId=express-test", Some(create.to_string())).await?;
    let user: serde_json::Value = serde_json::from_str(&created)?;
    let body = serde_json::json!({"etag": user["etag"], "requestId": uuid::Uuid::new_v4().to_string()}).to_string();

    // Disable must publish the Express watermark before returning. Replaying
    // its receipt must not publish another revocation.
    let path = std::path::Path::new(&env.temp_dir).join(".rustfs.sys/s3express/revocation.json/xl.meta");
    let before = path.try_exists()?.then(|| std::fs::read(&path)).transpose()?;
    let disable = "/rustfs/admin/v5/users/express-test:disable";
    let response = admin_ok(env, Method::POST, disable, Some(body.clone())).await?;
    let published = std::fs::read(&path)?;
    assert!(!published.is_empty() && before.as_ref() != Some(&published));
    let replay = admin_ok(env, Method::POST, disable, Some(body)).await?;
    assert_eq!(response, replay);
    let disabled: serde_json::Value = serde_json::from_str(&response)?;
    assert_ne!(user["etag"], disabled["etag"]);
    let no_op = serde_json::json!({"etag": disabled["etag"], "requestId": uuid::Uuid::new_v4().to_string()});
    assert_eq!(admin_ok(env, Method::POST, disable, Some(no_op.to_string())).await?, response);
    assert!(std::fs::read(&path)? == published);
    Ok(())
}

#[tokio::test]
async fn test_s3_express_paged_append_rename_restart_e2e() -> TestResult {
    init_logging();
    let mut env = RustFSTestEnvironment::new().await?;
    let master_key = base64_simd::STANDARD.encode_to_string(rand::random::<[u8; 32]>());
    let custom_account_id = "987654321098";
    let data_origin = "http://127.0.0.1:9001";
    let management_origin = "http://127.0.0.1:9002";
    let settings = [
        ("RUSTFS_ZONE_ID", AZ_ID),
        ("RUSTFS_ACCOUNT_ID", custom_account_id),
        ("RUSTFS_SSE_S3_MASTER_KEY", master_key.as_str()),
        ("RUSTFS_CORS_ALLOWED_ORIGINS", data_origin),
        ("RUSTFS_CONSOLE_CORS_ALLOWED_ORIGINS", management_origin),
    ];
    env.start_rustfs_server_with_env(vec![], &settings).await?;
    let management = ExpressHttpClient {
        base_url: env.management_url()?,
        ..ExpressHttpClient::new(&env)
    };
    let capabilities = async |origin: &str| {
        management
            .signed_request(
                Method::GET,
                env.admin_address(),
                "/rustfs/admin/v4/runtime/capabilities",
                &[],
                &[("origin", origin)],
                b"",
                "s3",
                &env.access_key,
                &env.secret_key,
                None,
            )
            .await
    };
    let data_only = capabilities(data_origin).await;
    assert_eq!(data_only.status, 200);
    assert!(data_only.header("access-control-allow-origin").is_none());
    assert!(data_only.header("access-control-allow-credentials").is_none());
    let caps_resp = capabilities(management_origin).await;
    assert_eq!(caps_resp.status, 200, "runtime capabilities: {}", caps_resp.text());
    let caps_json: serde_json::Value = serde_json::from_slice(&caps_resp.body)?;
    assert_eq!(caps_json["s3_express"]["contract_version"], 1);
    assert_eq!(caps_json["s3_express"]["account_id"], custom_account_id);
    assert_eq!(caps_resp.header("access-control-allow-origin"), Some(management_origin));
    assert!(caps_resp.header("access-control-allow-credentials").is_none());
    let exposed_cors = caps_resp.header("access-control-expose-headers").unwrap_or_default();
    assert!(exposed_cors.contains("x-amz-bucket-location-name"), "{exposed_cors}");
    assert!(exposed_cors.contains("x-amz-object-size"), "{exposed_cors}");
    assert!(!exposed_cors.contains("x-amz-s3session-token"), "{exposed_cors}");

    let client = ExpressHttpClient::new(&env);
    let ctrl_list = client
        .signed_request(
            Method::GET,
            &env.address,
            "/v20180820/accesspointfordirectory",
            &[],
            &[("x-amz-account-id", custom_account_id), ("origin", data_origin)],
            b"",
            "s3control",
            &env.access_key,
            &env.secret_key,
            None,
        )
        .await;
    assert_eq!(ctrl_list.status, 200, "S3 Control with custom account_id: {}", ctrl_list.text());
    assert_eq!(ctrl_list.header("access-control-allow-origin"), Some(data_origin));
    let regional = format!("s3express-control.{REGION}.amazonaws.com");
    let bucket = format!("e2e-paged--{AZ_ID}--x-s3");
    let host = format!("{bucket}.s3express-{AZ_ID}.{REGION}.amazonaws.com");
    create_directory(&client, &regional, &bucket).await;
    verify_admin_revocation_replay(&env).await?;
    let source = "/paged/source.bin";
    let target = "/archive/renamed.bin";
    let mut expected = Vec::new();
    for index in 0..131 {
        let payload = format!("p{index:05}");
        let offset = expected.len().to_string();
        let put = client
            .request(
                &host,
                Method::PUT,
                source,
                &[],
                &[("x-amz-write-offset-bytes", &offset)],
                payload.as_bytes(),
            )
            .await;
        assert_eq!(put.status, 200, "append at {offset}: {}", put.text());
        expected.extend_from_slice(payload.as_bytes());
        let size = expected.len().to_string();
        assert_eq!(put.header("x-amz-object-size"), Some(size.as_str()), "append at {offset}");
    }
    let etag = verify_paged_append_reads(&client, &host, source, &expected).await;

    let renamed = client
        .request(
            &host,
            Method::PUT,
            target,
            &[("renameObject", "")],
            &[("x-amz-rename-source", source.trim_start_matches('/'))],
            b"",
        )
        .await;
    assert_eq!(renamed.status, 200, "RenameObject: {}", renamed.text());
    assert_eq!(client.request(&host, Method::HEAD, source, &[], &[], b"").await.status, 404);
    let destination = client.request(&host, Method::HEAD, target, &[], &[], b"").await;
    assert_eq!(destination.status, 200, "HEAD after rename");
    assert_eq!(destination.header("etag"), Some(etag.as_str()));

    env.restart_server_preserving_data(vec![], &settings).await?;
    let client = ExpressHttpClient::new(&env);
    assert_eq!(client.request(&host, Method::HEAD, source, &[], &[], b"").await.status, 404);
    assert_eq!(verify_paged_append_reads(&client, &host, target, &expected).await, etag);

    let replacement = client.request(&host, Method::PUT, target, &[], &[], b"replacement").await;
    assert_eq!(replacement.status, 200, "overwrite paged object: {}", replacement.text());
    let updated = client.request(&host, Method::GET, target, &[], &[], b"").await;
    assert_eq!(updated.status, 200);
    assert_eq!(updated.body, b"replacement");
    let stale = client
        .request(&host, Method::GET, target, &[("partNumber", "65")], &[], b"")
        .await;
    assert_eq!(stale.status, 416, "overwritten segments must no longer be addressable");
    let deleted = client.request(&host, Method::DELETE, target, &[], &[], b"").await;
    assert_eq!(deleted.status, 204, "delete overwritten object: {}", deleted.text());

    env.restart_server_preserving_data(vec![], &settings).await?;
    let client = ExpressHttpClient::new(&env);
    for key in [source, target] {
        assert_eq!(
            client.request(&host, Method::HEAD, key, &[], &[], b"").await.status,
            404,
            "{key} after restart"
        );
    }
    let cleanup = client
        .request(&regional, Method::DELETE, &format!("/{bucket}"), &[], &[], b"")
        .await;
    assert_eq!(cleanup.status, 204, "directory cleanup: {}", cleanup.text());
    Ok(())
}
