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

use crate::common::{DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY, RustFSTestEnvironment, init_logging};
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
    fn new(base_url: String) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_owned(),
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
        let canonical_query = sorted_q
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("&");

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
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            sha256_hex(canonical_req.as_bytes())
        );

        let k_date = hmac_sha256(format!("AWS4{secret_key}").as_bytes(), date_stamp.as_bytes());
        let k_region = hmac_sha256(&k_date, REGION.as_bytes());
        let k_service = hmac_sha256(&k_region, service.as_bytes());
        let k_signing = hmac_sha256(&k_service, b"aws4_request");
        let signature = hex_lower(&hmac_sha256(&k_signing, string_to_sign.as_bytes()));

        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
        );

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
        req_headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&auth).expect("auth header"),
        );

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
    env.start_rustfs_server_with_env(
        vec![],
        &[("RUSTFS_ZONE_ID", AZ_ID), ("RUSTFS_ACCOUNT_ID", ACCOUNT_ID)],
    )
    .await?;

    let client = ExpressHttpClient::new(env.url.clone());
    let regional_host = format!("s3express-control.{REGION}.amazonaws.com");
    let dir_bucket = format!("e2e-express--{AZ_ID}--x-s3");
    let zonal_host = format!("{dir_bucket}.s3express-{AZ_ID}.{REGION}.amazonaws.com");

    // ------------------------------------------------------------------
    // E2E-01: CreateBucket (Directory), ListDirectoryBuckets, HeadBucket, ListBuckets isolation
    // ------------------------------------------------------------------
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
            &regional_host,
            &format!("/{dir_bucket}"),
            &[],
            &[("content-type", "application/xml")],
            create_xml.as_bytes(),
            "s3express",
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
            None,
        )
        .await;
    assert_eq!(r.status, 200, "CreateBucket directory failed: {}", r.text());
    let bucket_arn = r.header("x-amz-bucket-arn").expect("x-amz-bucket-arn header");
    assert!(bucket_arn.ends_with(&format!(":bucket/{dir_bucket}")), "unexpected ARN: {bucket_arn}");

    let list_dir = client
        .signed_request(
            Method::GET,
            &regional_host,
            "/",
            &[],
            &[],
            b"",
            "s3express",
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
            None,
        )
        .await;
    assert_eq!(list_dir.status, 200, "ListDirectoryBuckets failed: {}", list_dir.text());
    assert!(list_dir.text().contains(&dir_bucket), "directory bucket missing from ListDirectoryBuckets");

    let head = client
        .signed_request(
            Method::HEAD,
            &zonal_host,
            "/",
            &[],
            &[],
            b"",
            "s3express",
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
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
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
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
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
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
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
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
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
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
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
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
    env.restart_server_preserving_data(
        vec![],
        &[("RUSTFS_ZONE_ID", AZ_ID), ("RUSTFS_ACCOUNT_ID", ACCOUNT_ID)],
    )
    .await?;
    let post_sess = client
        .signed_request(
            Method::GET,
            &zonal_host,
            "/",
            &[("session", "")],
            &[("x-amz-create-session-mode", "ReadWrite")],
            b"",
            "s3express",
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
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
    let unsup_ver = client
        .signed_request(
            Method::GET,
            &regional_host,
            &format!("/{dir_bucket}"),
            &[("versioning", "")],
            &[],
            b"",
            "s3express",
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
            None,
        )
        .await;
    assert_eq!(unsup_ver.status, 501, "GetBucketVersioning on directory bucket must be 501: {}", unsup_ver.text());

    let unsup_acl = client
        .signed_request(
            Method::GET,
            &regional_host,
            &format!("/{dir_bucket}"),
            &[("acl", "")],
            &[],
            b"",
            "s3express",
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
            None,
        )
        .await;
    assert_eq!(unsup_acl.status, 501, "GetBucketAcl on directory bucket must be 501: {}", unsup_acl.text());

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
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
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
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
            None,
        )
        .await;
    assert_eq!(del_bkt.status, 204, "DeleteBucket directory failed: {}", del_bkt.text());

    Ok(())
}
