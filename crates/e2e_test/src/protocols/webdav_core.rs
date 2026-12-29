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

//! Core WebDAV tests
//!
//! # Security regression coverage
//!
//! GHSA-3p3x-734c-h5vx (constant-time secret comparison on the WebDAV/FTPS
//! password login path, fixed in rustfs/rustfs#4403) is anchored end-to-end by
//! the authentication-failure block in [`test_webdav_core_operations`], marked
//! with a `GHSA-3p3x` comment. It drives the `ct_eq` rejection branch in
//! `WebDavAuth::authenticate` (`crates/protocols/src/webdav/server.rs`): a
//! valid access key with a wrong secret is rejected (the exact branch the
//! advisory hardened), and an unknown user is rejected with the same status so
//! the two failures are indistinguishable. The sibling FTPS assertion lives in
//! `ftps_core.rs`; the internode RPC fail-closed advisory
//! (GHSA-r5qv-rc46-hv8q, rustfs/rustfs#4402) is anchored by the `ghsa_r5qv_*`
//! unit tests in `crates/ecstore/src/cluster/rpc/http_auth.rs`. See
//! `docs/testing/security-regressions.md` for the full advisory -> test map.
//!
//! Advisory: <https://github.com/rustfs/rustfs/security/advisories/GHSA-3p3x-734c-h5vx>

use crate::common::rustfs_binary_path_with_features;
use crate::common::{
    AdminTransport, admin_add_canned_policy_via, admin_attach_user_policy_via, admin_create_user_via, signed_s3_request,
};
use crate::common::{FAST_DATA_USAGE_SCANNER_ENV, RustFSTestEnvironment, admin_request, build_test_s3_config};
use crate::protocols::test_env::{DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY, ProtocolTestEnvironment};
use anyhow::Result;
use http::Method;
use reqwest::Client;
use std::io::{Read, Write};
use std::time::{Duration, Instant};
use tokio::process::{Child, Command};
use tokio::time::sleep;
use tracing::info;

// Fixed WebDAV port for testing
const WEBDAV_ADDRESS: &str = "127.0.0.1:9080";
const S3_TEST_ADDRESS: &str = "127.0.0.1:9010";

/// Create HTTP client with basic auth
fn create_client() -> Client {
    Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .build()
        .expect("Failed to create HTTP client")
}

/// Get basic auth header value
fn basic_auth_header() -> String {
    basic_auth_header_for(DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY)
}

fn basic_auth_header_for(access_key: &str, secret_key: &str) -> String {
    let credentials = format!("{}:{}", access_key, secret_key);
    let encoded = base64_simd::STANDARD.encode_to_string(credentials);
    format!("Basic {}", encoded)
}

async fn admin_create_user(base_url: &str, username: &str, secret_key: &str) -> Result<()> {
    admin_create_user_via(
        AdminTransport::Signed,
        base_url,
        DEFAULT_ACCESS_KEY,
        DEFAULT_SECRET_KEY,
        username,
        secret_key,
    )
    .await
    .map_err(|e| anyhow::anyhow!(e))
}

async fn admin_add_canned_policy(base_url: &str, policy_name: &str, policy: &serde_json::Value) -> Result<()> {
    admin_add_canned_policy_via(
        AdminTransport::Signed,
        base_url,
        DEFAULT_ACCESS_KEY,
        DEFAULT_SECRET_KEY,
        policy_name,
        &policy.to_string(),
    )
    .await
    .map_err(|e| anyhow::anyhow!(e))
}

async fn admin_attach_policy_to_user(base_url: &str, policy_name: &str, username: &str) -> Result<()> {
    admin_attach_user_policy_via(
        AdminTransport::Signed,
        base_url,
        DEFAULT_ACCESS_KEY,
        DEFAULT_SECRET_KEY,
        policy_name,
        username,
    )
    .await
    .map_err(|e| anyhow::anyhow!(e))
}

async fn start_webdav(
    env: &ProtocolTestEnvironment,
    s3_address: &str,
    webdav_address: &str,
    extra_env: &[(&str, &str)],
) -> Result<(Child, String)> {
    let s3_port = s3_address.parse::<std::net::SocketAddr>()?.port();
    let webdav_port = webdav_address.parse::<std::net::SocketAddr>()?.port();
    let reserved = [s3_port.saturating_sub(1), s3_port, s3_port.saturating_add(1), webdav_port];
    let admin_port = RustFSTestEnvironment::find_available_port_excluding(&reserved)
        .await
        .map_err(|e| anyhow::anyhow!(e))?;
    let admin_address = format!("127.0.0.1:{admin_port}");
    let child = Command::new(rustfs_binary_path_with_features(Some("webdav")))
        .arg("--address")
        .arg(s3_address)
        .env("RUSTFS_CONSOLE_ENABLE", "false")
        .env("RUSTFS_CONSOLE_ADDRESS", &admin_address)
        .env("RUSTFS_ADMIN_LEGACY_ON_S3", "false")
        .env("RUSTFS_WEBDAV_ENABLE", "true")
        .env("RUSTFS_WEBDAV_ADDRESS", webdav_address)
        .env("RUSTFS_WEBDAV_TLS_ENABLED", "false")
        .envs(extra_env.iter().copied())
        .arg(&env.temp_dir)
        .kill_on_drop(true)
        .spawn()?;
    for port in [webdav_port, s3_port, admin_port] {
        ProtocolTestEnvironment::wait_for_port_ready(port, 30)
            .await
            .map_err(|e| anyhow::anyhow!(e))?;
    }

    let admin_url = format!("http://{admin_address}");
    let s3_url = format!("http://{s3_address}");
    // TCP can accept connections before the management handler has its store.
    let deadline = Instant::now() + Duration::from_secs(30);
    for (endpoint, expected) in [(&admin_url, http::StatusCode::OK), (&s3_url, http::StatusCode::NOT_FOUND)] {
        loop {
            let (status, _) = admin_request(
                endpoint,
                Method::GET,
                "/rustfs/admin/v3/info",
                None,
                DEFAULT_ACCESS_KEY,
                DEFAULT_SECRET_KEY,
            )
            .await
            .map_err(|e| anyhow::anyhow!(e))?;
            if status == expected {
                break;
            }
            anyhow::ensure!(
                expected == http::StatusCode::OK && status == http::StatusCode::SERVICE_UNAVAILABLE && Instant::now() < deadline,
                "GET /rustfs/admin/v3/info on {endpoint} returned {status}, expected {expected}"
            );
            sleep(Duration::from_millis(200)).await;
        }
    }
    Ok((child, admin_url))
}

async fn check_unsupported_copy(client: &Client, base_url: &str, s3_url: &str) -> Result<()> {
    let s3 = aws_sdk_s3::Client::from_conf(build_test_s3_config(s3_url, DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY, None, "webdav"));
    let bucket = "dav-test";
    s3.create_bucket().bucket(bucket).send().await?;
    let objects = [("dst", "old"), ("folder/x", "x"), ("src", "new"), ("z/y", "y")];
    for (key, value) in objects {
        s3.put_object()
            .bucket(bucket)
            .key(key)
            .metadata("label", key)
            .body(aws_sdk_s3::primitives::ByteStream::from_static(value.as_bytes()))
            .send()
            .await?;
    }

    let url = format!("{base_url}/{bucket}");
    let options = client
        .request(Method::OPTIONS, format!("{url}/src"))
        .header("Authorization", basic_auth_header())
        .send()
        .await?
        .error_for_status()?;
    let allow = options.headers()["allow"]
        .to_str()?
        .split(',')
        .map(str::trim)
        .collect::<Vec<_>>();
    assert!(allow.contains(&"MOVE"));
    assert!(!allow.contains(&"COPY"));

    for (source, destination, overwrite) in [
        ("src", "dst", None),
        ("src", "dst", Some("T")),
        ("src", "dst", Some("F")),
        ("folder/", "z/", Some("T")),
        ("folder/", "fresh/", Some("T")),
    ] {
        let mut request = client
            .request(Method::from_bytes(b"COPY")?, format!("{url}/{source}"))
            .header("Authorization", basic_auth_header())
            .header("Destination", format!("/{bucket}/{destination}"));
        if let Some(value) = overwrite {
            request = request.header("Overwrite", value);
        }
        let response = request.send().await?;
        assert_eq!(
            response.status(),
            http::StatusCode::NOT_IMPLEMENTED,
            "COPY {source} to {destination}, overwrite={overwrite:?}"
        );
    }

    let listed = s3.list_objects_v2().bucket(bucket).send().await?;
    assert_eq!(
        listed.contents().len(),
        objects.len(),
        "COPY must not create directory markers or extra objects"
    );
    for (key, value) in objects {
        let object = s3.get_object().bucket(bucket).key(key).send().await?;
        assert_eq!(object.metadata().and_then(|m| m.get("label")).map(String::as_str), Some(key));
        assert_eq!(object.body.collect().await?.into_bytes(), value, "{key}");
    }
    Ok(())
}

async fn check_move_metadata(client: &Client, s3_url: &str, bucket: &str) -> Result<()> {
    let s3 = crate::protocols::sftp_helpers::build_test_s3_client(s3_url);
    let plaintext = b"console.log('hello');";
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(plaintext)?;
    let compressed = encoder.finish()?;

    s3.put_object()
        .bucket(bucket)
        .key("assets/app.js")
        .content_type("application/javascript")
        .content_encoding("gzip")
        .cache_control("max-age=90")
        .content_disposition("inline")
        .content_language("en")
        .expires(aws_sdk_s3::primitives::DateTime::from_secs(1_893_456_000))
        .metadata("author", "alice")
        .metadata("mtime", "1234")
        .metadata("rustfs-ec-block-size-hint", "262144")
        .body(aws_sdk_s3::primitives::ByteStream::from(compressed.clone()))
        .send()
        .await?;

    let head_url = format!("{s3_url}/{bucket}/assets/app.js");
    let response = signed_s3_request(Method::HEAD, &head_url, None, None, DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY)
        .await
        .map_err(|error| anyhow::anyhow!("{error}"))?;
    assert!(response.status().is_success());
    assert_eq!(
        response
            .headers()
            .get("x-rustfs-effective-ec-block-size")
            .and_then(|v| v.to_str().ok()),
        Some("262144"),
        "the direct S3 PUT should apply the layout hint"
    );

    for (from, to, source, destination) in [
        ("assets/app.js", "assets/live.js", "assets/app.js", "assets/live.js"),
        ("assets/", "published/", "assets/live.js", "published/live.js"),
    ] {
        let before = s3.head_object().bucket(bucket).key(source).send().await?;
        assert_eq!(before.content_type(), Some("application/javascript"));
        assert_eq!(before.content_encoding(), Some("gzip"));
        assert_eq!(before.cache_control(), Some("max-age=90"));
        assert_eq!(before.content_disposition(), Some("inline"));
        assert_eq!(before.content_language(), Some("en"));
        assert_eq!(before.expires_string(), Some("Tue, 01 Jan 2030 00:00:00 GMT"));
        assert_eq!(before.metadata().and_then(|m| m.get("author")).map(String::as_str), Some("alice"));
        assert_eq!(before.metadata().and_then(|m| m.get("mtime")).map(String::as_str), Some("1234"));
        assert_eq!(
            before
                .metadata()
                .and_then(|m| m.get("rustfs-ec-block-size-hint"))
                .map(String::as_str),
            Some("262144")
        );
        let source_object = s3.get_object().bucket(bucket).key(source).send().await?;
        let source_bytes = source_object.body.collect().await?.into_bytes();
        assert_eq!(source_bytes.as_ref(), compressed);

        let response = client
            .request(Method::from_bytes(b"MOVE")?, format!("http://{WEBDAV_ADDRESS}/{bucket}/{from}"))
            .header("Authorization", basic_auth_header())
            .header("Destination", format!("/{bucket}/{to}"))
            .send()
            .await?;
        assert_eq!(response.status().as_u16(), 201, "MOVE {from} to {to}");
        let missing = s3
            .head_object()
            .bucket(bucket)
            .key(source)
            .send()
            .await
            .expect_err("source must be removed");
        assert_eq!(missing.raw_response().map(|response| response.status().as_u16()), Some(404));

        let after = s3.head_object().bucket(bucket).key(destination).send().await?;
        assert_eq!(after.content_type(), before.content_type());
        assert_eq!(after.content_encoding(), before.content_encoding());
        assert_eq!(after.cache_control(), before.cache_control());
        assert_eq!(after.content_disposition(), before.content_disposition());
        assert_eq!(after.content_language(), before.content_language());
        assert_eq!(after.expires_string(), before.expires_string());
        assert_eq!(after.metadata(), before.metadata());
        let head_url = format!("{s3_url}/{bucket}/{destination}");
        let response = signed_s3_request(Method::HEAD, &head_url, None, None, DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        assert!(response.status().is_success());
        assert_eq!(
            response
                .headers()
                .get("x-rustfs-effective-ec-block-size")
                .and_then(|v| v.to_str().ok()),
            Some("1048576")
        );
        let object = s3.get_object().bucket(bucket).key(destination).send().await?;
        assert_eq!(object.content_encoding(), Some("gzip"));
        let bytes = object.body.collect().await?.into_bytes();
        assert_eq!(bytes, source_bytes);
        let mut decoded = Vec::new();
        flate2::read::GzDecoder::new(bytes.as_ref()).read_to_end(&mut decoded)?;
        assert_eq!(decoded, plaintext);
    }
    Ok(())
}

async fn check_move_overwrite(client: &Client, s3_url: &str) -> Result<()> {
    let s3 = crate::protocols::sftp_helpers::build_test_s3_client(s3_url);
    let bucket = "webdav-move-overwrite";
    s3.create_bucket().bucket(bucket).send().await?;
    let objects = [("a/x", "x"), ("a/y", "y"), ("other/sub/data", "data")];
    for (key, body) in objects {
        s3.put_object()
            .bucket(bucket)
            .key(key)
            .metadata("origin", key)
            .content_type("text/plain")
            .body(aws_sdk_s3::primitives::ByteStream::from_static(body.as_bytes()))
            .send()
            .await?;
    }

    let move_request = |from: &str, to: &str| {
        client
            .request(
                Method::from_bytes(b"MOVE").expect("valid MOVE method"),
                format!("http://{WEBDAV_ADDRESS}/{bucket}/{from}"),
            )
            .header("Authorization", basic_auth_header())
            .header("Destination", format!("/{bucket}/{to}"))
    };
    let response = move_request("a/", "a/x").header("Overwrite", "F").send().await?;
    anyhow::ensure!(response.status() == 412, "Overwrite: F returned {}", response.status());

    for (from, to) in [
        ("a/", "a/x"),
        ("other/", "other/sub/"),
        ("a/x", "a/"),
        ("other/sub/", "other/"),
    ] {
        let response = move_request(from, to).send().await?;
        anyhow::ensure!(response.status() == 403, "MOVE {from} to {to} returned {}", response.status());

        let listing = s3.list_objects_v2().bucket(bucket).send().await?;
        let keys: Vec<_> = listing.contents().iter().filter_map(|object| object.key()).collect();
        anyhow::ensure!(keys == objects.map(|(key, _)| key), "MOVE to {to} left keys {keys:?}");
        for (key, body) in objects {
            let object = s3.get_object().bucket(bucket).key(key).send().await?;
            anyhow::ensure!(object.content_type() == Some("text/plain"), "content type changed for {key}");
            anyhow::ensure!(
                object.metadata().and_then(|m| m.get("origin")).map(String::as_str) == Some(key),
                "metadata changed for {key}"
            );
            anyhow::ensure!(object.body.collect().await?.into_bytes() == body, "bytes changed for {key}");
        }
    }

    let response = move_request("a/y", "a/x").send().await?;
    anyhow::ensure!(response.status().is_success(), "sibling overwrite returned {}", response.status());
    let replaced = s3.get_object().bucket(bucket).key("a/x").send().await?;
    anyhow::ensure!(replaced.body.collect().await?.into_bytes() == "y", "overwrite did not replace a/x");
    Ok(())
}

/// Test WebDAV: MKCOL (create bucket), PUT, GET, DELETE, PROPFIND operations
pub async fn test_webdav_core_operations() -> Result<()> {
    let env = ProtocolTestEnvironment::new().map_err(|e| anyhow::anyhow!("{}", e))?;
    info!("Starting WebDAV server on {}", WEBDAV_ADDRESS);
    let (mut server_process, admin_base_url) = start_webdav(
        &env,
        S3_TEST_ADDRESS,
        WEBDAV_ADDRESS,
        &[
            (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_ENABLE, "true"),
            (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED, "true"),
        ],
    )
    .await?;

    let result = async {
        let client = create_client();
        let auth_header = basic_auth_header();
        let base_url = format!("http://{}", WEBDAV_ADDRESS);
        let s3_base_url = format!("http://{S3_TEST_ADDRESS}");

        check_unsupported_copy(&client, &base_url, &s3_base_url).await?;

        // Test PROPFIND at root (list buckets)
        info!("Testing WebDAV: PROPFIND at root (list buckets)");
        let resp = client
            .request(reqwest::Method::from_bytes(b"PROPFIND").unwrap(), &base_url)
            .header("Authorization", &auth_header)
            .header("Depth", "1")
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 207,
            "PROPFIND at root should succeed, got: {}",
            resp.status()
        );
        info!("PASS: PROPFIND at root successful");

        // Test MKCOL (create bucket)
        let bucket_name = "webdav-test-bucket";
        info!("Testing WebDAV: MKCOL (create bucket '{}')", bucket_name);
        let resp = client
            .request(reqwest::Method::from_bytes(b"MKCOL").unwrap(), format!("{}/{}", base_url, bucket_name))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "MKCOL should succeed, got: {}",
            resp.status()
        );
        info!("PASS: MKCOL bucket '{}' successful", bucket_name);

        // Test PUT (upload file)
        let filename = "test-file.txt";
        let file_content = "Hello, WebDAV!";
        info!("Testing WebDAV: PUT (upload file '{}')", filename);
        let resp = client
            .put(format!("{}/{}/{}", base_url, bucket_name, filename))
            .header("Authorization", &auth_header)
            .body(file_content)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "PUT should succeed, got: {}",
            resp.status()
        );
        info!("PASS: PUT file '{}' successful", filename);

        // Regression for #6260: a bucket-scoped policy must be able to discover its bucket at the
        // WebDAV root without the unrelated global ListAllMyBuckets permission.
        let scoped_bucket = "webdav-scoped-bucket";
        let scoped_file = "visible.txt";
        let scoped_user = "webdav-scoped-user";
        let scoped_secret = "webdav-scoped-secret";
        let scoped_policy_name = "webdav-scoped-policy";

        let resp = client
            .request(reqwest::Method::from_bytes(b"MKCOL").unwrap(), format!("{}/{}", base_url, scoped_bucket))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert_eq!(resp.status().as_u16(), 201, "scoped test bucket should be created");

        let resp = client
            .put(format!("{}/{}/{}", base_url, scoped_bucket, scoped_file))
            .header("Authorization", &auth_header)
            .body("visible to the scoped principal")
            .send()
            .await?;
        assert_eq!(resp.status().as_u16(), 201, "scoped test object should be created");

        admin_create_user(&admin_base_url, scoped_user, scoped_secret).await?;
        admin_add_canned_policy(
            &admin_base_url,
            scoped_policy_name,
            &serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:*"],
                        "Resource": [
                            format!("arn:aws:s3:::{}", scoped_bucket),
                            format!("arn:aws:s3:::{}/*", scoped_bucket)
                        ]
                    },
                    {
                        "Effect": "Deny",
                        "Action": ["s3:*"],
                        "Resource": [
                            format!("arn:aws:s3:::{}", scoped_bucket),
                            format!("arn:aws:s3:::{}/*", scoped_bucket)
                        ],
                        "Condition": { "Bool": { "aws:SecureTransport": "true" } }
                    },
                    {
                        "Effect": "Deny",
                        "Action": ["s3:*"],
                        "Resource": [
                            format!("arn:aws:s3:::{}", scoped_bucket),
                            format!("arn:aws:s3:::{}/*", scoped_bucket)
                        ],
                        "Condition": { "StringEquals": { "s3:signatureversion": "AWS4-HMAC-SHA256" } }
                    }
                ]
            }),
        )
        .await?;
        admin_attach_policy_to_user(&admin_base_url, scoped_policy_name, scoped_user).await?;

        let scoped_auth = basic_auth_header_for(scoped_user, scoped_secret);
        let resp = client
            .request(reqwest::Method::from_bytes(b"PROPFIND").unwrap(), &base_url)
            .header("Authorization", &scoped_auth)
            .header("Depth", "1")
            .header("x-amz-content-sha256", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD")
            .send()
            .await?;
        assert_eq!(resp.status().as_u16(), 207, "bucket-scoped root PROPFIND should succeed");
        let root_listing = resp.text().await?;
        assert!(root_listing.contains(scoped_bucket), "the authorized bucket should be listed");
        assert!(!root_listing.contains(bucket_name), "an unauthorized bucket must not be listed");

        let resp = client
            .request(
                reqwest::Method::from_bytes(b"PROPFIND").unwrap(),
                format!("{}/{}", base_url, scoped_bucket),
            )
            .header("Authorization", &scoped_auth)
            .header("Depth", "1")
            .send()
            .await?;
        assert_eq!(resp.status().as_u16(), 207, "authorized bucket PROPFIND should succeed");
        assert!(resp.text().await?.contains(scoped_file), "the authorized object should be listed");

        let denied_user = "webdav-no-buckets-user";
        let denied_secret = "webdav-no-buckets-secret";
        admin_create_user(&admin_base_url, denied_user, denied_secret).await?;
        let resp = client
            .request(reqwest::Method::from_bytes(b"PROPFIND").unwrap(), &base_url)
            .header("Authorization", basic_auth_header_for(denied_user, denied_secret))
            .header("Depth", "1")
            .send()
            .await?;
        assert_eq!(
            resp.status().as_u16(),
            207,
            "PROPFIND keeps the root resource visible when the directory listing is forbidden"
        );
        let denied_body = resp.text().await?;
        assert!(!denied_body.contains(scoped_bucket), "a denied response must not leak the scoped bucket");
        assert!(!denied_body.contains(bucket_name), "a denied response must not leak the admin bucket");

        // Test GET (download file)
        info!("Testing WebDAV: GET (download file '{}')", filename);
        let resp = client
            .get(format!("{}/{}/{}", base_url, bucket_name, filename))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(resp.status().is_success(), "GET should succeed, got: {}", resp.status());
        let downloaded_content = resp.text().await?;
        assert_eq!(downloaded_content, file_content, "Downloaded content should match uploaded content");
        info!("PASS: GET file '{}' successful, content matches", filename);

        // Test PROPFIND on bucket (list objects)
        info!("Testing WebDAV: PROPFIND on bucket (list objects)");
        let resp = client
            .request(reqwest::Method::from_bytes(b"PROPFIND").unwrap(), format!("{}/{}", base_url, bucket_name))
            .header("Authorization", &auth_header)
            .header("Depth", "1")
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 207,
            "PROPFIND on bucket should succeed, got: {}",
            resp.status()
        );
        let body = resp.text().await?;
        assert!(body.contains(filename), "File should appear in PROPFIND response");
        info!("PASS: PROPFIND on bucket successful, file '{}' found", filename);

        // Test DELETE file
        info!("Testing WebDAV: DELETE file '{}'", filename);
        let resp = client
            .delete(format!("{}/{}/{}", base_url, bucket_name, filename))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 204,
            "DELETE file should succeed, got: {}",
            resp.status()
        );
        info!("PASS: DELETE file '{}' successful", filename);

        // Verify file is deleted
        info!("Testing WebDAV: Verify file is deleted");
        let resp = client
            .get(format!("{}/{}/{}", base_url, bucket_name, filename))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().as_u16() == 404,
            "GET deleted file should return 404, got: {}",
            resp.status()
        );
        info!("PASS: Verified file '{}' is deleted", filename);

        // Test MOVE (rename) file
        info!("Testing WebDAV: PUT file for MOVE test");
        let move_filename = "move-source.txt";
        let move_dest_filename = "move-dest.txt";
        let move_content = "File to be moved!";
        let resp = client
            .put(format!("{}/{}/{}", base_url, bucket_name, move_filename))
            .header("Authorization", &auth_header)
            .body(move_content)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "PUT for MOVE test should succeed, got: {}",
            resp.status()
        );
        info!("PASS: PUT file '{}' for MOVE test successful", move_filename);

        // Execute MOVE request
        info!("Testing WebDAV: MOVE file '{}' to '{}'", move_filename, move_dest_filename);
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MOVE").unwrap(),
                format!("{}/{}/{}", base_url, bucket_name, move_filename),
            )
            .header("Authorization", &auth_header)
            .header("Destination", format!("/{}/{}", bucket_name, move_dest_filename))
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 204 || resp.status().as_u16() == 201,
            "MOVE should succeed, got: {}",
            resp.status()
        );
        info!(
            "PASS: MOVE file '{}' to '{}' successful (HTTP {})",
            move_filename,
            move_dest_filename,
            resp.status()
        );

        // Verify source file is gone
        info!("Testing WebDAV: Verify source '{}' is deleted after MOVE", move_filename);
        let resp = client
            .get(format!("{}/{}/{}", base_url, bucket_name, move_filename))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().as_u16() == 404,
            "GET moved source should return 404, got: {}",
            resp.status()
        );
        info!("PASS: Source '{}' is deleted after MOVE", move_filename);

        // Verify destination file exists and content matches
        info!("Testing WebDAV: Verify destination '{}' has correct content", move_dest_filename);
        let resp = client
            .get(format!("{}/{}/{}", base_url, bucket_name, move_dest_filename))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success(),
            "GET destination after MOVE should succeed, got: {}",
            resp.status()
        );
        let moved_content = resp.text().await?;
        assert_eq!(moved_content, move_content, "Moved file content should match original");
        info!("PASS: Destination '{}' has correct content after MOVE", move_dest_filename);

        // Test directory creation and rename
        info!("Testing WebDAV: MKCOL directory");
        let dir_name = "test-directory";
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MKCOL").unwrap(),
                format!("{}/{}/{}", base_url, bucket_name, dir_name),
            )
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "MKCOL directory should succeed, got: {}",
            resp.status()
        );
        info!("PASS: MKCOL directory successful");

        // Upload file into directory
        let dir_filename = "dir-file.txt";
        let dir_file_content = "File inside test directory!";
        let resp = client
            .put(format!("{}/{}/{}/{}", base_url, bucket_name, dir_name, dir_filename))
            .header("Authorization", &auth_header)
            .body(dir_file_content)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "PUT file into directory should succeed, got: {}",
            resp.status()
        );
        info!("PASS: PUT file into directory successful");

        // Test PROPFIND on directory
        info!("Testing WebDAV: PROPFIND directory");
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"PROPFIND").unwrap(),
                format!("{}/{}/{}", base_url, bucket_name, dir_name),
            )
            .header("Authorization", &auth_header)
            .header("Depth", "1")
            .send()
            .await?;
        assert!(resp.status().is_success(), "PROPFIND directory should succeed, got: {}", resp.status());
        let propfind_body = resp.text().await?;
        assert!(propfind_body.contains(dir_filename), "PROPFIND should list file in directory");
        info!("PASS: PROPFIND directory successful, file listed correctly");

        // Current WebDAV support exposes collection listing via PROPFIND; GET on a collection is not implemented.
        info!("Testing WebDAV: GET directory listing fallback behavior");
        let resp = client
            .get(format!("{}/{}/{}", base_url, bucket_name, dir_name))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert_eq!(
            resp.status().as_u16(),
            405,
            "GET on a WebDAV collection should currently return 405, got: {}",
            resp.status()
        );
        info!("PASS: GET collection correctly returned 405; PROPFIND remains the listing path");

        // Rename directory
        info!("Testing WebDAV: MOVE directory");
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MOVE").unwrap(),
                format!("{}/{}/{}", base_url, bucket_name, dir_name),
            )
            .header("Authorization", &auth_header)
            .header("Destination", format!("/{}/renamed-dir", bucket_name))
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 204 || resp.status().as_u16() == 201,
            "MOVE directory should succeed, got: {}",
            resp.status()
        );
        info!("PASS: MOVE directory successful");

        // Verify source directory is gone
        info!("Testing WebDAV: Verify source directory is deleted after MOVE");
        let resp = client
            .get(format!("{}/{}/{}", base_url, bucket_name, dir_name))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().as_u16() == 404,
            "GET moved directory should return 404, got: {}",
            resp.status()
        );
        info!("PASS: Source directory is deleted after MOVE");

        // Verify renamed directory exists and file content matches
        info!("Testing WebDAV: Verify file in renamed directory");
        let resp = client
            .get(format!("{}/{}/renamed-dir/{}", base_url, bucket_name, dir_filename))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success(),
            "GET file in renamed directory should succeed, got: {}",
            resp.status()
        );
        let renamed_dir_content = resp.text().await?;
        assert_eq!(renamed_dir_content, dir_file_content, "File content in renamed directory should match");
        info!("PASS: File in renamed directory has correct content");

        // Test nested directory creation and rename
        info!("Testing WebDAV: MKCOL nested directory");
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MKCOL").unwrap(),
                format!("{}/{}/renamed-dir/nested-dir", base_url, bucket_name),
            )
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "MKCOL nested directory should succeed, got: {}",
            resp.status()
        );
        info!("PASS: MKCOL nested directory successful");

        // Upload file into nested directory
        let nested_file_content = "File in nested directory!";
        let resp = client
            .put(format!("{}/{}/renamed-dir/nested-dir/nested-file.txt", base_url, bucket_name))
            .header("Authorization", &auth_header)
            .body(nested_file_content)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "PUT file into nested directory should succeed, got: {}",
            resp.status()
        );

        // Rename nested directory
        info!("Testing WebDAV: MOVE nested directory");
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MOVE").unwrap(),
                format!("{}/{}/renamed-dir/nested-dir", base_url, bucket_name),
            )
            .header("Authorization", &auth_header)
            .header("Destination", format!("/{}/renamed-dir/new-nested-dir", bucket_name))
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 204 || resp.status().as_u16() == 201,
            "MOVE nested directory should succeed, got: {}",
            resp.status()
        );
        info!("PASS: MOVE nested directory successful");

        // Verify nested file after rename
        let resp = client
            .get(format!("{}/{}/renamed-dir/new-nested-dir/nested-file.txt", base_url, bucket_name))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success(),
            "GET file in renamed nested directory should succeed, got: {}",
            resp.status()
        );
        let nested_content = resp.text().await?;
        assert_eq!(
            nested_content, nested_file_content,
            "File content in renamed nested directory should match"
        );
        info!("PASS: File in renamed nested directory has correct content");

        check_move_metadata(&client, &s3_base_url, bucket_name).await?;
        check_move_overwrite(&client, &s3_base_url).await?;

        // Test directory MOVE authz failure does not create partial destination writes
        info!("Testing WebDAV: directory MOVE denied by missing DeleteObject must not create partial writes");
        let restricted_bucket = "webdav-authz-bucket";
        let restricted_dir = "restricted-src";
        let restricted_dst = "restricted-dst";
        let restricted_file = "locked.txt";
        let restricted_content = "must remain only at source";
        let restricted_user = "webdav-limited-user";
        let restricted_secret = "webdav-limited-secret";
        let restricted_policy_name = "webdav-move-no-delete";

        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MKCOL").unwrap(),
                format!("{}/{}", base_url, restricted_bucket),
            )
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "MKCOL restricted bucket should succeed, got: {}",
            resp.status()
        );

        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MKCOL").unwrap(),
                format!("{}/{}/{}", base_url, restricted_bucket, restricted_dir),
            )
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "MKCOL restricted directory should succeed, got: {}",
            resp.status()
        );

        let resp = client
            .put(format!("{}/{}/{}/{}", base_url, restricted_bucket, restricted_dir, restricted_file))
            .header("Authorization", &auth_header)
            .body(restricted_content)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "PUT restricted file should succeed, got: {}",
            resp.status()
        );

        admin_create_user(&admin_base_url, restricted_user, restricted_secret).await?;
        admin_add_canned_policy(
            &admin_base_url,
            restricted_policy_name,
            &serde_json::json!({
                "Version": "2012-10-17",
                "Statement": [
                    {
                        "Effect": "Allow",
                        "Action": ["s3:ListBucket"],
                        "Resource": [format!("arn:aws:s3:::{}", restricted_bucket)]
                    },
                    {
                        "Effect": "Allow",
                        "Action": ["s3:GetObject", "s3:PutObject"],
                        "Resource": [format!("arn:aws:s3:::{}/*", restricted_bucket)]
                    }
                ]
            }),
        )
        .await?;
        admin_attach_policy_to_user(&admin_base_url, restricted_policy_name, restricted_user).await?;

        let restricted_auth = basic_auth_header_for(restricted_user, restricted_secret);
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MOVE").unwrap(),
                format!("{}/{}/{}", base_url, restricted_bucket, restricted_dir),
            )
            .header("Authorization", &restricted_auth)
            .header("Destination", format!("/{}/{}", restricted_bucket, restricted_dst))
            .send()
            .await?;
        assert!(
            !resp.status().is_success(),
            "MOVE without DeleteObject permission should be rejected, got: {}",
            resp.status()
        );

        let resp = client
            .get(format!("{}/{}/{}/{}", base_url, restricted_bucket, restricted_dst, restricted_file))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert_eq!(
            resp.status().as_u16(),
            404,
            "Denied MOVE must not create destination object, got: {}",
            resp.status()
        );

        let resp = client
            .get(format!("{}/{}/{}/{}", base_url, restricted_bucket, restricted_dir, restricted_file))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success(),
            "Source object should remain after denied MOVE, got: {}",
            resp.status()
        );
        assert_eq!(resp.text().await?, restricted_content, "Denied MOVE must leave source content untouched");
        info!("PASS: denied directory MOVE left source intact and created no destination objects");

        // Test DELETE bucket
        info!("Testing WebDAV: DELETE bucket '{}'", bucket_name);
        let resp = client
            .delete(format!("{}/{}", base_url, bucket_name))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 204,
            "DELETE bucket should succeed, got: {}",
            resp.status()
        );
        info!("PASS: DELETE bucket '{}' successful", bucket_name);

        // Security regression (GHSA-3p3x-734c-h5vx): constant-time secret
        // comparison on the WebDAV password login path (fixed in
        // rustfs/rustfs#4403). A valid access key with a wrong secret must be
        // rejected via the `ct_eq` branch in `WebDavAuth::authenticate`, and an
        // unknown user must be rejected with the same status so the two are
        // indistinguishable. Behavior-only assertion (no timing checks).
        info!("Testing WebDAV (GHSA-3p3x): valid access key + wrong secret is rejected");
        let wrong_secret_resp = client
            .request(reqwest::Method::from_bytes(b"PROPFIND").unwrap(), &base_url)
            .header("Authorization", basic_auth_header_for(DEFAULT_ACCESS_KEY, "definitely-not-the-secret"))
            .send()
            .await?;
        let wrong_secret_status = wrong_secret_resp.status().as_u16();
        assert_eq!(
            wrong_secret_status, 401,
            "valid access key + wrong secret should return 401, got: {wrong_secret_status}"
        );
        info!("PASS: WebDAV wrong secret rejected with 401");

        info!("Testing WebDAV (GHSA-3p3x): unknown user is rejected");
        let unknown_user_resp = client
            .request(reqwest::Method::from_bytes(b"PROPFIND").unwrap(), &base_url)
            .header("Authorization", basic_auth_header_for("no-such-access-key", "definitely-not-the-secret"))
            .send()
            .await?;
        let unknown_user_status = unknown_user_resp.status().as_u16();
        assert_eq!(unknown_user_status, 401, "unknown user should return 401, got: {unknown_user_status}");
        assert_eq!(
            wrong_secret_status, unknown_user_status,
            "invalid-user and invalid-secret failures must be indistinguishable at the protocol layer"
        );
        info!("PASS: WebDAV authentication failure (GHSA-3p3x) test successful");

        propfind_lists_all_s3_pages(&client, &base_url, &s3_base_url).await?;
        info!("WebDAV core tests passed");
        Ok(())
    }
    .await;

    // Always cleanup server process
    let _ = server_process.kill().await;
    let _ = server_process.wait().await;

    result
}

#[tokio::test]
async fn test_webdav_core_operations_direct() -> Result<()> {
    test_webdav_core_operations().await
}

async fn propfind_lists_all_s3_pages(client: &Client, base_url: &str, s3_url: &str) -> Result<()> {
    use crate::common::build_test_s3_config;
    use aws_sdk_s3::primitives::ByteStream;
    use futures::{StreamExt, TryStreamExt, stream};
    use quick_xml::{Reader, events::Event};

    let config = build_test_s3_config(s3_url, DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY, None, "webdav");
    let s3 = aws_sdk_s3::Client::from_conf(config);
    let bucket = "webdav-pages";
    s3.create_bucket().bucket(bucket).send().await?;
    let put = |key: String| {
        s3.put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from_static(b"x"))
            .send()
    };
    stream::iter((0..999).map(|i| put(format!("logs/rec{i:04}"))))
        .buffer_unordered(16)
        .try_for_each(|_| async { Ok(()) })
        .await?;
    put("logs/sub/one".into()).await?;
    let list = || s3.list_objects_v2().bucket(bucket).prefix("logs/").delimiter("/");
    assert_eq!(list().send().await?.key_count(), Some(1000));
    put("logs/zz-new/leaf".into()).await?;
    put("logs/zzz".into()).await?;

    let first = list().send().await?;
    let second = list()
        .set_continuation_token(first.next_continuation_token().map(str::to_owned))
        .send()
        .await?;
    assert_eq!((first.key_count(), second.key_count()), (Some(1000), Some(2)));
    let path = format!("/{bucket}/logs/");
    let mut expected = vec![(path.clone(), true)];
    for page in [first, second] {
        for object in page.contents() {
            expected.push((format!("/{bucket}/{}", object.key().expect("S3 key")), false));
        }
        for dir in page.common_prefixes() {
            expected.push((format!("/{bucket}/{}", dir.prefix().expect("S3 prefix")), true));
        }
    }
    assert_eq!(expected.iter().filter(|(_, dir)| !dir).count(), 1000);
    expected.sort();
    expected.dedup();
    assert_eq!(expected.len(), 1003);

    for depth in ["0", "1"] {
        let response = client
            .request(Method::from_bytes(b"PROPFIND")?, format!("{base_url}{path}"))
            .header("Authorization", basic_auth_header())
            .header("Depth", depth)
            .send()
            .await?;
        assert_eq!(response.status(), reqwest::StatusCode::MULTI_STATUS);
        let body = response.text().await?;
        let mut reader = Reader::from_str(&body);
        let mut actual = Vec::new();
        let mut href = None;
        let mut collection = false;
        loop {
            match reader.read_event()? {
                Event::Start(tag) if tag.local_name().as_ref() == "href" => {
                    href = Some(reader.read_text(tag.name())?.to_string())
                }
                Event::Start(tag) | Event::Empty(tag) if tag.local_name().as_ref() == "collection" => collection = true,
                Event::End(tag) if tag.local_name().as_ref() == "response" => {
                    actual.push((href.take().expect("DAV response href"), collection));
                    collection = false;
                }
                Event::Eof => break,
                _ => {}
            }
        }
        actual.sort();
        if depth == "0" {
            assert_eq!(actual, [(path.clone(), true)]);
        } else {
            assert_eq!(actual.len(), expected.len());
            assert_eq!(actual, expected);
        }
    }
    Ok(())
}

#[tokio::test]
async fn test_webdav_content_type_directory_marker() -> Result<()> {
    let env = ProtocolTestEnvironment::new().map_err(|e| anyhow::anyhow!("{}", e))?;
    let (mut server_process, _) = start_webdav(&env, S3_TEST_ADDRESS, WEBDAV_ADDRESS, &[]).await?;

    let result = async {
        let client = create_client();
        let bucket_name = "webdav-content-type-bucket";
        let directory_name = "content-type-directory";
        let webdav_base_url = format!("http://{}", WEBDAV_ADDRESS);
        let mkcol_bucket = client
            .request(
                reqwest::Method::from_bytes(b"MKCOL").expect("MKCOL is a valid HTTP method"),
                format!("{}/{}", webdav_base_url, bucket_name),
            )
            .header("Authorization", basic_auth_header())
            .send()
            .await?;
        anyhow::ensure!(
            mkcol_bucket.status().is_success() || mkcol_bucket.status().as_u16() == 201,
            "MKCOL bucket should succeed, got: {}",
            mkcol_bucket.status()
        );

        let mkcol_directory = client
            .request(
                reqwest::Method::from_bytes(b"MKCOL").expect("MKCOL is a valid HTTP method"),
                format!("{}/{}/{}", webdav_base_url, bucket_name, directory_name),
            )
            .header("Authorization", basic_auth_header())
            .send()
            .await?;
        anyhow::ensure!(
            mkcol_directory.status().is_success() || mkcol_directory.status().as_u16() == 201,
            "MKCOL directory should succeed, got: {}",
            mkcol_directory.status()
        );

        let head_url = format!("http://{S3_TEST_ADDRESS}/{bucket_name}/{directory_name}/");
        let head = signed_s3_request(http::Method::HEAD, &head_url, None, None, DEFAULT_ACCESS_KEY, DEFAULT_SECRET_KEY)
            .await
            .map_err(|error| anyhow::anyhow!("{error}"))?;
        anyhow::ensure!(head.status().is_success(), "HEAD directory marker should succeed, got: {}", head.status());
        let content_type = head
            .headers()
            .get("content-type")
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default();
        anyhow::ensure!(
            content_type == "application/x-directory",
            "WebDAV directory marker must preserve its content type, got: {content_type}"
        );
        Ok(())
    }
    .await;

    let _ = server_process.kill().await;
    let _ = server_process.wait().await;
    result
}

/// Extract the numeric value of the first occurrence of a DAV property in a
/// PROPFIND multistatus body. Namespace-prefix agnostic; a self-closing
/// (unreported) property yields None.
fn quota_prop_value(body: &str, prop: &str) -> Option<u64> {
    let prop_start = body.find(prop)?;
    let after_name = &body[prop_start + prop.len()..];
    let value_start = after_name.find('>')? + 1;
    let value_end = after_name[value_start..].find('<')? + value_start;
    after_name[value_start..value_end].trim().parse().ok()
}

/// PROPFIND `/` at Depth 0 requesting the two quota properties, returning
/// (quota-available-bytes, quota-used-bytes).
async fn propfind_root_quota(client: &Client, base_url: &str, auth_header: &str) -> Result<(u64, u64)> {
    let body = r#"<?xml version="1.0" encoding="utf-8"?>
<D:propfind xmlns:D="DAV:"><D:prop><D:quota-available-bytes/><D:quota-used-bytes/></D:prop></D:propfind>"#;
    let resp = client
        .request(
            reqwest::Method::from_bytes(b"PROPFIND").expect("PROPFIND is a valid HTTP method"),
            base_url,
        )
        .header("Authorization", auth_header)
        .header("Depth", "0")
        .header("Content-Type", "application/xml")
        .body(body)
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await?;
    anyhow::ensure!(status.as_u16() == 207, "PROPFIND / should return 207, got: {status} body: {text}");
    let available = quota_prop_value(&text, "quota-available-bytes")
        .ok_or_else(|| anyhow::anyhow!("quota-available-bytes missing from PROPFIND response: {text}"))?;
    let used = quota_prop_value(&text, "quota-used-bytes")
        .ok_or_else(|| anyhow::anyhow!("quota-used-bytes missing from PROPFIND response: {text}"))?;
    Ok((available, used))
}

/// Set a HARD bucket quota, retrying while the admin API reports the quota
/// subsystem as not yet ready (503), mirroring quota_test.rs readiness.
async fn set_bucket_quota_with_retry(admin_base_url: &str, bucket: &str, quota_bytes: u64) -> Result<()> {
    let quota_path = format!("/rustfs/admin/v3/quota/{bucket}");
    let quota_config = serde_json::json!({
        "quota": quota_bytes,
        "quota_type": "HARD"
    })
    .to_string();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (status, response) = admin_request(
            admin_base_url,
            Method::PUT,
            &quota_path,
            Some(quota_config.clone()),
            DEFAULT_ACCESS_KEY,
            DEFAULT_SECRET_KEY,
        )
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
        if status.is_success() {
            return Ok(());
        }
        if status != http::StatusCode::SERVICE_UNAVAILABLE {
            anyhow::bail!("failed to set quota for {bucket}: {status} {response}");
        }
        if Instant::now() >= deadline {
            anyhow::bail!("quota readiness did not converge for {bucket} within 30 seconds");
        }
        sleep(Duration::from_secs(1)).await;
    }
}

/// Test WebDAV: PROPFIND quota properties (quota-available-bytes /
/// quota-used-bytes).
///
/// dav-server queries quota once per PROPFIND without a path argument, so the
/// reported pair is session-scoped:
///
/// - Phase A: a visible bucket without quota (or no buckets at all) falls back
///   to the cluster's usable physical capacity, the console dashboard numbers.
/// - Phase B: once every visible bucket carries a HARD quota, the pair is the
///   summed cached bucket usage against the summed quota limits.
pub async fn test_webdav_quota_reporting() -> Result<()> {
    // Dedicated ports: the core WebDAV test owns 9010/9080.
    const QUOTA_S3_ADDRESS: &str = "127.0.0.1:9011";
    const QUOTA_WEBDAV_ADDRESS: &str = "127.0.0.1:9081";
    const QUOTA_LIMIT: u64 = 1_073_741_824; // 1 GiB
    const OBJECT_CONTENT: &[u8] = b"Hello, WebDAV!";

    let env = ProtocolTestEnvironment::new().map_err(|e| anyhow::anyhow!("{}", e))?;
    info!("Starting WebDAV server on {}", QUOTA_WEBDAV_ADDRESS);
    // Quota reporting reads the scanner cache. Keep its fast cycle for the uploaded object.
    let (mut server_process, admin_base_url) =
        start_webdav(&env, QUOTA_S3_ADDRESS, QUOTA_WEBDAV_ADDRESS, FAST_DATA_USAGE_SCANNER_ENV).await?;

    let result = async {
        let client = create_client();
        let auth_header = basic_auth_header();
        let base_url = format!("http://{QUOTA_WEBDAV_ADDRESS}");

        // Phase A: physical-capacity fallback (a visible bucket has no quota)
        info!("Testing WebDAV quota: fallback to physical capacity without bucket quotas");
        let phase_a_bucket = "quota-fallback-probe";
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MKCOL").expect("MKCOL is a valid HTTP method"),
                format!("{base_url}/{phase_a_bucket}"),
            )
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success(),
            "MKCOL '{phase_a_bucket}' should succeed, got: {}",
            resp.status()
        );

        // Storage info may briefly report zero capacity right after startup
        // (disks still initializing), which omits the quota properties; poll
        // until they appear.
        let phase_a_deadline = Instant::now() + Duration::from_secs(30);
        let (available, _used) = loop {
            match propfind_root_quota(&client, &base_url, &auth_header).await {
                Ok(quota) => break quota,
                Err(e) if Instant::now() < phase_a_deadline => {
                    info!("quota properties not reported yet, retrying: {e}");
                    sleep(Duration::from_secs(1)).await;
                }
                Err(e) => return Err(e),
            }
        };
        assert!(
            available > 0,
            "physical-capacity fallback should report positive quota-available-bytes, got: {available}"
        );
        info!("PASS: quota fallback reports physical capacity (available={available})");

        let resp = client
            .delete(format!("{base_url}/{phase_a_bucket}"))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 204,
            "DELETE bucket '{phase_a_bucket}' should succeed, got: {}",
            resp.status()
        );

        // Phase B: every visible bucket has a HARD quota -> summed usage/quota
        info!("Testing WebDAV quota: summed bucket quota reporting");
        let bucket = "quota-probe";
        let object = "hello.txt";
        let resp = client
            .request(
                reqwest::Method::from_bytes(b"MKCOL").expect("MKCOL is a valid HTTP method"),
                format!("{base_url}/{bucket}"),
            )
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(resp.status().is_success(), "MKCOL '{bucket}' should succeed, got: {}", resp.status());

        let resp = client
            .put(format!("{base_url}/{bucket}/{object}"))
            .header("Authorization", &auth_header)
            .body(OBJECT_CONTENT)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 201,
            "PUT '{bucket}/{object}' should succeed, got: {}",
            resp.status()
        );

        set_bucket_quota_with_retry(&admin_base_url, bucket, QUOTA_LIMIT).await?;

        // The usage cache trails the scanner; poll PROPFIND until the uploaded
        // object is reflected (before convergence the missing usage counts as 0).
        let expected_used = OBJECT_CONTENT.len() as u64;
        let deadline = Instant::now() + Duration::from_secs(60);
        let (available, used) = loop {
            let (available, used) = propfind_root_quota(&client, &base_url, &auth_header).await?;
            if used == expected_used {
                break (available, used);
            }
            if Instant::now() >= deadline {
                anyhow::bail!(
                    "quota-used-bytes did not converge to {expected_used} within 60 seconds (last: used={used} available={available})"
                );
            }
            sleep(Duration::from_secs(2)).await;
        };
        assert_eq!(
            available,
            QUOTA_LIMIT - expected_used,
            "quota-available-bytes should be the remaining quota"
        );
        info!("PASS: summed quota reporting converged (used={used}, available={available})");

        // Cleanup
        let resp = client
            .delete(format!("{base_url}/{bucket}/{object}"))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 204,
            "DELETE '{bucket}/{object}' should succeed, got: {}",
            resp.status()
        );
        let resp = client
            .delete(format!("{base_url}/{bucket}"))
            .header("Authorization", &auth_header)
            .send()
            .await?;
        assert!(
            resp.status().is_success() || resp.status().as_u16() == 204,
            "DELETE bucket '{bucket}' should succeed, got: {}",
            resp.status()
        );

        info!("WebDAV quota reporting tests passed");
        Ok(())
    }
    .await;

    // Always cleanup server process
    let _ = server_process.kill().await;
    let _ = server_process.wait().await;

    result
}

#[tokio::test]
async fn test_webdav_quota_reporting_direct() -> Result<()> {
    test_webdav_quota_reporting().await
}
