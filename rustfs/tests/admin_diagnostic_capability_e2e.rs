// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

#![recursion_limit = "256"]

use bytes::Bytes;
use chrono::Utc;
use futures::stream;
use hmac::{Hmac, KeyInit, Mac};
use reqwest::{Client, Method, Response};
use rustfs::embedded::{RustFSServerBuilder, find_available_port};
use sha2::{Digest, Sha256};
use std::{fmt::Write as _, time::Duration};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

type HmacSha256 = Hmac<Sha256>;

const DEVNULL_PATH: &str = "/rustfs/admin/v3/speedtest/client/devnull";
const MINIO_DEVNULL_PATH: &str = "/minio/admin/v3/speedtest/client/devnull";

fn hex(bytes: impl AsRef<[u8]>) -> String {
    bytes.as_ref().iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex(Sha256::digest(bytes))
}

fn hmac(key: &[u8], value: &str) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts arbitrary key lengths");
    mac.update(value.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

fn signed_admin_request(
    client: &Client,
    endpoint: &str,
    method: Method,
    path: &str,
    access_key: &str,
    secret_key: &str,
    payload_hash: &str,
) -> reqwest::RequestBuilder {
    let host = endpoint
        .strip_prefix("http://")
        .or_else(|| endpoint.strip_prefix("https://"))
        .expect("embedded endpoint scheme");
    let now = Utc::now();
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date = now.format("%Y%m%d").to_string();
    let canonical_headers = format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
    let signed_headers = "host;x-amz-content-sha256;x-amz-date";
    let canonical_request = format!("{}\n{path}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}", method.as_str());
    let scope = format!("{date}/us-east-1/s3/aws4_request");
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}", sha256_hex(canonical_request.as_bytes()));
    let date_key = hmac(format!("AWS4{secret_key}").as_bytes(), &date);
    let region_key = hmac(&date_key, "us-east-1");
    let service_key = hmac(&region_key, "s3");
    let signing_key = hmac(&service_key, "aws4_request");
    let signature = hex(hmac(&signing_key, &string_to_sign));
    let authorization =
        format!("AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}");

    client
        .request(method, format!("{endpoint}{path}"))
        .header("host", host)
        .header("x-amz-content-sha256", payload_hash)
        .header("x-amz-date", amz_date)
        .header("authorization", authorization)
}

async fn signed_bytes_request(
    client: &Client,
    endpoint: &str,
    method: Method,
    path: &str,
    access_key: &str,
    secret_key: &str,
    body: &'static [u8],
) -> Response {
    signed_admin_request(client, endpoint, method, path, access_key, secret_key, &sha256_hex(body))
        .body(body)
        .send()
        .await
        .expect("signed admin request")
}

async fn wait_for_ready(client: &Client, endpoint: &str) {
    let ready_url = format!("{endpoint}/health/ready");
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(response) = client.get(&ready_url).send().await
                && response.status().is_success()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("embedded server should become ready");
}

#[tokio::test]
async fn diagnostic_handlers_enforce_advertised_runtime_contract() {
    let s3_port = match find_available_port() {
        Ok(port) => port,
        Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
        Err(err) => panic!("find free port: {err}"),
    };
    let management_port = loop {
        let port = find_available_port().expect("find free management port");
        if port != s3_port {
            break port;
        }
    };
    let server = RustFSServerBuilder::new()
        .address(format!("127.0.0.1:{s3_port}"))
        .management_address(format!("127.0.0.1:{management_port}"))
        .access_key("diagnostic-e2e-access")
        .secret_key("diagnostic-e2e-secret")
        .build()
        .await
        .expect("start embedded server");
    let s3_endpoint = server.endpoint();
    let endpoint = server.management_endpoint().expect("embedded management endpoint");
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .expect("HTTP client");
    wait_for_ready(&client, &s3_endpoint).await;
    wait_for_ready(&client, &endpoint).await;

    for path in [DEVNULL_PATH, MINIO_DEVNULL_PATH] {
        let wrong_listener = signed_bytes_request(
            &client,
            &s3_endpoint,
            Method::POST,
            path,
            server.access_key(),
            server.secret_key(),
            b"bounded",
        )
        .await;
        assert_eq!(wrong_listener.status(), reqwest::StatusCode::NOT_FOUND, "data listener: {path}");
        assert!(!wrong_listener.headers().contains_key(reqwest::header::LOCATION));
    }

    let response = signed_bytes_request(
        &client,
        &endpoint,
        Method::POST,
        DEVNULL_PATH,
        server.access_key(),
        server.secret_key(),
        b"bounded",
    )
    .await;
    assert!(response.status().is_success());
    let value: serde_json::Value = response.json().await.expect("client devnull JSON");
    assert_eq!(value["kind"], "client-devnull");
    assert_eq!(value["measured"], true);
    assert_eq!(value["rx_bytes"], 7);

    // Exercise the largest declared body allowed by the legacy claimed-route profile.
    let payload = Bytes::from(vec![b'x'; 1024 * 1024]);
    let size = payload.len();
    let response = signed_admin_request(
        &client,
        &endpoint,
        Method::POST,
        MINIO_DEVNULL_PATH,
        server.access_key(),
        server.secret_key(),
        &sha256_hex(&payload),
    )
    .body(payload)
    .send()
    .await
    .expect("signed streaming upload through the MinIO alias");
    let status = response.status();
    let body = response.text().await.expect("streaming response");
    assert!(status.is_success(), "unexpected upload status {status}: {body}");
    let value: serde_json::Value = serde_json::from_str(&body).expect("streaming upload JSON");
    assert_eq!(value["rx_bytes"], size);

    let anonymous = client
        .post(format!("{endpoint}/rustfs/admin/v3/speedtest/client/devnull"))
        .header("content-length", 1)
        .body(reqwest::Body::wrap_stream(stream::pending::<Result<Bytes, std::io::Error>>()))
        .send()
        .await
        .expect("anonymous upload must be rejected before reading the body");
    assert_eq!(anonymous.status(), reqwest::StatusCode::FORBIDDEN);

    let bad_digest = signed_admin_request(
        &client,
        &endpoint,
        Method::POST,
        "/rustfs/admin/v3/speedtest/client/devnull",
        server.access_key(),
        server.secret_key(),
        &sha256_hex(b"y"),
    )
    .body("x")
    .send()
    .await
    .expect("mismatched body must receive a response");
    assert_eq!(bad_digest.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(
        bad_digest
            .text()
            .await
            .expect("digest error body")
            .contains("XAmzContentSHA256Mismatch")
    );

    let oversized = signed_admin_request(
        &client,
        &endpoint,
        Method::POST,
        DEVNULL_PATH,
        server.access_key(),
        server.secret_key(),
        &sha256_hex(b""),
    )
    .header("content-length", 1024_u64 * 1024 * 1024 + 1)
    .body(reqwest::Body::wrap_stream(stream::pending::<Result<Bytes, std::io::Error>>()))
    .send()
    .await
    .expect("oversized request must receive an early response");
    assert_eq!(oversized.status(), reqwest::StatusCode::BAD_REQUEST);
    assert!(
        oversized
            .text()
            .await
            .expect("oversized error body")
            .contains("EntityTooLarge")
    );

    let request = signed_admin_request(
        &client,
        &endpoint,
        Method::POST,
        DEVNULL_PATH,
        server.access_key(),
        server.secret_key(),
        &sha256_hex(b"xy"),
    )
    .build()
    .expect("signed stalled upload headers");
    let mut head = format!("POST {DEVNULL_PATH} HTTP/1.1\r\nContent-Length: 2\r\nExpect: 100-continue\r\n");
    for (name, value) in request.headers() {
        write!(head, "{name}: {}\r\n", value.to_str().expect("ASCII signing header")).expect("write request head");
    }
    head.push_str("\r\n");

    let stalled = tokio::time::timeout(Duration::from_secs(10), async {
        let mut stalled = Vec::with_capacity(4);
        for _ in 0..4 {
            let socket = TcpStream::connect(("127.0.0.1", management_port))
                .await
                .expect("connect stalled upload");
            let mut socket = BufReader::new(socket);
            socket.write_all(head.as_bytes()).await.expect("send stalled upload headers");
            // HTTP/1.1 sends Continue when the server polls the body. The streamed handler
            // acquires a permit before that poll, so the probe cannot take a slot mid-setup.
            let mut status = String::new();
            socket.read_line(&mut status).await.expect("read stalled upload status");
            assert_eq!(status, "HTTP/1.1 100 Continue\r\n");
            socket.write_all(b"x").await.expect("send partial upload body");
            stalled.push(socket);
        }
        stalled
    })
    .await
    .expect("stalled requests must begin reading their bodies");

    let probe = signed_bytes_request(
        &client,
        &endpoint,
        Method::POST,
        DEVNULL_PATH,
        server.access_key(),
        server.secret_key(),
        b"x",
    )
    .await;
    assert_eq!(probe.status(), reqwest::StatusCode::SERVICE_UNAVAILABLE);
    assert!(probe.text().await.expect("admission probe body").contains("SlowDown"));
    drop(stalled);

    let netperf = signed_bytes_request(
        &client,
        &endpoint,
        Method::POST,
        "/rustfs/admin/v3/site-replication/netperf",
        server.access_key(),
        server.secret_key(),
        b"",
    )
    .await;
    assert!(netperf.status().is_success());
    let gob = netperf.bytes().await.expect("site netperf gob");
    assert!(
        gob.windows(b"site-replication netperf is unsupported because RustFS does not perform peer traffic".len())
            .any(|window| window == b"site-replication netperf is unsupported because RustFS does not perform peer traffic")
    );

    server.shutdown().await;
}
