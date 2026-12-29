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

use super::{
    Duration, RustFSServerBuilder, StatusCode, common, find_available_port, s3_client, sha256_hex, signed_admin_request,
};
use aws_sdk_s3::error::ProvideErrorMetadata;
use base64_simd::URL_SAFE_NO_PAD;
use ed25519_dalek::{Signer, SigningKey};
use reqwest::{Client, Method};
use rustfs::embedded::RustFSServer;
use serde_json::{Value, json};
use uuid::Uuid;

fn grant(signer: &SigningKey, deployment: &str, organization: Uuid, expires: i64) -> Vec<u8> {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    let header = json!({
        "alg": "EdDSA",
        "typ": "rustfs-service-credential+jwt",
        "kid": sha256_hex(signer.verifying_key().as_bytes()),
    });
    let claims = json!({
        "iss": "https://connect.rustfs.com", "aud": "rustfs.support", "sub": organization,
        "jti": Uuid::now_v7(), "iat": now, "nbf": now, "exp": expires,
        "deploymentId": deployment, "planCode": "support-plus",
    });
    let encode = |value: Value| URL_SAFE_NO_PAD.encode_to_string(value.to_string().as_bytes());
    let payload = format!("{}.{}", encode(header), encode(claims));
    let signature = URL_SAFE_NO_PAD.encode_to_string(signer.sign(payload.as_bytes()).to_bytes());
    format!("{payload}.{signature}").into_bytes()
}

async fn call(client: &Client, server: &RustFSServer, body: Option<&[u8]>, expected: StatusCode) -> Value {
    let endpoint = server.management_endpoint().expect("Admin API v5 management listener");
    let (method, path, payload) = match body {
        Some(grant) => (
            Method::POST,
            "/rustfs/admin/v5/serverLicense:import",
            json!({"license": std::str::from_utf8(grant).expect("license JWT")}).to_string(),
        ),
        None => (Method::GET, "/rustfs/admin/v5/serverLicense", String::new()),
    };
    let response = signed_admin_request(
        client,
        &endpoint,
        method,
        path,
        server.access_key(),
        server.secret_key(),
        payload.as_bytes(),
    )
    .header("content-type", "application/json")
    .send()
    .await
    .expect("send signed license request");
    assert_eq!(response.status(), expected);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(response.headers()["content-type"], "application/json");
    let value: Value = response.json().await.expect("v5 response");
    if expected.is_success() {
        assert_eq!(value["name"], "serverLicense");
    } else {
        assert_eq!(value["error"]["code"], expected.as_u16());
    }
    value
}

async fn assert_license_methods(client: &Client, server: &RustFSServer, writable: bool) {
    let capabilities: Value = signed_admin_request(
        client,
        &server.management_endpoint().expect("v5 endpoint"),
        Method::GET,
        "/rustfs/admin/v5/apiCapabilities",
        server.access_key(),
        server.secret_key(),
        b"",
    )
    .send()
    .await
    .expect("send capabilities request")
    .error_for_status()
    .expect("read capabilities")
    .json()
    .await
    .expect("capability response");
    let methods = capabilities["methods"].as_array().expect("advertised methods");
    assert!(methods.iter().any(|method| method == "GetServerLicense"));
    assert_eq!(methods.iter().any(|method| method == "ImportServerLicense"), writable);
}

async fn data_access(server: &RustFSServer) {
    let client = s3_client(&server.endpoint(), server.access_key(), server.secret_key());
    let result = client.list_buckets().send().await;
    if cfg!(feature = "license") {
        let error = result.expect_err("proof of support must never authorize an enterprise release");
        assert_eq!(error.as_service_error().and_then(|e| e.code()), Some("AccessDenied"));
    } else {
        result.expect("S3 must remain usable");
    }
}

async fn second_server(volume: &str) -> RustFSServer {
    RustFSServerBuilder::new()
        .address(format!("127.0.0.1:{}", find_available_port().expect("server B port")))
        .management_address(format!("127.0.0.1:{}", find_available_port().expect("management port")))
        .access_key("license-user-b")
        .secret_key("license-test-secret-b")
        .volume(volume)
        .build()
        .await
        .expect("start B")
}

#[test]
fn service_credential_is_local_to_its_embedded_server_and_survives_restart() {
    common::run_embedded_test(|| async {
        let signer = SigningKey::from_bytes(&rand::random());
        let key = URL_SAFE_NO_PAD.encode_to_string(signer.verifying_key().as_bytes());
        temp_env::async_with_vars([(rustfs_config::ENV_RUSTFS_SERVER_LICENSE_PUBLIC_KEY, Some(key))], async {
            let client = Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(15))
                .build()
                .expect("HTTP client");
            let volume = tempfile::tempdir().expect("B data");
            let directory = volume.path().to_str().expect("volume path");
            let a = RustFSServerBuilder::new()
                .address(format!("127.0.0.1:{}", find_available_port().expect("server A port")))
                .management_address(format!("127.0.0.1:{}", find_available_port().expect("management A port")))
                .access_key("license-user-a")
                .secret_key("license-test-secret-a")
                .build()
                .await
                .expect("start A");
            let b = second_server(directory).await;
            let first = call(&client, &a, None, StatusCode::OK).await;
            let second = call(&client, &b, None, StatusCode::OK).await;
            assert_ne!(first["deploymentId"], second["deploymentId"]);
            let expires = time::OffsetDateTime::now_utc().unix_timestamp() + 3600;
            let organization = Uuid::now_v7();
            let grant_b = grant(&signer, second["deploymentId"].as_str().expect("B ID"), organization, expires);
            if option_env!("RUSTFS_SERVER_LICENSE_PUBLIC_KEY").is_some() {
                assert_ne!(second["keyId"], sha256_hex(signer.verifying_key().as_bytes()));
                let rejected = if second["status"] == "UNCONFIGURED" {
                    StatusCode::SERVICE_UNAVAILABLE
                } else {
                    StatusCode::BAD_REQUEST
                };
                call(&client, &b, Some(&grant_b), rejected).await;
            } else {
                assert_eq!(first["status"], "MISSING");
                assert_eq!(second["status"], "MISSING");
                data_access(&a).await;
                data_access(&b).await;
                call(&client, &a, Some(&grant_b), StatusCode::BAD_REQUEST).await;
                let installed = call(&client, &b, Some(&grant_b), StatusCode::OK).await;
                assert_eq!(installed["status"], "ACTIVE");
                assert_eq!(installed["planCode"], "support-plus");
                assert!(installed["startsAt"].is_string());
                data_access(&a).await;
                assert_eq!(call(&client, &a, None, StatusCode::OK).await, first);
                data_access(&b).await;
                call(&client, &b, Some(b"truncated"), StatusCode::BAD_REQUEST).await;
                data_access(&b).await;
                let grant_a = grant(&signer, first["deploymentId"].as_str().expect("A ID"), organization, expires);
                call(&client, &a, Some(&grant_a), StatusCode::OK).await;
                data_access(&a).await;
                data_access(&b).await;
                b.shutdown().await;
                let restarted = second_server(directory).await;
                // Restart and inspection must leave the same data-plane decision in place.
                data_access(&restarted).await;
                assert_eq!(call(&client, &restarted, None, StatusCode::OK).await, installed);
                assert_license_methods(&client, &restarted, true).await;
                restarted.shutdown().await;
                let renewal = grant(&signer, second["deploymentId"].as_str().expect("B ID"), organization, expires + 3600);
                temp_env::async_with_vars([("RUSTFS_LOCK_ENABLED", Some("false"))], async {
                    let read_only = second_server(directory).await;
                    call(&client, &read_only, Some(&renewal), StatusCode::SERVICE_UNAVAILABLE).await;
                    assert_license_methods(&client, &read_only, false).await;
                    assert_eq!(call(&client, &read_only, None, StatusCode::OK).await, installed);
                    data_access(&read_only).await;
                    read_only.shutdown().await;
                })
                .await;
                data_access(&a).await;
                a.shutdown().await;
                return;
            }
            b.shutdown().await;
            a.shutdown().await;
        })
        .await;
    });
}
