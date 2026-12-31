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

#![allow(dead_code)]
#![allow(clippy::upper_case_acronyms)]

//! KMS-specific utilities for end-to-end tests
//!
//! This module provides KMS-specific functionality including:
//! - Vault server management and configuration
//! - KMS backend configuration (Local and Vault)
//! - SSE encryption testing utilities

use crate::common::{RustFSTestEnvironment, admin_ok, admin_request, init_logging as common_init_logging, local_http_client};
use aws_sdk_s3::Client;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::ServerSideEncryption;
use base64_simd::STANDARD as BASE64;
use jiff::Timestamp;
use md5::{Digest as Md5Digest, Md5};
use serde_json;
use std::process::{Child, Command};
use std::time::Duration;
use tokio::fs;
use tokio::time::sleep;
use tracing::{debug, error, info, warn};

// KMS-specific constants
pub const TEST_BUCKET: &str = "kms-test-bucket";

// Vault constants
pub const VAULT_TRANSIT_PATH: &str = "transit";
pub const VAULT_KEY_NAME: &str = "rustfs-master-key";
pub const ENV_TEST_VAULT_BIN: &str = "RUSTFS_TEST_VAULT_BIN";
pub const SSE_C_KEY_MISMATCH_MESSAGE: &str =
    "The provided encryption parameters did not match the ones used originally to encrypt the object.";
pub const SSE_C_MISSING_PARAMETERS_MESSAGE: &str = "The object was stored using a form of Server Side Encryption. The correct parameters must be provided to retrieve the object.";

/// Initialize tracing for KMS tests with KMS-specific log levels
pub fn init_logging() {
    common_init_logging();
    // Additional KMS-specific logging configuration can be added here if needed
}

pub fn sse_customer_key_md5_base64(key: &str) -> String {
    let mut hasher = Md5::new();
    hasher.update(key.as_bytes());
    BASE64.encode_to_string(hasher.finalize())
}

pub fn assert_s3_error<T, E>(result: Result<T, SdkError<E>>, status: u16, code: &str, message: &str, context: &str)
where
    T: std::fmt::Debug,
    E: ProvideErrorMetadata + std::fmt::Debug,
{
    let error = result.expect_err(context);
    assert_eq!(
        error.raw_response().map(|response| response.status().as_u16()),
        Some(status),
        "{context}: unexpected HTTP status: {error:?}"
    );
    let service_error = error
        .as_service_error()
        .expect("request failure should retain an S3 service error");
    assert_eq!(service_error.code(), Some(code), "{context}: unexpected error code: {error:?}");
    assert_eq!(service_error.message(), Some(message), "{context}: unexpected error message: {error:?}");
}

pub async fn kms_admin_request(
    base_url: &str,
    method: http::Method,
    path_and_query: &str,
    body: Option<&str>,
    access_key: &str,
    secret_key: &str,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let (status, response) =
        admin_request(base_url, method.clone(), path_and_query, body.map(str::to_owned), access_key, secret_key).await?;
    if !status.is_success() {
        return Err(format!("{method} {path_and_query} failed with {status}: {response}").into());
    }
    Ok(response)
}

pub(super) async fn key_etag(env: &RustFSTestEnvironment, key: &str) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let body = admin_ok(env, http::Method::GET, &format!("/rustfs/admin/v5/kmsKeys/{key}"), None).await?;
    let resource: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(resource["name"], format!("kmsKeys/{key}"));
    Ok(resource["etag"]
        .as_str()
        .filter(|value| !value.is_empty())
        .ok_or("missing key etag")?
        .to_owned())
}

pub(super) async fn clear_cache(env: &RustFSTestEnvironment) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    admin_ok(env, http::Method::POST, "/rustfs/admin/v5/kms:clearCache", Some("{}".into())).await?;
    Ok(())
}

async fn service_change(
    env: &RustFSTestEnvironment,
    action: &str,
    configuration: Option<&str>,
    expected: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut body = serde_json::json!({"requestId":uuid::Uuid::new_v4().to_string()});
    // Only a forced restart takes a revision. A normal start rejects one.
    if action != "start" {
        let current = admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kms", None).await?;
        let current: serde_json::Value = serde_json::from_str(&current)?;
        body["etag"] = serde_json::json!(
            current["etag"]
                .as_str()
                .filter(|v| !v.is_empty())
                .ok_or("KMS revision is missing")?
        );
    }
    if let Some(config) = configuration {
        body["configuration"] = serde_json::from_str(config)?;
    }
    let result = admin_ok(env, http::Method::POST, &format!("/rustfs/admin/v5/kms:{action}"), Some(body.to_string())).await?;
    let result: serde_json::Value = serde_json::from_str(&result)?;
    if result["name"] != "kms" || result["state"] != expected {
        return Err(format!("KMS {action} did not publish {expected}").into());
    }
    Ok(())
}

pub async fn configure_kms(
    env: &RustFSTestEnvironment,
    config_json: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    service_change(env, "configure", Some(config_json), "CONFIGURED").await
}

pub async fn start_kms(env: &RustFSTestEnvironment) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    service_change(env, "start", None, "RUNNING").await
}

pub async fn stop_kms(env: &RustFSTestEnvironment) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    service_change(env, "stop", None, "CONFIGURED").await
}

pub async fn get_kms_status(env: &RustFSTestEnvironment) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kms/status", None).await
}

/// Poll the KMS status endpoint until the backend reports ready or the timeout
/// expires.  Replaces hard-coded `sleep(Duration::from_secs(3))` startup waits
/// with an active readiness probe so tests start as soon as KMS is usable
/// (typically < 1 s) instead of always waiting the full 3 s.
///
/// Uses exponential back-off starting at 200 ms (doubling each attempt, capped
/// at 1 s) up to a total wall-clock budget of 5 s.
pub async fn wait_for_kms_ready(env: &RustFSTestEnvironment) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    wait_for_kms_ready_with_timeout(env, Duration::from_secs(5)).await
}

async fn wait_for_kms_ready_with_timeout(
    env: &RustFSTestEnvironment,
    total_deadline: Duration,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let start = tokio::time::Instant::now();
    let deadline = start + total_deadline;
    let mut backoff = Duration::from_millis(200);
    let max_backoff = Duration::from_secs(1);

    loop {
        match tokio::time::timeout_at(deadline, get_kms_status(env)).await {
            Ok(Ok(status)) => {
                let backend_status = serde_json::from_str::<serde_json::Value>(&status)
                    .ok()
                    .and_then(|value| value.get("backendStatus")?.as_str().map(str::to_owned));
                if backend_status.as_deref() == Some("healthy") {
                    info!("KMS is ready (status: {})", status);
                    return Ok(());
                }
                warn!(
                    backend_status = backend_status.as_deref().unwrap_or("missing"),
                    elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX),
                    "KMS not ready yet, retrying…"
                );
            }
            Ok(Err(e)) => {
                let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
                warn!(error = %e, elapsed_ms, "KMS not ready yet, retrying…");
            }
            Err(_) => return Err(format!("KMS failed to become ready within {} ms", total_deadline.as_millis()).into()),
        }

        let now = tokio::time::Instant::now();
        if now >= deadline {
            return Err(format!("KMS failed to become ready within {} ms", total_deadline.as_millis()).into());
        }
        sleep((now + backoff).min(deadline) - now).await;
        backoff = (backoff * 2).min(max_backoff);
    }
}

/// Create a default KMS key for testing and return the created key ID
pub async fn create_default_key(env: &RustFSTestEnvironment) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    create_key(env, "Default key for e2e testing", None).await
}

pub async fn create_key(
    env: &RustFSTestEnvironment,
    description: &str,
    tags: Option<serde_json::Value>,
) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
    let mut input = serde_json::json!({"keyUsage":"ENCRYPT_DECRYPT","description":description});
    if let Some(tags) = tags {
        input["tags"] = tags;
    }
    let path = format!("/rustfs/admin/v5/kmsKeys?requestId={}", uuid::Uuid::new_v4());
    let result = admin_ok(env, http::Method::POST, &path, Some(input.to_string())).await?;
    let key: serde_json::Value = serde_json::from_str(&result)?;
    assert_eq!(key["state"], "ENABLED");
    let id = key["name"]
        .as_str()
        .and_then(|n| n.strip_prefix("kmsKeys/"))
        .filter(|n| !n.is_empty() && !n.contains('/'))
        .ok_or("missing key resource")?;
    Ok(urlencoding::decode(id)?.into_owned())
}

/// Create a KMS key with a specific ID (by directly writing to the key directory)
pub async fn create_key_with_specific_id(key_dir: &str, key_id: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use rand::Rng;
    use std::collections::HashMap;
    use tokio::fs;

    // Create a 32-byte AES key
    let mut key_data = [0u8; 32];
    rand::rng().fill_bytes(&mut key_data);

    // Create the stored key structure that Local KMS backend expects
    let stored_key = serde_json::json!({
        "key_id": key_id,
        "version": 1u32,
        "algorithm": "AES_256",
        "usage": "EncryptDecrypt",
        "status": "Active",
        "metadata": HashMap::<String, String>::new(),
        "created_at": format!("{}[UTC]", Timestamp::now().strftime("%Y-%m-%dT%H:%M:%S%.fZ")),
        "rotated_at": serde_json::Value::Null,
        "created_by": "e2e-test",
        "encrypted_key_material": BASE64.encode_to_string(key_data),
        "nonce": Vec::<u8>::new()
    });

    // Write the key to file with the specified ID as JSON
    let key_path = format!("{key_dir}/{key_id}.key");
    let content = serde_json::to_vec_pretty(&stored_key)?;
    fs::write(&key_path, &content).await?;

    info!("Created KMS key with ID '{}' at path: {}", key_id, key_path);
    Ok(())
}

/// Test SSE-C encryption with the given S3 client
pub async fn test_sse_c_encryption(s3_client: &Client, bucket: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("Testing SSE-C encryption");

    let test_key = "01234567890123456789012345678901"; // 32-byte key
    let test_key_b64 = base64_simd::STANDARD.encode_to_string(test_key);
    let test_key_md5 = sse_customer_key_md5_base64(test_key);
    let test_data = b"Hello, KMS SSE-C World!";
    let object_key = "test-sse-c-object";

    // Upload with SSE-C (customer-provided key encryption)
    // Note: For SSE-C, we should NOT set server_side_encryption, only the customer key headers
    let put_response = s3_client
        .put_object()
        .bucket(bucket)
        .key(object_key)
        .body(ByteStream::from(test_data.to_vec()))
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&test_key_b64)
        .sse_customer_key_md5(&test_key_md5)
        .send()
        .await?;

    info!("SSE-C upload successful, ETag: {:?}", put_response.e_tag());
    // For SSE-C, server_side_encryption should be None since customer provides the key
    // The encryption algorithm is specified via SSE-C headers instead

    // Download with SSE-C
    info!("Starting SSE-C download test");
    let get_response = s3_client
        .get_object()
        .bucket(bucket)
        .key(object_key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&test_key_b64)
        .sse_customer_key_md5(&test_key_md5)
        .send()
        .await?;
    info!("SSE-C download successful");

    info!("Starting to collect response body");
    let downloaded_data = get_response.body.collect().await?.into_bytes();
    info!("Downloaded data length: {}, expected length: {}", downloaded_data.len(), test_data.len());
    assert_eq!(downloaded_data.as_ref(), test_data);
    // For SSE-C, we don't check server_side_encryption since it's customer-managed

    info!("SSE-C encryption test completed successfully");
    Ok(())
}

/// Test SSE-S3 encryption (server-managed keys)
pub async fn test_sse_s3_encryption(s3_client: &Client, bucket: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("Testing SSE-S3 encryption");

    let test_data = b"Hello, KMS SSE-S3 World!";
    let object_key = "test-sse-s3-object";

    // Upload with SSE-S3
    let put_response = s3_client
        .put_object()
        .bucket(bucket)
        .key(object_key)
        .body(ByteStream::from(test_data.to_vec()))
        .server_side_encryption(ServerSideEncryption::Aes256)
        .send()
        .await?;

    info!("SSE-S3 upload successful, ETag: {:?}", put_response.e_tag());
    assert_eq!(put_response.server_side_encryption(), Some(&ServerSideEncryption::Aes256));

    // Download object
    let get_response = s3_client.get_object().bucket(bucket).key(object_key).send().await?;

    let encryption = get_response.server_side_encryption().cloned();
    let downloaded_data = get_response.body.collect().await?.into_bytes();
    assert_eq!(downloaded_data.as_ref(), test_data);
    assert_eq!(encryption, Some(ServerSideEncryption::Aes256));

    info!("SSE-S3 encryption test completed successfully");
    Ok(())
}

/// Test SSE-KMS encryption (KMS-managed keys)
pub async fn test_sse_kms_encryption(
    s3_client: &aws_sdk_s3::Client,
    bucket: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("Testing SSE-KMS encryption");

    let object_key = "test-sse-kms-object";
    let test_data = b"Hello, SSE-KMS World! This data should be encrypted with KMS-managed keys.";

    // Upload object with SSE-KMS encryption
    let put_response = s3_client
        .put_object()
        .bucket(bucket)
        .key(object_key)
        .body(aws_sdk_s3::primitives::ByteStream::from(test_data.to_vec()))
        .server_side_encryption(ServerSideEncryption::AwsKms)
        .send()
        .await?;

    info!("SSE-KMS upload successful, ETag: {:?}", put_response.e_tag());
    assert_eq!(put_response.server_side_encryption(), Some(&ServerSideEncryption::AwsKms));

    // Download object
    let get_response = s3_client.get_object().bucket(bucket).key(object_key).send().await?;

    let encryption = get_response.server_side_encryption().cloned();
    let downloaded_data = get_response.body.collect().await?.into_bytes();
    assert_eq!(downloaded_data.as_ref(), test_data);
    assert_eq!(encryption, Some(ServerSideEncryption::AwsKms));

    info!("SSE-KMS encryption test completed successfully");
    Ok(())
}

/// Test KMS key management APIs
pub async fn test_kms_key_management(env: &RustFSTestEnvironment) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("Testing KMS key management APIs");

    // Test CreateKey
    let id = create_key(env, "Test key for e2e testing", None).await?;
    let name = format!("kmsKeys/{id}");
    let response = admin_ok(env, http::Method::GET, &format!("/rustfs/admin/v5/{name}"), None).await?;
    let described: serde_json::Value = serde_json::from_str(&response)?;
    assert_eq!(described["name"], name);
    assert_eq!(described["state"], "ENABLED");
    let response = admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kmsKeys", None).await?;
    let listed: serde_json::Value = serde_json::from_str(&response)?;
    let keys = listed["kmsKeys"].as_array().ok_or("missing KMS keys")?;
    let created = keys
        .iter()
        .find(|key| key["name"] == name)
        .ok_or("created key not found in list")?;
    assert!(created["version"].as_u64().is_some_and(|version| version > 0));
    Ok(())
}

/// Test error scenarios
pub async fn test_error_scenarios(s3_client: &Client, bucket: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("Testing error scenarios");

    // Test SSE-C with wrong key for download
    let test_key = "01234567890123456789012345678901";
    let wrong_key = "98765432109876543210987654321098";
    let test_key_b64 = base64_simd::STANDARD.encode_to_string(test_key);
    let wrong_key_b64 = base64_simd::STANDARD.encode_to_string(wrong_key);
    let test_key_md5 = sse_customer_key_md5_base64(test_key);
    let wrong_key_md5 = sse_customer_key_md5_base64(wrong_key);
    let test_data = b"Test data for error scenarios";
    let object_key = "test-error-object";

    // Upload with correct key (SSE-C)
    s3_client
        .put_object()
        .bucket(bucket)
        .key(object_key)
        .body(ByteStream::from(test_data.to_vec()))
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&test_key_b64)
        .sse_customer_key_md5(&test_key_md5)
        .send()
        .await?;

    // Try to download with wrong key - should fail
    let wrong_key_result = s3_client
        .get_object()
        .bucket(bucket)
        .key(object_key)
        .sse_customer_algorithm("AES256")
        .sse_customer_key(&wrong_key_b64)
        .sse_customer_key_md5(&wrong_key_md5)
        .send()
        .await;

    assert_s3_error(
        wrong_key_result,
        400,
        "InvalidRequest",
        SSE_C_KEY_MISMATCH_MESSAGE,
        "download with a wrong SSE-C key must be rejected",
    );
    info!("✅ Correctly rejected download with wrong SSE-C key");

    info!("Error scenario tests completed successfully");
    Ok(())
}

/// Vault test environment management
pub struct VaultTestEnvironment {
    pub base_env: RustFSTestEnvironment,
    vault_process: Option<Child>,
    pub(super) vault_url: String,
    pub(super) vault_token: String,
}

impl VaultTestEnvironment {
    fn resolve_vault_binary() -> String {
        std::env::var(ENV_TEST_VAULT_BIN).unwrap_or_else(|_| "vault".to_string())
    }

    /// Create a new Vault test environment
    pub async fn new() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Self::with_env(RustFSTestEnvironment::new_with_management().await?))
    }

    pub async fn new_https() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Ok(Self::with_env(RustFSTestEnvironment::new_https().await?.with_management().await?))
    }

    fn with_env(base_env: RustFSTestEnvironment) -> Self {
        Self {
            base_env,
            vault_process: None,
            vault_url: String::new(),
            vault_token: uuid::Uuid::new_v4().to_string(),
        }
    }

    /// Start Vault server in development mode
    pub async fn start_vault(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        info!("Starting Vault server in development mode");

        let port = self.base_env.allocate_vault_port().await?;
        let address = format!("127.0.0.1:{port}");
        self.vault_url = format!("http://{address}");
        let child = Command::new(Self::resolve_vault_binary())
            .args([
                "server",
                "-dev",
                "-dev-no-store-token",
                "-dev-root-token-id",
                &self.vault_token,
                "-dev-listen-address",
                &address,
            ])
            .stdout(std::process::Stdio::null())
            .spawn()?;
        self.vault_process = Some(child);
        self.wait_for_vault_ready().await
    }

    async fn wait_for_vault_ready(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let child = self.vault_process.as_mut().ok_or("Vault was not started")?;
        let client = local_http_client();
        // A health response alone might belong to a different server that won the port race.
        for _ in 0..30 {
            if let Some(status) = child.try_wait()? {
                return Err(format!("Vault exited before readiness ({status})").into());
            }
            if let Ok(response) = client
                .get(format!("{}/v1/auth/token/lookup-self", self.vault_url))
                .header("X-Vault-Token", &self.vault_token)
                .timeout(Duration::from_secs(1))
                .send()
                .await
                && response.status().is_success()
                && child.try_wait()?.is_none()
            {
                return Ok(());
            }
            sleep(Duration::from_secs(1)).await;
        }
        Err("Vault server failed to become ready".into())
    }

    /// Setup Vault transit secrets engine
    pub async fn setup_vault_transit(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let client = local_http_client();

        info!("Enabling Vault transit secrets engine");

        // Enable transit secrets engine
        let enable_response = client
            .post(format!("{}/v1/sys/mounts/{VAULT_TRANSIT_PATH}", self.vault_url))
            .header("X-Vault-Token", &self.vault_token)
            .json(&serde_json::json!({
                "type": "transit"
            }))
            .send()
            .await?;

        if !enable_response.status().is_success() && enable_response.status() != 400 {
            let error_text = enable_response.text().await?;
            return Err(format!("Failed to enable transit engine: {error_text}").into());
        }

        info!("Creating Vault encryption key");

        // Create encryption key
        let key_response = client
            .post(format!("{}/v1/{VAULT_TRANSIT_PATH}/keys/{VAULT_KEY_NAME}", self.vault_url))
            .header("X-Vault-Token", &self.vault_token)
            .json(&serde_json::json!({
                "type": "aes256-gcm96"
            }))
            .send()
            .await?;

        if !key_response.status().is_success() && key_response.status() != 400 {
            let error_text = key_response.text().await?;
            return Err(format!("Failed to create encryption key: {error_text}").into());
        }

        info!("Vault transit engine setup completed");
        Ok(())
    }

    /// Start RustFS server for Vault backend; dynamic configuration will be applied later.
    pub async fn start_rustfs_for_vault(&mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.base_env.start_rustfs_server(Vec::new()).await
    }

    /// Configure Vault Transit KMS backend
    pub async fn configure_vault_transit_kms(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let kms_config = serde_json::json!({
            "backend_type": "VaultTransit",
            "address": self.vault_url,
            "auth_method": {
                "Token": {
                    "token": self.vault_token
                }
            },
            "mount_path": VAULT_TRANSIT_PATH,
            "default_key_id": VAULT_KEY_NAME,
            "skip_tls_verify": true,
            "allow_insecure_dev_defaults": true
        })
        .to_string();

        configure_kms(&self.base_env, &kms_config).await
    }
}

impl Drop for VaultTestEnvironment {
    fn drop(&mut self) {
        if let Some(mut process) = self.vault_process.take() {
            info!("Terminating Vault process");
            if let Err(e) = process.kill() {
                error!("Failed to kill Vault process: {}", e);
            } else {
                let _ = process.wait();
            }
        }
    }
}

/// Encryption types for multipart upload testing
#[derive(Debug, Clone)]
pub enum EncryptionType {
    None,
    SSES3,
    SSEKMS,
    SSEC { key: String, key_md5: String },
}

/// Configuration for multipart upload tests
#[derive(Debug, Clone)]
pub struct MultipartTestConfig {
    pub object_key: String,
    pub part_size: usize,
    pub total_parts: usize,
    pub encryption_type: EncryptionType,
}

impl MultipartTestConfig {
    pub fn new(object_key: impl Into<String>, part_size: usize, total_parts: usize, encryption_type: EncryptionType) -> Self {
        Self {
            object_key: object_key.into(),
            part_size,
            total_parts,
            encryption_type,
        }
    }

    pub fn total_size(&self) -> usize {
        self.part_size * self.total_parts
    }
}

/// Perform a comprehensive multipart upload test with the specified configuration
pub async fn test_multipart_upload_with_config(
    s3_client: &Client,
    bucket: &str,
    config: &MultipartTestConfig,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let total_size = config.total_size();

    info!("🧪 Starting multipart upload test - {:?}", config.encryption_type);
    info!(
        "   Object: {}, parts: {}, part size: {} MB, total: {} MB",
        config.object_key,
        config.total_parts,
        config.part_size / (1024 * 1024),
        total_size / (1024 * 1024)
    );

    // Generate test data with patterns for verification
    let test_data: Vec<u8> = (0..total_size)
        .map(|i| {
            let part_num = i / config.part_size;
            let offset_in_part = i % config.part_size;
            ((part_num * 100 + offset_in_part / 1000) % 256) as u8
        })
        .collect();

    // Prepare encryption parameters
    let (sse_c_key_b64, sse_c_key_md5) = match &config.encryption_type {
        EncryptionType::SSEC { key, key_md5 } => {
            let key_b64 = base64_simd::STANDARD.encode_to_string(key);
            (Some(key_b64), Some(key_md5.clone()))
        }
        _ => (None, None),
    };

    // Step 1: Create multipart upload
    let mut create_request = s3_client.create_multipart_upload().bucket(bucket).key(&config.object_key);

    create_request = match &config.encryption_type {
        EncryptionType::None => create_request,
        EncryptionType::SSES3 => create_request.server_side_encryption(ServerSideEncryption::Aes256),
        EncryptionType::SSEKMS => create_request.server_side_encryption(ServerSideEncryption::AwsKms),
        EncryptionType::SSEC { .. } => create_request
            .sse_customer_algorithm("AES256")
            .sse_customer_key(sse_c_key_b64.as_ref().unwrap())
            .sse_customer_key_md5(sse_c_key_md5.as_ref().unwrap()),
    };

    let create_multipart_output = create_request.send().await?;
    let upload_id = create_multipart_output.upload_id().unwrap();
    info!("📋 Created multipart upload, ID: {}", upload_id);

    // Step 2: Upload parts
    let mut completed_parts = Vec::new();
    for part_number in 1..=config.total_parts {
        let start = (part_number - 1) * config.part_size;
        let end = std::cmp::min(start + config.part_size, total_size);
        let part_data = &test_data[start..end];

        info!("📤 Uploading part {} ({:.2} MB)", part_number, part_data.len() as f64 / (1024.0 * 1024.0));

        let mut upload_request = s3_client
            .upload_part()
            .bucket(bucket)
            .key(&config.object_key)
            .upload_id(upload_id)
            .part_number(part_number as i32)
            .body(ByteStream::from(part_data.to_vec()));

        // Add encryption headers for SSE-C parts
        if let EncryptionType::SSEC { .. } = &config.encryption_type {
            upload_request = upload_request
                .sse_customer_algorithm("AES256")
                .sse_customer_key(sse_c_key_b64.as_ref().unwrap())
                .sse_customer_key_md5(sse_c_key_md5.as_ref().unwrap());
        }

        let upload_part_output = upload_request.send().await?;
        let etag = upload_part_output.e_tag().unwrap().to_string();
        completed_parts.push(
            aws_sdk_s3::types::CompletedPart::builder()
                .part_number(part_number as i32)
                .e_tag(&etag)
                .build(),
        );

        debug!("Part {} uploaded with ETag {}", part_number, etag);
    }

    // Step 3: Complete multipart upload
    let completed_multipart_upload = aws_sdk_s3::types::CompletedMultipartUpload::builder()
        .set_parts(Some(completed_parts))
        .build();

    info!("🔗 Completing multipart upload");
    let mut complete_request = s3_client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(&config.object_key)
        .upload_id(upload_id)
        .multipart_upload(completed_multipart_upload);
    if let EncryptionType::SSEC { .. } = &config.encryption_type {
        complete_request = complete_request
            .sse_customer_algorithm("AES256")
            .sse_customer_key(sse_c_key_b64.as_ref().unwrap())
            .sse_customer_key_md5(sse_c_key_md5.as_ref().unwrap());
    }
    let complete_output = complete_request.send().await?;

    debug!("Multipart upload finalized with ETag {:?}", complete_output.e_tag());

    // Step 4: Download and verify
    info!("📥 Downloading object for verification");
    let mut get_request = s3_client.get_object().bucket(bucket).key(&config.object_key);

    // Add encryption headers for SSE-C GET
    if let EncryptionType::SSEC { .. } = &config.encryption_type {
        get_request = get_request
            .sse_customer_algorithm("AES256")
            .sse_customer_key(sse_c_key_b64.as_ref().unwrap())
            .sse_customer_key_md5(sse_c_key_md5.as_ref().unwrap());
    }

    let get_response = get_request.send().await?;

    // Verify encryption headers
    match &config.encryption_type {
        EncryptionType::None => {
            assert_eq!(get_response.server_side_encryption(), None);
        }
        EncryptionType::SSES3 => {
            assert_eq!(get_response.server_side_encryption(), Some(&ServerSideEncryption::Aes256));
        }
        EncryptionType::SSEKMS => {
            assert_eq!(get_response.server_side_encryption(), Some(&ServerSideEncryption::AwsKms));
        }
        EncryptionType::SSEC { .. } => {
            assert_eq!(get_response.sse_customer_algorithm(), Some("AES256"));
        }
    }

    // Verify data integrity
    let downloaded_data = get_response.body.collect().await?.into_bytes();
    assert_eq!(downloaded_data.len(), total_size);
    assert_eq!(&downloaded_data[..], &test_data[..]);

    info!("✅ Multipart upload test passed - {:?}", config.encryption_type);
    Ok(())
}

/// Create a standard SSE-C encryption configuration for testing
pub fn create_sse_c_config() -> EncryptionType {
    let key = "01234567890123456789012345678901"; // 32-byte key
    let key_md5 = sse_customer_key_md5_base64(key);
    EncryptionType::SSEC {
        key: key.to_string(),
        key_md5,
    }
}

/// Test all encryption types for multipart uploads
pub async fn test_all_multipart_encryption_types(
    s3_client: &Client,
    bucket: &str,
    base_object_key: &str,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    info!("🧪 Testing multipart uploads for every encryption type");

    let part_size = 5 * 1024 * 1024; // 5MB per part
    let total_parts = 2;

    // Test configurations for all encryption types
    let test_configs = vec![
        MultipartTestConfig::new(format!("{base_object_key}-no-encryption"), part_size, total_parts, EncryptionType::None),
        MultipartTestConfig::new(format!("{base_object_key}-sse-s3"), part_size, total_parts, EncryptionType::SSES3),
        MultipartTestConfig::new(format!("{base_object_key}-sse-kms"), part_size, total_parts, EncryptionType::SSEKMS),
        MultipartTestConfig::new(format!("{base_object_key}-sse-c"), part_size, total_parts, create_sse_c_config()),
    ];

    // Run tests for each encryption type
    for config in test_configs {
        test_multipart_upload_with_config(s3_client, bucket, &config).await?;
    }

    info!("✅ Multipart uploads succeeded for every encryption type");
    Ok(())
}

/// Local KMS test environment management
pub struct LocalKMSTestEnvironment {
    pub base_env: RustFSTestEnvironment,
    pub kms_keys_dir: String,
}

impl LocalKMSTestEnvironment {
    /// Create a new Local KMS test environment
    pub async fn new() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::with_env(RustFSTestEnvironment::new_with_management().await?).await
    }

    pub async fn new_https() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        Self::with_env(RustFSTestEnvironment::new_https().await?.with_management().await?).await
    }

    async fn with_env(base_env: RustFSTestEnvironment) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let kms_keys_dir = format!("{}/kms-keys", base_env.temp_dir);
        fs::create_dir_all(&kms_keys_dir).await?;

        Ok(Self { base_env, kms_keys_dir })
    }

    /// Start RustFS server configured for Local KMS backend with a default key
    pub async fn start_rustfs_for_local_kms(&mut self) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        // Create a default key first
        let default_key_id = "rustfs-e2e-test-default-key";
        create_key_with_specific_id(&self.kms_keys_dir, default_key_id).await?;

        let extra_args = vec![
            "--kms-enable",
            "--kms-backend",
            "local",
            "--kms-key-dir",
            &self.kms_keys_dir,
            "--kms-default-key-id",
            default_key_id,
        ];

        self.base_env
            .start_rustfs_server_with_env(extra_args, &[("RUSTFS_KMS_ALLOW_INSECURE_DEV_DEFAULTS", "true")])
            .await?;
        Ok(default_key_id.to_string())
    }

    /// Poll the KMS status endpoint until the backend reports ready.
    ///
    /// Prefer this over a fixed `sleep` after calling `start_rustfs_for_local_kms`.
    pub async fn wait_for_kms_ready(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        wait_for_kms_ready(&self.base_env).await
    }

    /// Configure Local KMS backend with a predefined default key
    pub async fn configure_local_kms(&self) -> Result<String, Box<dyn std::error::Error + Send + Sync>> {
        // Use a fixed, predictable default key ID
        let default_key_id = "rustfs-e2e-test-default-key";

        // Create the default key file first using our manual method
        create_key_with_specific_id(&self.kms_keys_dir, default_key_id).await?;

        // Configure KMS with the default key in one step
        let kms_config = serde_json::json!({
            "backend_type": "Local",
            "key_dir": self.kms_keys_dir,
            "file_permissions": 0o600,
            "default_key_id": default_key_id,
            "allow_insecure_dev_defaults": true
        })
        .to_string();

        configure_kms(&self.base_env, &kms_config).await?;

        Ok(default_key_id.to_string())
    }
}

#[cfg(test)]
mod readiness_tests {
    use super::{RustFSTestEnvironment, wait_for_kms_ready, wait_for_kms_ready_with_timeout};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn kms_readiness_retries_http_success_until_backend_is_healthy() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind readiness test server");
        let address = listener.local_addr().expect("read readiness test server address");
        let requests = Arc::new(AtomicUsize::new(0));
        let server_requests = Arc::clone(&requests);
        let server = tokio::spawn(async move {
            for backend_status in ["error", "healthy"] {
                let (mut socket, _) = listener.accept().await.expect("accept readiness request");
                let mut request = Vec::new();
                let mut chunk = [0_u8; 1024];
                while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                    let read = socket.read(&mut chunk).await.expect("read readiness request");
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..read]);
                }
                server_requests.fetch_add(1, Ordering::SeqCst);

                let body = format!(r#"{{"backendStatus":"{backend_status}"}}"#);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.expect("write readiness response");
            }
        });

        let env = RustFSTestEnvironment::with_address(&address.to_string()).await.unwrap();
        wait_for_kms_ready(&env)
            .await
            .expect("KMS should become ready after the healthy response");

        let observed_requests = requests.load(Ordering::SeqCst);
        server.abort();
        assert_eq!(observed_requests, 2, "an HTTP 200 unhealthy status must be retried");
    }

    #[tokio::test]
    async fn kms_readiness_deadline_covers_a_stalled_status_request() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind readiness test server");
        let address = listener.local_addr().expect("read readiness test server address");
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept readiness request");
            let mut request = [0_u8; 1024];
            let _ = socket.read(&mut request).await.expect("read readiness request");
            std::future::pending::<()>().await;
        });

        let env = RustFSTestEnvironment::with_address(&address.to_string()).await.unwrap();
        let result =
            tokio::time::timeout(Duration::from_secs(1), wait_for_kms_ready_with_timeout(&env, Duration::from_millis(50)))
                .await
                .expect("readiness helper must enforce its own deadline");

        server.abort();
        assert!(result.is_err(), "a stalled status request must not outlive the readiness deadline");
    }
}
