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

//! Bulk DEK rekey sweep over stored objects.
//!
//! The full loop — rotate the master key, sweep, prove convergence — runs
//! against Vault Transit, whose context-bound envelopes exercise the
//! decrypt + re-encrypt rewrap route end to end. The capability refusal runs
//! against the Local backend, which supports no rewrap at all.

use super::common::{
    LocalKMSTestEnvironment, VAULT_KEY_NAME, VAULT_TRANSIT_PATH, VaultTestEnvironment, kms_admin_request, start_kms,
    wait_for_kms_ready,
};
use crate::common::{RustFSTestEnvironment, TEST_BUCKET, admin_ok, admin_request, init_logging, local_http_client};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{BucketVersioningStatus, ServerSideEncryption, VersioningConfiguration};
use std::time::Duration;
use tracing::info;

// Rotate at the provider to create out-of-date envelopes before the RustFS sweep.
// Transit does not implement the conditional KV2 rotation API.
async fn rotate_transit_fixture(vault: &VaultTestEnvironment) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    local_http_client()
        .post(format!("{}/v1/{VAULT_TRANSIT_PATH}/keys/{VAULT_KEY_NAME}/rotate", vault.vault_url))
        .header("X-Vault-Token", &vault.vault_token)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

/// Bind every progress read to the admitted operation, including partial completion.
async fn run_rekey_to_completion(
    env: &RustFSTestEnvironment,
) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
    let body = serde_json::json!({"buckets":[TEST_BUCKET],"requestId":uuid::Uuid::new_v4()});
    let started = admin_ok(env, http::Method::POST, "/rustfs/admin/v5/kms:rekey", Some(body.to_string())).await?;
    let started: serde_json::Value = serde_json::from_str(&started)?;
    let operation = started["name"].as_str().ok_or("sweep start omitted operation")?;
    let id = operation
        .strip_prefix("operations/kms-rekey-")
        .ok_or("unexpected sweep operation")?;
    uuid::Uuid::parse_str(id)?;
    for _ in 0..120 {
        let body = admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kms/rekeyStatus?view=FULL", None).await?;
        let status: serde_json::Value = serde_json::from_str(&body)?;
        assert_eq!(status["operation"], operation);
        match status["progress"]["state"].as_str() {
            Some("RUNNING") => tokio::time::sleep(Duration::from_millis(500)).await,
            Some("SUCCEEDED" | "PARTIAL") => {
                assert_eq!(status["details"]["buckets"], serde_json::json!([TEST_BUCKET]));
                return Ok(status);
            }
            _ => return Err("unexpected rekey state".into()),
        }
    }
    Err("rekey sweep did not reach a terminal state in time".into())
}

async fn running_vault() -> Result<VaultTestEnvironment, Box<dyn std::error::Error + Send + Sync>> {
    let mut env = VaultTestEnvironment::new().await?;
    env.start_vault().await?;
    env.setup_vault_transit().await?;
    env.start_rustfs_for_vault().await?;
    env.configure_vault_transit_kms().await?;
    start_kms(&env.base_env).await?;
    wait_for_kms_ready(&env.base_env).await?;
    Ok(env)
}

#[tokio::test]
async fn kms_rekey_sweep_rewraps_rotated_envelopes_and_converges() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    info!("Testing the bulk rekey sweep against Vault Transit");

    let env = running_vault().await?;

    let s3_client = env.base_env.create_s3_client();
    env.base_env.create_test_bucket(TEST_BUCKET).await?;

    // Three encrypted objects the sweep must rewrap, one plaintext object it
    // must leave alone.
    let encrypted_keys = ["rekey/alpha", "rekey/beta", "rekey/gamma"];
    let mut bodies = Vec::new();
    for (index, key) in encrypted_keys.iter().enumerate() {
        let body: Vec<u8> = (0..2048).map(|i| ((i + index * 7) % 251) as u8).collect();
        s3_client
            .put_object()
            .bucket(TEST_BUCKET)
            .key(*key)
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .ssekms_key_id(VAULT_KEY_NAME)
            .body(ByteStream::from(body.clone()))
            .send()
            .await?;
        bodies.push(body);
    }
    s3_client
        .put_object()
        .bucket(TEST_BUCKET)
        .key("rekey/plaintext")
        .body(ByteStream::from(b"unencrypted".to_vec()))
        .send()
        .await?;

    // Rotate the master key so the stored envelopes fall behind Vault's
    // latest version.
    rotate_transit_fixture(&env).await?;
    let status = run_rekey_to_completion(&env.base_env).await?;
    assert_eq!(status["progress"]["state"], "SUCCEEDED", "first sweep must complete: {status}");
    let details = &status["details"];
    assert_eq!(details["failed"], "0", "no object may fail: {status}");
    assert_eq!(
        details["rewrapped"],
        encrypted_keys.len().to_string(),
        "every rotated envelope must be rewrapped: {status}"
    );
    assert!(
        details["notApplicable"]
            .as_str()
            .ok_or("missing notApplicable")?
            .parse::<u64>()?
            >= 1,
        "the plaintext object must be reported not applicable: {status}"
    );

    // The rewrapped objects still serve their exact bytes.
    for (key, expected) in encrypted_keys.iter().zip(&bodies) {
        let response = s3_client.get_object().bucket(TEST_BUCKET).key(*key).send().await?;
        let data = response.body.collect().await?.into_bytes();
        assert_eq!(data.as_ref(), expected.as_slice(), "object {key} must be byte-exact after the rewrap");
    }

    // Convergence: a second sweep finds everything current and writes nothing.
    let status = run_rekey_to_completion(&env.base_env).await?;
    assert_eq!(status["progress"]["state"], "SUCCEEDED", "second sweep must complete: {status}");
    let details = &status["details"];
    assert_eq!(details["rewrapped"], "0", "a converged sweep must write nothing: {status}");
    assert_eq!(details["failed"], "0", "{status}");
    assert_eq!(
        details["alreadyCurrent"],
        encrypted_keys.len().to_string(),
        "every envelope must now be current: {status}"
    );

    env.base_env.delete_test_bucket(TEST_BUCKET).await?;
    Ok(())
}

/// The first sweep can read only the more recent envelope. Restoring access
/// must repair the missed version without rewriting the one already current.
#[tokio::test]
async fn kms_rekey_sweep_recovers_only_failed_versions_after_rotation() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let vault = running_vault().await?;
    let env = &vault.base_env;
    let client = env.create_s3_client();
    env.create_test_bucket(TEST_BUCKET).await?;
    client
        .put_bucket_versioning()
        .bucket(TEST_BUCKET)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send()
        .await?;

    let object = "rekey/versions";
    let mut versions = Vec::new();
    for bytes in [b"version one", b"version two"] {
        let put = client
            .put_object()
            .bucket(TEST_BUCKET)
            .key(object)
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .ssekms_key_id(VAULT_KEY_NAME)
            .body(ByteStream::from_static(bytes))
            .send()
            .await?;
        versions.push((put.version_id().ok_or("SSE-KMS put omitted version ID")?.to_owned(), bytes));
        rotate_transit_fixture(&vault).await?;
    }
    assert_ne!(versions[0].0, versions[1].0);

    // Both envelopes predate generation 3. Temporarily deny generation 1,
    // recover it, then prove that even a generation-3-only sweep writes nothing.
    let mut operations = std::collections::HashSet::new();
    for (minimum, failed, rewrapped, already_current, state) in
        [(2, 1, 1, 0, "PARTIAL"), (1, 0, 1, 1, "SUCCEEDED"), (3, 0, 0, 2, "SUCCEEDED")]
    {
        local_http_client()
            .post(format!("{}/v1/{VAULT_TRANSIT_PATH}/keys/{VAULT_KEY_NAME}/config", vault.vault_url))
            .header("X-Vault-Token", &vault.vault_token)
            .json(&serde_json::json!({"min_decryption_version": minimum}))
            .send()
            .await?
            .error_for_status()?;
        let status = run_rekey_to_completion(env).await?;
        assert_eq!(status["progress"]["state"], state);
        assert_eq!(status["progress"]["completed"], "2");
        assert_eq!(status["details"]["failed"], failed.to_string());
        assert_eq!(status["details"]["rewrapped"], rewrapped.to_string());
        assert_eq!(status["details"]["alreadyCurrent"], already_current.to_string());
        let name = status["operation"].as_str().ok_or("missing operation")?.to_owned();
        assert!(operations.insert(name.clone()), "each recovery attempt must have a fresh operation");
        let summary: serde_json::Value =
            serde_json::from_str(&admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kms/rekeyStatus", None).await?)?;
        assert_eq!(summary["operation"], name);
        assert_eq!(summary["progress"]["state"], state);
        assert_eq!(summary["progress"]["completed"], "2");
        assert!(summary.get("details").is_none());
        let mut full: serde_json::Value =
            serde_json::from_str(&admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kms/rekeyStatus?view=FULL", None).await?)?;
        let details = full
            .as_object_mut()
            .and_then(|row| row.remove("details"))
            .ok_or("missing rekey details")?;
        assert_eq!(full, summary);
        assert_eq!(
            details,
            serde_json::json!({
                "buckets":[TEST_BUCKET], "rewrapped":rewrapped.to_string(), "alreadyCurrent":already_current.to_string(),
                "notApplicable":"0", "failed":failed.to_string()
            })
        );
        let operation: serde_json::Value =
            serde_json::from_str(&admin_ok(env, http::Method::GET, &format!("/rustfs/admin/v5/{name}"), None).await?)?;
        assert_eq!(operation["name"], name);
        assert_eq!(operation["done"], true);
        assert_eq!(operation["metadata"]["state"], state);
        assert_eq!(operation["response"], summary);
    }

    // No old key version or warm cache may mask a failed metadata write.
    super::common::clear_cache(env).await?;
    for (version, bytes) in versions {
        let get = client
            .get_object()
            .bucket(TEST_BUCKET)
            .key(object)
            .version_id(&version)
            .send()
            .await?;
        assert_eq!(get.version_id(), Some(version.as_str()));
        assert_eq!(get.body.collect().await?.into_bytes().as_ref(), bytes);
        client
            .delete_object()
            .bucket(TEST_BUCKET)
            .key(object)
            .version_id(version)
            .send()
            .await?;
    }
    client.delete_bucket().bucket(TEST_BUCKET).send().await?;
    Ok(())
}

#[tokio::test]
async fn kms_rekey_v5_requires_a_backend_with_rewrap_support() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    let mut kms_env = LocalKMSTestEnvironment::new().await?;
    kms_env.start_rustfs_for_local_kms().await?;
    kms_env.wait_for_kms_ready().await?;
    let env = &kms_env.base_env;
    let (status, _) = admin_request(
        &env.management_url()?,
        http::Method::POST,
        "/rustfs/admin/v5/kms:rekey",
        Some(serde_json::json!({"buckets":[TEST_BUCKET],"requestId":uuid::Uuid::new_v4()}).to_string()),
        &env.access_key,
        &env.secret_key,
    )
    .await?;
    assert_eq!(status, http::StatusCode::PRECONDITION_FAILED);
    Ok(())
}

// Retain the V3 refusal status for legacy clients.
#[tokio::test]
async fn kms_rekey_refuses_a_backend_without_rewrap_support() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    init_logging();
    info!("Testing that the rekey sweep refuses the Local backend up front");

    let mut kms_env = LocalKMSTestEnvironment::new().await?;
    let _default_key_id = kms_env.start_rustfs_for_local_kms().await?;
    kms_env.wait_for_kms_ready().await?;

    let error = kms_admin_request(
        &kms_env.base_env.management_url()?,
        http::Method::POST,
        "/rustfs/admin/v3/kms/keys/rekey",
        Some("{}"),
        &kms_env.base_env.access_key,
        &kms_env.base_env.secret_key,
    )
    .await
    .expect_err("a backend without rewrap support must be refused up front");
    assert!(error.to_string().contains("501"), "the refusal must be 501 Not Implemented, got: {error}");

    Ok(())
}
