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

//! Configured-backend validation for the KMS admin and SSE-KMS round-trip
//! contract tracked by rustfs/backlog#1378.

use super::common::{
    LocalKMSTestEnvironment, VAULT_KEY_NAME, VaultTestEnvironment, configure_kms, get_kms_status, start_kms,
    test_sse_kms_encryption,
};
use crate::common::{RustFSTestEnvironment, admin_ok};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{BucketVersioningStatus, ServerSideEncryption, VersioningConfiguration};
use std::error::Error;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

async fn assert_configured_status(
    env: &crate::common::RustFSTestEnvironment,
    expected_backend: &str,
    expected_default_key: &str,
) -> TestResult {
    let body = get_kms_status(env).await?;
    let status: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(status["provider"], expected_backend);
    assert_eq!(status["backendStatus"], "healthy");
    let service = crate::common::admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kms", None).await?;
    let service: serde_json::Value = serde_json::from_str(&service)?;
    assert_eq!(service["state"], "RUNNING");
    assert_eq!(service["defaultKey"], expected_default_key);
    Ok(())
}

async fn create_and_verify_key(env: &RustFSTestEnvironment) -> Result<String, Box<dyn Error + Send + Sync>> {
    let key_id = super::common::create_key(
        env,
        "configured KMS round-trip e2e key",
        Some(serde_json::json!([{"key":"test","value":"backlog-1378"}])),
    )
    .await?;
    let name = format!("kmsKeys/{key_id}");
    let described = admin_ok(env, http::Method::GET, &format!("/rustfs/admin/v5/{name}"), None).await?;
    let described: serde_json::Value = serde_json::from_str(&described)?;
    assert_eq!(described["name"], name);
    assert_eq!(described["state"], "ENABLED");
    let listed = admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kmsKeys", None).await?;
    let listed: serde_json::Value = serde_json::from_str(&listed)?;
    let keys = listed["kmsKeys"].as_array().ok_or("list KMS keys response omitted keys")?;
    assert!(keys.iter().any(|key| key["name"] == name), "created KMS key must appear in list");
    Ok(key_id)
}

async fn assert_key_deletion_lifecycle(env: &RustFSTestEnvironment, key_id: &str) -> TestResult {
    let path = format!("/rustfs/admin/v5/kmsKeys/{key_id}");
    let describe = || async {
        let response = admin_ok(env, http::Method::GET, &path, None).await?;
        Ok::<serde_json::Value, Box<dyn Error + Send + Sync>>(serde_json::from_str(&response)?)
    };
    let change = async |action: &str, mut input: serde_json::Value| {
        let current = describe().await?;
        input["etag"] = current["etag"].clone();
        input["requestId"] = serde_json::json!(Uuid::new_v4().to_string());
        let response = admin_ok(env, http::Method::POST, &format!("{path}:{action}"), Some(input.to_string())).await?;
        Ok::<serde_json::Value, Box<dyn Error + Send + Sync>>(serde_json::from_str(&response)?)
    };
    let schedule = serde_json::json!({"pendingWindowInDays":7});
    let scheduled = change("scheduleDeletion", schedule.clone()).await?;
    assert_eq!(scheduled["state"], "PENDING_DELETION");
    assert!(scheduled["deleteTime"].is_string());
    let cancelled = change("cancelDeletion", serde_json::json!({})).await?;
    assert_eq!(cancelled["state"], "ENABLED");
    for invalid in [
        serde_json::json!({"pendingWindowInDays":6}),
        serde_json::json!({"pendingWindowInDays":31}),
        serde_json::json!({"pendingWindowInDays":7,"forceImmediate":true}),
    ] {
        let refused = change("scheduleDeletion", invalid)
            .await
            .expect_err("invalid deletion request must be refused");
        assert!(refused.to_string().contains("400 Bad Request"), "expected a client error: {refused}");
    }
    let refused = change("scheduleDeletion?force_immediate=true", schedule.clone())
        .await
        .expect_err("immediate deletion query must be refused");
    assert!(refused.to_string().contains("400 Bad Request"), "expected a client error: {refused}");
    assert_eq!(describe().await?["state"], "ENABLED", "invalid requests must not alter the key");
    let rescheduled = change("scheduleDeletion", schedule).await?;
    assert_eq!(rescheduled["state"], "PENDING_DELETION");
    assert!(rescheduled["deleteTime"].is_string());
    let listed = admin_ok(env, http::Method::GET, "/rustfs/admin/v5/kmsKeys", None).await?;
    let listed: serde_json::Value = serde_json::from_str(&listed)?;
    let keys = listed["kmsKeys"].as_array().ok_or("missing KMS keys")?;
    let key = keys
        .iter()
        .find(|key| key["name"] == format!("kmsKeys/{key_id}"))
        .ok_or("scheduled key missing")?;
    assert_eq!(key["state"], "PENDING_DELETION");
    Ok(())
}

async fn assert_versioned_sse_kms_roundtrip_and_cleanup(
    env: &crate::common::RustFSTestEnvironment,
    key_id: &str,
    bucket_prefix: &str,
) -> TestResult {
    let client = env.create_s3_client();
    let bucket = format!("{bucket_prefix}-{}", Uuid::new_v4().simple());
    let object = format!("configured-kms-probe/{}/object", Uuid::new_v4().simple());
    let first_body = b"configured KMS version one";
    let second_body = b"configured KMS version two";

    client.create_bucket().bucket(&bucket).send().await?;
    client
        .put_bucket_versioning()
        .bucket(&bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send()
        .await?;

    let first = client
        .put_object()
        .bucket(&bucket)
        .key(&object)
        .server_side_encryption(ServerSideEncryption::AwsKms)
        .ssekms_key_id(key_id)
        .body(ByteStream::from_static(first_body))
        .send()
        .await?;
    assert_eq!(first.server_side_encryption(), Some(&ServerSideEncryption::AwsKms));
    assert_eq!(first.ssekms_key_id(), Some(key_id));
    let first_version = first.version_id().ok_or("first SSE-KMS PUT omitted version_id")?.to_string();

    let second = client
        .put_object()
        .bucket(&bucket)
        .key(&object)
        .server_side_encryption(ServerSideEncryption::AwsKms)
        .ssekms_key_id(key_id)
        .body(ByteStream::from_static(second_body))
        .send()
        .await?;
    assert_eq!(second.server_side_encryption(), Some(&ServerSideEncryption::AwsKms));
    assert_eq!(second.ssekms_key_id(), Some(key_id));
    let second_version = second
        .version_id()
        .ok_or("second SSE-KMS PUT omitted version_id")?
        .to_string();
    assert_ne!(first_version, second_version);
    let storage_root = std::path::Path::new(&env.temp_dir);
    super::encryption_metadata_test::assert_storage_encrypted(storage_root, &bucket, &object, first_body);
    super::encryption_metadata_test::assert_storage_encrypted(storage_root, &bucket, &object, second_body);

    for (version_id, expected) in [
        (&first_version, first_body.as_slice()),
        (&second_version, second_body.as_slice()),
    ] {
        let response = client
            .get_object()
            .bucket(&bucket)
            .key(&object)
            .version_id(version_id)
            .send()
            .await?;
        assert_eq!(response.server_side_encryption(), Some(&ServerSideEncryption::AwsKms));
        assert_eq!(response.ssekms_key_id(), Some(key_id));
        let actual = response.body.collect().await?.into_bytes();
        assert_eq!(actual.len(), expected.len());
        assert_eq!(actual.as_ref(), expected);
    }

    let marker = client.delete_object().bucket(&bucket).key(&object).send().await?;
    assert_eq!(marker.delete_marker(), Some(true));
    assert!(marker.version_id().is_some(), "versioned delete must create a delete marker");

    let before_cleanup = client.list_object_versions().bucket(&bucket).prefix(&object).send().await?;
    assert_eq!(
        before_cleanup
            .versions()
            .iter()
            .filter(|version| version.key() == Some(object.as_str()))
            .count(),
        2
    );
    assert_eq!(
        before_cleanup
            .delete_markers()
            .iter()
            .filter(|delete_marker| delete_marker.key() == Some(object.as_str()))
            .count(),
        1
    );

    client
        .delete_object()
        .bucket(&bucket)
        .key(&object)
        .customize()
        .mutate_request(|request| {
            request.headers_mut().insert("x-rustfs-force-delete", "true");
        })
        .send()
        .await?;

    let after_cleanup = client.list_object_versions().bucket(&bucket).prefix(&object).send().await?;
    assert!(
        after_cleanup
            .versions()
            .iter()
            .all(|version| version.key() != Some(object.as_str())),
        "force cleanup must remove every encrypted object version"
    );
    assert!(
        after_cleanup
            .delete_markers()
            .iter()
            .all(|delete_marker| delete_marker.key() != Some(object.as_str())),
        "force cleanup must remove the delete marker"
    );
    let head_error = match client.head_object().bucket(&bucket).key(&object).send().await {
        Ok(_) => return Err("force-cleaned probe object remained readable".into()),
        Err(error) => error,
    };
    let service_error = head_error
        .as_service_error()
        .ok_or_else(|| format!("force-cleaned HEAD failed with a non-service error: {head_error}"))?;
    assert!(
        service_error.is_not_found(),
        "force-cleaned HEAD returned the wrong service error: {service_error:?}"
    );

    client.delete_bucket().bucket(&bucket).send().await?;
    Ok(())
}

#[tokio::test]
async fn test_configured_local_kms_admin_and_versioned_cleanup() -> TestResult {
    let mut env = LocalKMSTestEnvironment::new().await?;
    env.base_env.start_rustfs_server(Vec::new()).await?;

    let start_error = match start_kms(&env.base_env).await {
        Ok(()) => return Err("unconfigured KMS start unexpectedly succeeded".into()),
        Err(error) => error,
    };
    assert!(
        start_error.to_string().contains("FAILED_PRECONDITION"),
        "unconfigured KMS start returned the wrong business error: {start_error}"
    );

    let insecure_config = serde_json::json!({
        "backend_type": "Local",
        "key_dir": env.kms_keys_dir,
        "file_permissions": 0o600,
        "default_key_id": "rustfs-e2e-test-default-key"
    })
    .to_string();
    let configure_error = match configure_kms(&env.base_env, &insecure_config).await {
        Ok(()) => return Err("insecure Local KMS configuration unexpectedly succeeded".into()),
        Err(error) => error,
    };
    assert!(
        configure_error.to_string().contains("INVALID_ARGUMENT"),
        "invalid Local KMS configuration returned the wrong business error: {configure_error}"
    );

    let default_key_id = env.configure_local_kms().await?;
    start_kms(&env.base_env).await?;
    assert_configured_status(&env.base_env, "local", &default_key_id).await?;
    let key_id = create_and_verify_key(&env.base_env).await?;
    assert_versioned_sse_kms_roundtrip_and_cleanup(&env.base_env, &key_id, "kms-local-configured").await?;
    assert_key_deletion_lifecycle(&env.base_env, &key_id).await?;
    Ok(())
}

#[tokio::test]
async fn test_admin_configured_local_kms_is_restored_after_restart() -> TestResult {
    let mut env = LocalKMSTestEnvironment::new().await?;
    env.base_env.start_rustfs_server(Vec::new()).await?;

    let default_key_id = env.configure_local_kms().await?;
    start_kms(&env.base_env).await?;

    env.base_env.restart_server_preserving_data(Vec::new(), &[]).await?;
    assert_configured_status(&env.base_env, "local", &default_key_id).await?;

    let bucket = format!("kms-restart-{}", Uuid::new_v4());
    env.base_env.create_test_bucket(&bucket).await?;
    let client = env.base_env.create_s3_client();
    test_sse_kms_encryption(&client, &bucket).await?;
    client
        .delete_object()
        .bucket(&bucket)
        .key("test-sse-kms-object")
        .send()
        .await?;
    env.base_env.delete_test_bucket(&bucket).await?;
    Ok(())
}

#[tokio::test]
async fn test_configured_vault_kms_admin_and_versioned_cleanup() -> TestResult {
    let mut env = VaultTestEnvironment::new().await?;
    env.start_vault().await?;
    env.setup_vault_transit().await?;
    env.start_rustfs_for_vault().await?;
    env.configure_vault_transit_kms().await?;
    start_kms(&env.base_env).await?;
    assert_configured_status(&env.base_env, "vault-transit", VAULT_KEY_NAME).await?;

    let key_id = create_and_verify_key(&env.base_env).await?;
    assert_ne!(key_id, VAULT_KEY_NAME, "key lifecycle test must create a distinct Vault key");
    assert_versioned_sse_kms_roundtrip_and_cleanup(&env.base_env, &key_id, "kms-vault-configured").await?;
    assert_key_deletion_lifecycle(&env.base_env, &key_id).await?;
    Ok(())
}
