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

use crate::common::{RustFSTestEnvironment, admin_request, init_logging};
use aws_sdk_s3::Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use http::{Method, StatusCode};
use tokio::time::{Duration, sleep, timeout};
use tracing::{debug, info};

fn quota_bytes(value: &serde_json::Value) -> std::io::Result<u64> {
    let invalid = || std::io::Error::new(std::io::ErrorKind::InvalidData, "quota byte count is not an unsigned decimal string");
    let text = value.as_str().ok_or_else(invalid)?;
    text.parse::<u64>().ok().filter(|n| n.to_string() == text).ok_or_else(invalid)
}

/// An unmeasured scanner snapshot does not imply an empty bucket.
fn reported_quota_usage(response: &serde_json::Value) -> std::io::Result<Option<u64>> {
    match (response["usageState"].as_str(), response.get("usedBytes")) {
        (Some("UNKNOWN"), None) => Ok(None),
        (Some("MEASURED"), Some(size)) => quota_bytes(size).map(Some),
        _ => Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "inconsistent quota usage")),
    }
}

/// Test environment setup for quota tests
pub struct QuotaTestEnv {
    pub env: RustFSTestEnvironment,
    management_url: String,
    pub client: Client,
    pub bucket_name: String,
}

impl QuotaTestEnv {
    pub async fn new() -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let bucket_name = format!("quota-test-{}", uuid::Uuid::new_v4());
        let mut env = RustFSTestEnvironment::new_with_management().await?;
        let management_url = env.management_url()?;
        env.start_rustfs_server_with_env(vec![], &[("RUSTFS_SCANNER_CYCLE", "1"), ("RUSTFS_SCANNER_START_DELAY_SECS", "0")])
            .await?;
        let client = env.create_s3_client();

        Ok(Self {
            env,
            management_url,
            client,
            bucket_name,
        })
    }

    pub async fn create_bucket(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.env.create_test_bucket(&self.bucket_name).await?;
        Ok(())
    }

    pub async fn cleanup_bucket(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let objects = self.client.list_objects_v2().bucket(&self.bucket_name).send().await?;
        for object in objects.contents() {
            self.client
                .delete_object()
                .bucket(&self.bucket_name)
                .key(object.key().unwrap_or_default())
                .send()
                .await?;
        }
        self.env.delete_test_bucket(&self.bucket_name).await?;
        Ok(())
    }

    pub async fn set_bucket_quota(&self, quota_bytes: u64) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        self.set_bucket_quota_for(&self.bucket_name, quota_bytes).await
    }

    pub async fn get_bucket_quota(&self) -> Result<Option<u64>, Box<dyn std::error::Error + Send + Sync>> {
        let config = self.config(&self.bucket_name).await?;
        match (config["mode"].as_str(), config.get("limitBytes")) {
            (Some("UNLIMITED"), None) => Ok(None),
            (Some("HARD"), Some(value)) => Ok(Some(quota_bytes(value)?)),
            _ => Err("invalid quota configuration".into()),
        }
    }

    async fn config(&self, bucket: &str) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let path = format!("/rustfs/admin/v5/buckets/{bucket}/quota?view=CONFIG");
        let (status, body) =
            admin_request(&self.management_url, Method::GET, &path, None, &self.env.access_key, &self.env.secret_key).await?;
        if status != StatusCode::OK {
            return Err(format!("quota config read failed: {status} {body}").into());
        }
        let value: serde_json::Value = serde_json::from_str(&body)?;
        if value["name"] != format!("buckets/{bucket}/quota") || value["etag"].as_str().is_none_or(str::is_empty) {
            return Err("missing quota identity or revision".into());
        }
        Ok(value)
    }

    pub async fn clear_bucket_quota(&self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let config = self.config(&self.bucket_name).await?;
        let (status, response) = admin_request(
            &self.management_url,
            Method::POST,
            &format!("/rustfs/admin/v5/buckets/{}/quota:clear", self.bucket_name),
            Some(serde_json::json!({"etag":config["etag"]}).to_string()),
            &self.env.access_key,
            &self.env.secret_key,
        )
        .await?;
        if status != StatusCode::OK {
            return Err(format!("quota clear failed: {status} {response}").into());
        }
        Ok(())
    }

    async fn wait_for_usage_response(
        &self,
        method: Method,
        path: &str,
        body: Option<String>,
        expected_usage: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        let convergence = async {
            loop {
                let (status, response) = admin_request(
                    &self.management_url,
                    method.clone(),
                    path,
                    body.clone(),
                    &self.env.access_key,
                    &self.env.secret_key,
                )
                .await?;
                if status.is_success() {
                    let response: serde_json::Value = serde_json::from_str(&response)?;
                    if let Some(usage) = reported_quota_usage(&response)?
                        && usage == expected_usage
                    {
                        return Ok::<_, Box<dyn std::error::Error + Send + Sync>>(response);
                    }
                } else if status != StatusCode::SERVICE_UNAVAILABLE {
                    return Err(format!("quota usage request failed for {path}: {status} {response}").into());
                }
                sleep(Duration::from_millis(100)).await;
            }
        };
        match timeout(Duration::from_secs(30), convergence).await {
            Ok(result) => result,
            Err(_) => Err(format!("quota usage did not converge to {expected_usage} for {path} within 30 seconds").into()),
        }
    }

    async fn wait_for_bucket_quota_stats(
        &self,
        bucket: &str,
        expected_usage: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.wait_for_usage_response(
            Method::GET,
            &format!("/rustfs/admin/v5/buckets/{bucket}/quotaStats"),
            None,
            expected_usage,
        )
        .await
    }

    async fn wait_for_bucket_quota_check(
        &self,
        operation_type: &str,
        operation_size: u64,
        expected_usage: u64,
    ) -> Result<serde_json::Value, Box<dyn std::error::Error + Send + Sync>> {
        self.wait_for_bucket_quota_stats(&self.bucket_name, expected_usage).await?;
        // The projection takes growth in bytes. A deletion requires no new space.
        let growth = match operation_type {
            "DELETE" => 0,
            "PUT" => operation_size,
            _ => return Err("unsupported quota operation".into()),
        };
        let (status, body) = admin_request(
            &self.management_url,
            Method::POST,
            &format!("/rustfs/admin/v5/buckets/{}/quota:check", self.bucket_name),
            Some(serde_json::json!({"operationSize":growth.to_string()}).to_string()),
            &self.env.access_key,
            &self.env.secret_key,
        )
        .await?;
        if status != StatusCode::OK {
            return Err(format!("quota check failed: {status} {body}").into());
        }
        let check: serde_json::Value = serde_json::from_str(&body)?;
        if check["reason"] == "USAGE_UNKNOWN" || check["allowed"].as_bool().is_none() {
            return Err("quota projection did not report a measured decision".into());
        }
        Ok(check)
    }

    pub async fn upload_object(&self, key: &str, size_bytes: usize) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let data = vec![0u8; size_bytes];
        self.client
            .put_object()
            .bucket(&self.bucket_name)
            .key(key)
            .body(aws_sdk_s3::primitives::ByteStream::from(data))
            .send()
            .await?;
        Ok(())
    }

    pub async fn object_exists(&self, key: &str) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
        match self.client.head_object().bucket(&self.bucket_name).key(key).send().await {
            Ok(_) => Ok(true),
            Err(error) => {
                let status = error.raw_response().map(|response| response.status().as_u16());
                let code = error.as_service_error().and_then(ProvideErrorMetadata::code);
                if status == Some(404) && matches!(code, Some("NotFound" | "NoSuchKey")) {
                    Ok(false)
                } else {
                    Err(error.into())
                }
            }
        }
    }

    async fn wait_for_bucket_usage(&self, expected: u64) -> Result<u64, Box<dyn std::error::Error + Send + Sync>> {
        let stats = self.wait_for_bucket_quota_stats(&self.bucket_name, expected).await?;
        reported_quota_usage(&stats)?.ok_or_else(|| "converged quota usage is missing".into())
    }

    pub async fn set_bucket_quota_for(
        &self,
        bucket: &str,
        quota_bytes: u64,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let quota_path = format!(
            "/rustfs/admin/v5/buckets/{bucket}/quota?updateMask=limitBytes&requestId={}",
            uuid::Uuid::new_v4()
        );
        let config = self.config(bucket).await?;
        let quota_config = serde_json::json!({
            "name":config["name"], "etag":config["etag"], "limitBytes":quota_bytes.to_string()
        })
        .to_string();
        let readiness = async {
            loop {
                let (status, response) = admin_request(
                    &self.management_url,
                    Method::PATCH,
                    &quota_path,
                    Some(quota_config.clone()),
                    &self.env.access_key,
                    &self.env.secret_key,
                )
                .await?;
                if status.is_success() {
                    return Ok::<(), Box<dyn std::error::Error + Send + Sync>>(());
                }
                if status != StatusCode::SERVICE_UNAVAILABLE {
                    return Err(format!("failed to set quota for {bucket}: {status} {response}").into());
                }

                sleep(Duration::from_secs(1)).await;
            }
        };
        match timeout(Duration::from_secs(30), readiness).await {
            Ok(result) => result,
            Err(_) => Err(format!("quota readiness did not converge for {bucket} within 30 seconds").into()),
        }
    }

    /// Upload an object to specific bucket
    pub async fn upload_object_to_bucket(
        &self,
        bucket: &str,
        key: &str,
        size_bytes: usize,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        debug!("Uploading object {} with size {} bytes to bucket {}", key, size_bytes, bucket);

        let data = vec![0u8; size_bytes];

        self.client
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(aws_sdk_s3::primitives::ByteStream::from(data))
            .send()
            .await?;

        info!("Successfully uploaded object: {} ({} bytes) to bucket: {}", key, size_bytes, bucket);
        Ok(())
    }
}

#[cfg(test)]
mod usage_response_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::task::JoinSet;

    #[test]
    fn unknown_usage_is_not_zero() {
        assert_eq!(
            reported_quota_usage(&serde_json::json!({"usageState":"UNKNOWN"})).expect("valid unknown usage"),
            None
        );
        assert_eq!(
            reported_quota_usage(&serde_json::json!({"usageState":"MEASURED","usedBytes":"0"})).expect("known zero usage"),
            Some(0)
        );
    }

    #[test]
    fn missing_or_invalid_usage_is_not_readiness() {
        for response in [
            serde_json::json!({}),
            serde_json::json!({"usageState":"MEASURED","usedBytes": -1}),
            serde_json::json!({"usageState":"MEASURED","usedBytes":0}),
            serde_json::json!({"usageState":"MEASURED","usedBytes": 1.5}),
            serde_json::json!({"usageState":"MEASURED","usedBytes": false}),
            serde_json::json!({"usageState":"UNKNOWN","usedBytes":"0"}),
            serde_json::json!({"usageState":"MEASURED"}),
            serde_json::json!({"usageState":"MEASURED","usedBytes":"-1"}),
            serde_json::json!({"usageState":"MEASURED","usedBytes":"00"}),
        ] {
            let error = reported_quota_usage(&response).expect_err("malformed usage must fail");
            assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        }
    }

    async fn mock_environment(
        responses: Vec<(StatusCode, &'static str)>,
    ) -> Result<(QuotaTestEnv, JoinSet<()>), Box<dyn std::error::Error + Send + Sync>> {
        let listener = TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
        let address = listener.local_addr()?;
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().await.expect("accept quota reporting request");
                let mut request = Vec::new();
                while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    let mut buffer = [0_u8; 1024];
                    let read = stream.read(&mut buffer).await.expect("read reporting request");
                    assert!(read > 0 && request.len() + read <= 8192, "bounded HTTP request headers");
                    request.extend_from_slice(&buffer[..read]);
                }
                let response = format!(
                    "HTTP/1.1 {} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    status.as_u16(),
                    body.len(),
                    body
                );
                stream
                    .write_all(response.as_bytes())
                    .await
                    .expect("write quota reporting response");
                stream.shutdown().await.expect("close reporting response");
            }
        });
        let env = RustFSTestEnvironment::new().await?;
        let client = env.create_s3_client();
        Ok((
            QuotaTestEnv {
                env,
                management_url: format!("http://{address}"),
                client,
                bucket_name: "quota-reporting-fixture".to_owned(),
            },
            tasks,
        ))
    }

    #[tokio::test]
    async fn reporting_waits_for_known_matching_usage_without_selecting_allowed()
    -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (env, mut tasks) = mock_environment(vec![
            (StatusCode::SERVICE_UNAVAILABLE, "unavailable"),
            (StatusCode::OK, r#"{"usageState":"UNKNOWN"}"#),
            (StatusCode::OK, r#"{"usageState":"MEASURED","usedBytes":"1"}"#),
            (StatusCode::OK, r#"{"usageState":"MEASURED","usedBytes":"0","allowed":false}"#),
        ])
        .await?;
        let response = env.wait_for_usage_response(Method::GET, "/reporting", None, 0).await?;
        assert_eq!(response["usedBytes"], "0");
        assert_eq!(response["allowed"], false, "readiness must not select a desired admission outcome");
        timeout(Duration::from_secs(1), tasks.join_next())
            .await?
            .expect("reporting mock task")
            .expect("all responses consumed");
        Ok(())
    }

    #[tokio::test]
    async fn reporting_rejects_malformed_success_instead_of_retrying() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (env, mut tasks) =
            mock_environment(vec![(StatusCode::OK, r#"{"usageState":"MEASURED","usedBytes":"unknown"}"#)]).await?;
        let error = env
            .wait_for_usage_response(Method::GET, "/reporting", None, 0)
            .await
            .expect_err("malformed usage must fail");
        assert!(error.to_string().contains("not an unsigned decimal string"));
        timeout(Duration::from_secs(1), tasks.join_next())
            .await?
            .expect("reporting mock task")
            .expect("response consumed");
        Ok(())
    }

    #[tokio::test]
    async fn reporting_does_not_retry_authorization_failure() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let (env, mut tasks) = mock_environment(vec![(StatusCode::FORBIDDEN, "denied")]).await?;
        let error = env
            .wait_for_usage_response(Method::GET, "/reporting", None, 0)
            .await
            .expect_err("authorization error must fail");
        assert!(error.to_string().contains("403"));
        timeout(Duration::from_secs(1), tasks.join_next())
            .await?
            .expect("reporting mock task")
            .expect("response consumed");
        Ok(())
    }
}

#[cfg(test)]
mod integration_tests {
    use super::*;

    fn assert_error_response(status: StatusCode, body: &str, expected_status: StatusCode, expected_code: &str) {
        assert_eq!(status, expected_status, "unexpected error status: {status} {body}");
        let error: serde_json::Value = serde_json::from_str(body).expect("V5 error envelope");
        assert_eq!(error["error"]["status"], expected_code, "{body}");
    }

    fn assert_quota_rejection<E>(status: Option<u16>, service_error: Option<&E>, error: &impl std::fmt::Debug)
    where
        E: ProvideErrorMetadata + std::fmt::Debug,
    {
        assert_eq!(status, Some(400), "quota rejection must return HTTP 400: {error:?}");
        let service_error = service_error.expect("quota rejection must be an S3 service error");
        assert_eq!(service_error.code(), Some("InvalidRequest"), "unexpected quota error: {error:?}");
        assert!(
            service_error
                .message()
                .is_some_and(|message| message.starts_with("Bucket quota exceeded")),
            "operation must fail specifically at quota admission: {error:?}"
        );
    }

    async fn upload_after_quota_reconciliation(
        env: &QuotaTestEnv,
        key: &str,
        size_bytes: usize,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let upload = async {
            loop {
                let result = env
                    .client
                    .put_object()
                    .bucket(&env.bucket_name)
                    .key(key)
                    .body(aws_sdk_s3::primitives::ByteStream::from(vec![0u8; size_bytes]))
                    .send()
                    .await;
                match result {
                    Ok(_) => break,
                    Err(error) => assert_quota_rejection(
                        error.raw_response().map(|response| response.status().as_u16()),
                        error.as_service_error(),
                        &error,
                    ),
                }
                sleep(Duration::from_secs(1)).await;
            }
        };
        // The durable V1 ledger can retain the old charge for its 30-second reconciliation cooldown.
        timeout(Duration::from_secs(45), upload)
            .await
            .map_err(|_| format!("PUT {key} did not succeed after quota reconciliation within 45 seconds").into())
    }

    async fn assert_put_rejected_by_quota(env: &QuotaTestEnv, key: &str, size_bytes: usize) {
        let error = env
            .client
            .put_object()
            .bucket(&env.bucket_name)
            .key(key)
            .body(aws_sdk_s3::primitives::ByteStream::from(vec![0u8; size_bytes]))
            .send()
            .await
            .expect_err("PUT above quota must be rejected");
        assert_quota_rejection(
            error.raw_response().map(|response| response.status().as_u16()),
            error.as_service_error(),
            &error,
        );
    }

    #[tokio::test]
    async fn test_quota_basic_operations() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        // Create test bucket
        env.create_bucket().await?;

        // Set quota of 1MB
        env.set_bucket_quota(1024 * 1024).await?;

        // Verify quota is set
        let quota = env.get_bucket_quota().await?;
        assert_eq!(quota, Some(1024 * 1024));

        // Upload a 512KB object (should succeed)
        env.upload_object("test1.txt", 512 * 1024).await?;
        assert!(env.object_exists("test1.txt").await?);

        // Upload another 512KB object (should succeed, total 1MB)
        env.upload_object("test2.txt", 512 * 1024).await?;
        assert!(env.object_exists("test2.txt").await?);

        // Try to upload 1KB more (should fail due to quota)
        assert_put_rejected_by_quota(&env, "test3.txt", 1024).await;
        assert!(!env.object_exists("test3.txt").await?);

        // Clean up
        env.clear_bucket_quota().await?;
        env.cleanup_bucket().await?;

        Ok(())
    }

    /// backlog#1336 regression: a PUT that merely declares `Content-Encoding: aws-chunked`
    /// (no SigV4 streaming payload, so no `x-amz-decoded-content-length`) carries an unframed
    /// body whose wire Content-Length is the real object size. Quota admission must use that
    /// length — with and without a hard quota configured — instead of rejecting the request
    /// with 400 UnexpectedContent, and an over-quota aws-chunked PUT must still get the quota
    /// rejection.
    #[tokio::test]
    async fn test_quota_admission_aws_chunked_declared_encoding() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;
        env.create_bucket().await?;

        let put_aws_chunked = |key: &'static str, size_bytes: usize| {
            env.client
                .put_object()
                .bucket(&env.bucket_name)
                .key(key)
                .content_encoding("aws-chunked")
                .body(aws_sdk_s3::primitives::ByteStream::from(vec![0u8; size_bytes]))
                .send()
        };

        // No quota configured: the declared aws-chunked PUT must be admitted.
        put_aws_chunked("no-quota.bin", 512)
            .await
            .expect("declared aws-chunked PUT without quota must succeed");
        assert!(env.object_exists("no-quota.bin").await?);

        // Hard quota configured: a within-quota declared aws-chunked PUT is admitted
        // against its wire Content-Length.
        env.set_bucket_quota(4 * 1024).await?;
        put_aws_chunked("within-quota.bin", 1024)
            .await
            .expect("declared aws-chunked PUT within quota must succeed");
        assert!(env.object_exists("within-quota.bin").await?);

        // An over-quota declared aws-chunked PUT is rejected by quota admission —
        // not with UnexpectedContent.
        let err = put_aws_chunked("over-quota.bin", 16 * 1024)
            .await
            .expect_err("declared aws-chunked PUT over quota must be rejected");
        assert_quota_rejection(
            err.raw_response().map(|response| response.status().as_u16()),
            err.as_service_error(),
            &err,
        );
        assert!(!env.object_exists("over-quota.bin").await?);

        env.clear_bucket_quota().await?;
        env.cleanup_bucket().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_update_and_clear() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        // Set initial quota
        env.set_bucket_quota(512 * 1024).await?;
        assert_eq!(env.get_bucket_quota().await?, Some(512 * 1024));

        // Update quota to larger size
        env.set_bucket_quota(2 * 1024 * 1024).await?;
        assert_eq!(env.get_bucket_quota().await?, Some(2 * 1024 * 1024));

        // Upload 1MB object (should succeed with new quota)
        env.upload_object("large_file.txt", 1024 * 1024).await?;
        assert!(env.object_exists("large_file.txt").await?);

        // Clear quota
        env.clear_bucket_quota().await?;
        assert_eq!(env.get_bucket_quota().await?, None);

        // Upload another large object (should succeed with no quota)
        env.upload_object("unlimited_file.txt", 5 * 1024 * 1024).await?;
        assert!(env.object_exists("unlimited_file.txt").await?);

        env.cleanup_bucket().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_delete_operations() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        // Set quota of 1MB
        env.set_bucket_quota(1024 * 1024).await?;

        // Fill up to quota limit
        env.upload_object("file1.txt", 512 * 1024).await?;
        env.upload_object("file2.txt", 512 * 1024).await?;

        // Delete one file
        env.client
            .delete_object()
            .bucket(&env.bucket_name)
            .key("file1.txt")
            .send()
            .await?;

        assert!(!env.object_exists("file1.txt").await?);

        upload_after_quota_reconciliation(&env, "file3.txt", 256 * 1024).await?;
        assert!(env.object_exists("file3.txt").await?);

        env.cleanup_bucket().await?;

        Ok(())
    }

    /// A recount must still reclaim deleted bytes while other writes keep landing.
    ///
    /// Same-size overwrites admit no growth, but each one reserves and saves the
    /// durable ledger. A recount that discards its scan whenever another write
    /// overlaps it never publishes under this load, so deleted bytes stay charged.
    #[tokio::test]
    async fn test_quota_admits_fitting_put_while_overwrites_continue() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        const KIB: usize = 1024;
        const HOT_KEYS: usize = 4;

        init_logging();
        let env = QuotaTestEnv::new().await?;
        env.create_bucket().await?;
        env.set_bucket_quota(100 * KIB as u64).await?;

        for index in 0..8 {
            env.upload_object(&format!("fill-{index}"), 10 * KIB).await?;
        }
        for index in 0..HOT_KEYS {
            env.upload_object(&format!("hot-{index}"), KIB).await?;
        }

        let stop = Arc::new(AtomicBool::new(false));
        let overwrites = Arc::new(AtomicU64::new(0));
        let mut writers = Vec::with_capacity(HOT_KEYS);
        for index in 0..HOT_KEYS {
            let client = env.client.clone();
            let bucket = env.bucket_name.clone();
            let stop = Arc::clone(&stop);
            let overwrites = Arc::clone(&overwrites);
            writers.push(tokio::spawn(async move {
                let key = format!("hot-{index}");
                while !stop.load(Ordering::Relaxed) {
                    client
                        .put_object()
                        .bucket(&bucket)
                        .key(&key)
                        .body(aws_sdk_s3::primitives::ByteStream::from(vec![0u8; KIB]))
                        .send()
                        .await
                        .map_err(|error| format!("overwrite of {key} failed: {error:?}"))?;
                    overwrites.fetch_add(1, Ordering::Relaxed);
                }
                Ok::<(), String>(())
            }));
        }

        // Deletes give no immediate credit: 34 KiB stays live, the ledger keeps 84 KiB.
        for index in 0..5 {
            env.client
                .delete_object()
                .bucket(&env.bucket_name)
                .key(format!("fill-{index}"))
                .send()
                .await?;
        }

        let overwrites_before = overwrites.load(Ordering::Relaxed);
        let admission = async {
            loop {
                let result = env
                    .client
                    .put_object()
                    .bucket(&env.bucket_name)
                    .key("fit")
                    .body(aws_sdk_s3::primitives::ByteStream::from(vec![0u8; 30 * KIB]))
                    .send()
                    .await;
                match result {
                    Ok(_) => break,
                    Err(error) => assert_quota_rejection(
                        error.raw_response().map(|response| response.status().as_u16()),
                        error.as_service_error(),
                        &error,
                    ),
                }
                sleep(Duration::from_secs(1)).await;
            }
        };
        // Allow the 30-second reconciliation cooldown to elapse more than once.
        let admitted = timeout(Duration::from_secs(90), admission).await;
        let overwrites_during = overwrites.load(Ordering::Relaxed) - overwrites_before;

        // 64 KiB is live now; 40 KiB more exceeds the 100 KiB limit even with an exact count.
        let over_limit = if admitted.is_ok() {
            Some(
                env.client
                    .put_object()
                    .bucket(&env.bucket_name)
                    .key("over")
                    .body(aws_sdk_s3::primitives::ByteStream::from(vec![0u8; 40 * KIB]))
                    .send()
                    .await,
            )
        } else {
            None
        };

        stop.store(true, Ordering::Relaxed);
        for writer in writers {
            writer.await??;
        }

        assert!(
            admitted.is_ok(),
            "a 30 KiB PUT was not admitted within 90 seconds while overwrites continued ({overwrites_during} overwrites)"
        );
        assert!(overwrites_during > 0, "overwrites must stay active while the fitting PUT is retried");
        let error = over_limit
            .expect("over-limit PUT runs after admission")
            .expect_err("PUT above the remaining quota must be rejected");
        assert_quota_rejection(
            error.raw_response().map(|response| response.status().as_u16()),
            error.as_service_error(),
            &error,
        );

        env.cleanup_bucket().await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_quota_usage_tracking() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        // Set quota
        env.set_bucket_quota(2 * 1024 * 1024).await?;

        // Upload some files
        env.upload_object("file1.txt", 512 * 1024).await?;
        env.upload_object("file2.txt", 256 * 1024).await?;

        // Check usage
        let usage = env.wait_for_bucket_usage((512 + 256) * 1024).await?;
        assert_eq!(usage, (512 + 256) * 1024);

        // Delete a file
        env.client
            .delete_object()
            .bucket(&env.bucket_name)
            .key("file1.txt")
            .send()
            .await?;

        // A completed scanner generation releases the conservative quota floor after a delete.
        let updated_usage = env.wait_for_bucket_usage(256 * 1024).await?;
        assert_eq!(updated_usage, 256 * 1024);

        env.cleanup_bucket().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_statistics() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        // Set quota of 2MB
        env.set_bucket_quota(2 * 1024 * 1024).await?;

        // Upload files to use 1.5MB
        env.upload_object("file1.txt", 1024 * 1024).await?;
        env.upload_object("file2.txt", 512 * 1024).await?;

        // Get detailed quota statistics
        let stats = env.wait_for_bucket_quota_stats(&env.bucket_name, (1024 + 512) * 1024).await?;

        assert_eq!(stats["name"], format!("buckets/{}/quotaStats", env.bucket_name));
        let limit = quota_bytes(&stats["limitBytes"])?;
        let used = quota_bytes(&stats["usedBytes"])?;
        assert_eq!(limit, 2 * 1024 * 1024);
        assert_eq!(used, (1024 + 512) * 1024);
        assert_eq!(limit - used, 512 * 1024);
        let usage_percentage = f64::from(u32::try_from(used)?) * 100.0 / f64::from(u32::try_from(limit)?);
        assert!((usage_percentage - 75.0).abs() < 0.1);

        env.cleanup_bucket().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_check_api() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        // Set quota of 1MB
        env.set_bucket_quota(1024 * 1024).await?;

        // Upload 512KB file
        env.upload_object("existing_file.txt", 512 * 1024).await?;

        // Check if we can upload another 512KB (should succeed, exactly fill quota)
        let check_result = env.wait_for_bucket_quota_check("PUT", 512 * 1024, 512 * 1024).await?;
        assert!(check_result.get("allowed").unwrap().as_bool().unwrap());
        assert_eq!(quota_bytes(&check_result["availableBytes"])?, 0);

        // Note: we haven't actually uploaded the second file yet, so usage is still 512KB
        // Check if we can upload 1KB (should succeed - we haven't used the full quota yet)
        let check_result = env.wait_for_bucket_quota_check("PUT", 1024, 512 * 1024).await?;
        assert!(check_result.get("allowed").unwrap().as_bool().unwrap());
        assert_eq!(quota_bytes(&check_result["availableBytes"])?, 523264); // 511 * 1024

        // Check if we can upload 600KB (should fail - would exceed quota)
        let check_result = env.wait_for_bucket_quota_check("PUT", 600 * 1024, 512 * 1024).await?;
        assert!(!check_result.get("allowed").unwrap().as_bool().unwrap());

        // Check delete operation (should always be allowed)
        let check_result = env.wait_for_bucket_quota_check("DELETE", 512 * 1024, 512 * 1024).await?;
        assert!(check_result.get("allowed").unwrap().as_bool().unwrap());

        env.cleanup_bucket().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_multiple_buckets() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        // Create two buckets in the same environment
        let bucket1 = format!("quota-test-{}-1", uuid::Uuid::new_v4());
        let bucket2 = format!("quota-test-{}-2", uuid::Uuid::new_v4());

        env.env.create_test_bucket(&bucket1).await?;
        env.env.create_test_bucket(&bucket2).await?;

        // Set different quotas for each bucket
        env.set_bucket_quota_for(&bucket1, 1024 * 1024).await?; // 1MB
        env.set_bucket_quota_for(&bucket2, 2 * 1024 * 1024).await?; // 2MB

        // Fill first bucket to quota
        env.upload_object_to_bucket(&bucket1, "big_file.txt", 1024 * 1024).await?;

        // Should still be able to upload to second bucket
        env.upload_object_to_bucket(&bucket2, "big_file.txt", 1024 * 1024).await?;
        env.upload_object_to_bucket(&bucket2, "another_file.txt", 512 * 1024).await?;

        // Verify statistics are independent
        let stats1 = env.wait_for_bucket_quota_stats(&bucket1, 1024 * 1024).await?;
        let stats2 = env.wait_for_bucket_quota_stats(&bucket2, (1024 + 512) * 1024).await?;

        assert_eq!(quota_bytes(&stats1["usedBytes"])?, 1024 * 1024);
        assert_eq!(quota_bytes(&stats2["usedBytes"])?, (1024 + 512) * 1024);

        // Clean up
        env.env.delete_test_bucket(&bucket1).await?;
        env.env.delete_test_bucket(&bucket2).await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_error_handling() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        let path = format!("/rustfs/admin/v5/buckets/{}/quota?updateMask=limitBytes", env.bucket_name);
        let config = env.config(&env.bucket_name).await?;
        let update = serde_json::json!({"name":config["name"],"etag":config["etag"],"limitBytes":"1024"}).to_string();
        let (status, body) = admin_request(
            &env.env.url,
            Method::PATCH,
            &path,
            Some(update.clone()),
            &env.env.access_key,
            &env.env.secret_key,
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "quota write on the data listener: {body}");
        assert!(!body.contains("<html"), "data listener returned Console HTML");
        assert_eq!(env.get_bucket_quota().await?, None, "wrong-port write changed quota state");
        let (status, body) = admin_request(
            &env.management_url,
            Method::PATCH,
            &path,
            Some(update.clone()),
            &env.env.access_key,
            &env.env.secret_key,
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "quota write on the management listener: {body}");
        assert_eq!(env.get_bucket_quota().await?, Some(1024));
        let (status, body) = admin_request(
            &env.management_url,
            Method::PATCH,
            &path,
            Some(update),
            &env.env.access_key,
            &env.env.secret_key,
        )
        .await?;
        assert_error_response(status, &body, StatusCode::CONFLICT, "ABORTED");
        let mut invalid = env.config(&env.bucket_name).await?;
        invalid["mode"] = serde_json::json!("SOFT");
        let (status, body) = admin_request(
            &env.management_url,
            Method::PATCH,
            &path,
            Some(invalid.to_string()),
            &env.env.access_key,
            &env.env.secret_key,
        )
        .await?;
        assert_error_response(status, &body, StatusCode::BAD_REQUEST, "INVALID_ARGUMENT");
        let (status, body) = admin_request(
            &env.management_url,
            Method::GET,
            "/rustfs/admin/v5/buckets/non-existent-bucket/quota",
            None,
            &env.env.access_key,
            &env.env.secret_key,
        )
        .await?;
        assert_error_response(status, &body, StatusCode::NOT_FOUND, "NOT_FOUND");

        env.cleanup_bucket().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_http_endpoints() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        assert_eq!(env.get_bucket_quota().await?, None);
        env.set_bucket_quota(1048576).await?;
        assert_eq!(env.get_bucket_quota().await?, Some(1048576));
        env.upload_object("projection", 1024).await?;
        let stats = env.wait_for_bucket_quota_stats(&env.bucket_name, 1024).await?;
        assert_eq!(stats["limitBytes"], "1048576");
        let check = env.wait_for_bucket_quota_check("PUT", 1024, 1024).await?;
        assert_eq!(check["allowed"], true);
        assert_eq!(check["availableBytes"], "1046528");
        env.clear_bucket_quota().await?;
        assert_eq!(env.get_bucket_quota().await?, None);
        let config = env.config(&env.bucket_name).await?;
        let invalid = serde_json::json!({"name":config["name"],"etag":config["etag"],"limitBytes":"1024","mode":"SOFT"});
        let (status, body) = admin_request(
            &env.management_url,
            Method::PATCH,
            &format!("/rustfs/admin/v5/buckets/{}/quota?updateMask=limitBytes", env.bucket_name),
            Some(invalid.to_string()),
            &env.env.access_key,
            &env.env.secret_key,
        )
        .await?;
        assert_error_response(status, &body, StatusCode::BAD_REQUEST, "INVALID_ARGUMENT");

        env.cleanup_bucket().await?;

        Ok(())
    }

    /// Test that a normal user with `readwrite` policy can read quota but cannot set/clear quota.
    #[tokio::test]
    async fn test_quota_normal_user_permissions() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;
        env.create_bucket().await?;

        // Admin sets quota first
        env.set_bucket_quota(1024 * 1024).await?;

        // Create a normal user via admin API
        let normal_ak = "normaluser";
        let normal_sk = "normaluser123";
        let (status, body) = admin_request(
            &env.management_url,
            Method::POST,
            &format!("/rustfs/admin/v5/users?userId={normal_ak}"),
            Some(serde_json::json!({"secretKey":normal_sk}).to_string()),
            &env.env.access_key,
            &env.env.secret_key,
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        crate::common::set_user_policies(&env.env, normal_ak, &["readwrite"]).await?;
        let path = format!("/rustfs/admin/v5/buckets/{}/quota", env.bucket_name);
        for read in [&path, &format!("{path}Stats")] {
            let (status, body) = admin_request(&env.management_url, Method::GET, read, None, normal_ak, normal_sk).await?;
            assert_eq!(status, StatusCode::OK, "{body}");
            let info: serde_json::Value = serde_json::from_str(&body)?;
            assert_eq!(quota_bytes(&info["limitBytes"])?, 1024 * 1024);
        }
        let config = env.config(&env.bucket_name).await?;
        for (method, url, payload) in [
            (
                Method::PATCH,
                format!("{path}?updateMask=limitBytes"),
                serde_json::json!({"name":config["name"],"etag":config["etag"],"limitBytes":"2048"}),
            ),
            (Method::POST, format!("{path}:clear"), serde_json::json!({"etag":config["etag"]})),
        ] {
            let (status, body) =
                admin_request(&env.management_url, method, &url, Some(payload.to_string()), normal_ak, normal_sk).await?;
            assert_error_response(status, &body, StatusCode::FORBIDDEN, "PERMISSION_DENIED");
        }
        assert_eq!(env.get_bucket_quota().await?, Some(1024 * 1024));
        env.cleanup_bucket().await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_quota_copy_operations() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        // Set quota of 2MB
        env.set_bucket_quota(2 * 1024 * 1024).await?;

        // Upload initial file
        env.upload_object("original.txt", 1024 * 1024).await?;

        // Copy file - should succeed (1MB each, total 2MB)
        env.client
            .copy_object()
            .bucket(&env.bucket_name)
            .key("copy1.txt")
            .copy_source(format!("{}/{}", env.bucket_name, "original.txt"))
            .send()
            .await?;

        assert!(env.object_exists("copy1.txt").await?);

        // Try to copy again - should fail (1.5MB each, total 3MB > 2MB quota)
        let copy_result = env
            .client
            .copy_object()
            .bucket(&env.bucket_name)
            .key("copy2.txt")
            .copy_source(format!("{}/{}", env.bucket_name, "original.txt"))
            .send()
            .await;

        let copy_error = copy_result.expect_err("copy above quota must be rejected");
        assert_quota_rejection(
            copy_error.raw_response().map(|response| response.status().as_u16()),
            copy_error.as_service_error(),
            &copy_error,
        );
        assert!(!env.object_exists("copy2.txt").await?);

        env.cleanup_bucket().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_batch_delete() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        // Set quota of 2MB
        env.set_bucket_quota(2 * 1024 * 1024).await?;

        // Upload files to fill quota
        env.upload_object("file1.txt", 1024 * 1024).await?;
        env.upload_object("file2.txt", 1024 * 1024).await?;

        // Verify quota is full
        assert_put_rejected_by_quota(&env, "file3.txt", 1024).await;

        // Delete multiple objects using batch delete
        let objects = vec![
            aws_sdk_s3::types::ObjectIdentifier::builder()
                .key("file1.txt")
                .build()
                .unwrap(),
            aws_sdk_s3::types::ObjectIdentifier::builder()
                .key("file2.txt")
                .build()
                .unwrap(),
        ];

        let delete_result = env
            .client
            .delete_objects()
            .bucket(&env.bucket_name)
            .delete(
                aws_sdk_s3::types::Delete::builder()
                    .set_objects(Some(objects))
                    // Quiet mode hides successful entries, so the batch must be
                    // verbose for the assertion on the deleted list below.
                    .quiet(false)
                    .build()
                    .unwrap(),
            )
            .send()
            .await?;

        assert!(
            delete_result.errors().is_empty(),
            "batch delete must not report errors: {:?}",
            delete_result.errors()
        );
        assert_eq!(delete_result.deleted().len(), 2);

        upload_after_quota_reconciliation(&env, "file3.txt", 256 * 1024).await?;
        assert!(env.object_exists("file3.txt").await?);

        env.cleanup_bucket().await?;

        Ok(())
    }

    #[tokio::test]
    async fn test_quota_multipart_upload() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        init_logging();
        let env = QuotaTestEnv::new().await?;

        env.create_bucket().await?;

        // Set quota of 10MB
        env.set_bucket_quota(10 * 1024 * 1024).await?;

        let key = "multipart_test.txt";
        let part_size = 5 * 1024 * 1024; // 5MB minimum per part (S3 requirement)

        // Test 1: Multipart upload within quota (single 5MB part)
        let create_result = env
            .client
            .create_multipart_upload()
            .bucket(&env.bucket_name)
            .key(key)
            .send()
            .await?;

        let upload_id = create_result.upload_id().unwrap();

        // Upload single 5MB part (S3 allows single part with any size ≥ 5MB for the only part)
        let part_data = vec![1u8; part_size];
        let part_result = env
            .client
            .upload_part()
            .bucket(&env.bucket_name)
            .key(key)
            .upload_id(upload_id)
            .part_number(1)
            .body(aws_sdk_s3::primitives::ByteStream::from(part_data))
            .send()
            .await?;

        let uploaded_parts = vec![
            aws_sdk_s3::types::CompletedPart::builder()
                .part_number(1)
                .e_tag(part_result.e_tag().unwrap())
                .build(),
        ];

        env.client
            .complete_multipart_upload()
            .bucket(&env.bucket_name)
            .key(key)
            .upload_id(upload_id)
            .multipart_upload(
                aws_sdk_s3::types::CompletedMultipartUpload::builder()
                    .set_parts(Some(uploaded_parts))
                    .build(),
            )
            .send()
            .await?;

        assert!(env.object_exists(key).await?);

        // Test 2: Multipart upload exceeds quota (should fail)
        // Upload 6MB filler (total now: 5MB + 6MB = 11MB > 10MB quota)
        assert_put_rejected_by_quota(&env, "filler.txt", 6 * 1024 * 1024).await;

        // Verify filler doesn't exist
        assert!(!env.object_exists("filler.txt").await?);

        // Now try a multipart upload that exceeds quota
        // Current usage: 5MB (from Test 1), quota: 10MB
        // Trying to upload 6MB via multipart → should fail

        let create_result2 = env
            .client
            .create_multipart_upload()
            .bucket(&env.bucket_name)
            .key("over_quota.txt")
            .send()
            .await?;

        let upload_id2 = create_result2.upload_id().unwrap();

        let mut uploaded_parts2 = vec![];
        for part_num in 1..=2 {
            let part_data = vec![part_num as u8; part_size];
            let part_result = env
                .client
                .upload_part()
                .bucket(&env.bucket_name)
                .key("over_quota.txt")
                .upload_id(upload_id2)
                .part_number(part_num)
                .body(aws_sdk_s3::primitives::ByteStream::from(part_data))
                .send()
                .await?;

            uploaded_parts2.push(
                aws_sdk_s3::types::CompletedPart::builder()
                    .part_number(part_num)
                    .e_tag(part_result.e_tag().unwrap())
                    .build(),
            );
        }

        let complete_result = env
            .client
            .complete_multipart_upload()
            .bucket(&env.bucket_name)
            .key("over_quota.txt")
            .upload_id(upload_id2)
            .multipart_upload(
                aws_sdk_s3::types::CompletedMultipartUpload::builder()
                    .set_parts(Some(uploaded_parts2))
                    .build(),
            )
            .send()
            .await;

        let complete_error = complete_result.expect_err("multipart completion above quota must be rejected");
        assert_quota_rejection(
            complete_error.raw_response().map(|response| response.status().as_u16()),
            complete_error.as_service_error(),
            &complete_error,
        );
        assert!(!env.object_exists("over_quota.txt").await?);

        let staged_parts = env
            .client
            .list_parts()
            .bucket(&env.bucket_name)
            .key("over_quota.txt")
            .upload_id(upload_id2)
            .send()
            .await?;
        assert_eq!(staged_parts.parts().len(), 2, "quota rejection must preserve the multipart upload");
        env.client
            .abort_multipart_upload()
            .bucket(&env.bucket_name)
            .key("over_quota.txt")
            .upload_id(upload_id2)
            .send()
            .await?;

        env.cleanup_bucket().await?;

        Ok(())
    }
}
