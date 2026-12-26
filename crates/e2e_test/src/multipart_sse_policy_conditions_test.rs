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

//! E2E: `s3:x-amz-server-side-encryption` on a `PutObject` policy enforces the
//! request header at single PUT and multipart initiation, then evaluates later
//! multipart requests from the upload's persisted managed encryption metadata
//! (`rustfs/rustfs#10519`).

use crate::common::{
    AdminTransport, RustFSTestEnvironment, admin_add_canned_policy_via, admin_attach_user_policy_via, admin_create_user,
    admin_ok, init_logging,
};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::http::HttpResponse;
use aws_sdk_s3::error::{ProvideErrorMetadata, SdkError};
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{
    BucketVersioningStatus, CompletedMultipartUpload, CompletedPart, ServerSideEncryption, ServerSideEncryptionByDefault,
    ServerSideEncryptionConfiguration, ServerSideEncryptionRule, VersioningConfiguration,
};
use tracing::info;
use uuid::Uuid;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;

const SSE_S3_MASTER_KEY_ENV: &str = "RUSTFS_SSE_S3_MASTER_KEY";
const FIRST_PART_LEN: usize = 6 * 1024 * 1024;

fn local_sse_master_key_value() -> String {
    base64_simd::STANDARD.encode_to_string([0x42u8; 32])
}

fn assert_s3_error<T: std::fmt::Debug, E: ProvideErrorMetadata + std::fmt::Debug>(
    result: Result<T, SdkError<E, HttpResponse>>,
    code: &str,
    status: u16,
    context: &str,
) {
    let err = result.expect_err(context);
    assert_eq!(
        err.as_service_error().and_then(ProvideErrorMetadata::code),
        Some(code),
        "{context}: {err:?}"
    );
    assert_eq!(
        err.raw_response().map(|response| response.status().as_u16()),
        Some(status),
        "{context}: {err:?}"
    );
}

async fn admin_add_and_attach_policy(
    env: &RustFSTestEnvironment,
    policy_name: &str,
    policy_json: &str,
    username: &str,
) -> TestResult {
    let admin = env.management_url()?;
    admin_add_canned_policy_via(AdminTransport::Signed, &admin, &env.access_key, &env.secret_key, policy_name, policy_json)
        .await?;
    admin_attach_user_policy_via(AdminTransport::Signed, &admin, &env.access_key, &env.secret_key, policy_name, username).await
}

async fn create_service_account(
    env: &RustFSTestEnvironment,
    parent: &str,
) -> Result<(String, String), Box<dyn std::error::Error + Send + Sync>> {
    let body = serde_json::json!({ "targetUser": parent }).to_string();
    let response = admin_ok(env, http::Method::PUT, "/rustfs/admin/v3/add-service-accounts", Some(body)).await?;
    let response: serde_json::Value = serde_json::from_str(&response)?;
    let credentials = response
        .get("credentials")
        .ok_or("service account response should contain credentials")?;
    let access_key = credentials
        .get("accessKey")
        .and_then(serde_json::Value::as_str)
        .ok_or("service account response should contain credentials.accessKey")?
        .to_owned();
    let secret_key = credentials
        .get("secretKey")
        .and_then(serde_json::Value::as_str)
        .ok_or("service account response should contain credentials.secretKey")?
        .to_owned();
    Ok((access_key, secret_key))
}

fn bucket_policy_with_conditional_put(principal: Option<&str>, bucket: &str, prefix: &str) -> String {
    let resource = format!("arn:aws:s3:::{bucket}/{prefix}*");
    let mut put_statement = serde_json::json!({
        "Effect": "Allow",
        "Action": ["s3:PutObject"],
        "Resource": [resource],
        "Condition": { "StringEquals": { "s3:x-amz-server-side-encryption": "AES256" } }
    });
    let mut get_statement = serde_json::json!({
        "Effect": "Allow",
        "Action": ["s3:GetObject"],
        "Resource": [resource]
    });
    if let Some(user) = principal {
        let principal = serde_json::json!({ "AWS": [user] });
        put_statement["Principal"] = principal.clone();
        get_statement["Principal"] = principal;
    }
    serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [put_statement, get_statement]
    })
    .to_string()
}

async fn create_encrypted_bucket(admin: &Client, bucket: &str) -> TestResult {
    admin.create_bucket().bucket(bucket).send().await?;
    admin
        .put_bucket_versioning()
        .bucket(bucket)
        .versioning_configuration(
            VersioningConfiguration::builder()
                .status(BucketVersioningStatus::Enabled)
                .build(),
        )
        .send()
        .await?;
    let encryption_config = ServerSideEncryptionConfiguration::builder()
        .rules(
            ServerSideEncryptionRule::builder()
                .apply_server_side_encryption_by_default(
                    ServerSideEncryptionByDefault::builder()
                        .sse_algorithm(ServerSideEncryption::Aes256)
                        .build()
                        .expect("default encryption rule should build"),
                )
                .build(),
        )
        .build()
        .expect("bucket encryption config should build");
    admin
        .put_bucket_encryption()
        .bucket(bucket)
        .server_side_encryption_configuration(encryption_config)
        .send()
        .await?;
    Ok(())
}

async fn run_encrypted_multipart_flow(
    client: &Client,
    bucket: &str,
    key_prefix: &str,
    source_key: &str,
    source_bytes: &[u8],
) -> TestResult {
    let single_key = format!("{key_prefix}single.bin");
    let single_body: &[u8] = b"single encrypted put";
    assert_s3_error(
        client
            .put_object()
            .bucket(bucket)
            .key(&single_key)
            .body(ByteStream::from_static(single_body))
            .send()
            .await,
        "AccessDenied",
        403,
        "headerless PutObject must not satisfy the SSE condition",
    );
    assert_s3_error(
        client
            .create_multipart_upload()
            .bucket(bucket)
            .key(format!("{key_prefix}unencrypted.bin"))
            .send()
            .await,
        "AccessDenied",
        403,
        "headerless CreateMultipartUpload must not satisfy the SSE condition",
    );

    let put = client
        .put_object()
        .bucket(bucket)
        .key(&single_key)
        .server_side_encryption(ServerSideEncryption::Aes256)
        .body(ByteStream::from_static(single_body))
        .send()
        .await?;
    assert_eq!(
        put.server_side_encryption().map(|value| value.as_str()),
        Some("AES256"),
        "explicitly encrypted PutObject should be stored with SSE-S3"
    );
    let head = client.head_object().bucket(bucket).key(&single_key).send().await?;
    assert_eq!(
        head.server_side_encryption().map(|value| value.as_str()),
        Some("AES256"),
        "HEAD of explicitly encrypted PutObject should report SSE-S3"
    );
    let stored = client.get_object().bucket(bucket).key(&single_key).send().await?;
    let stored_body = stored.body.collect().await?.into_bytes();
    assert_eq!(
        stored_body.as_ref(),
        single_body,
        "explicitly encrypted PutObject should read back unchanged"
    );

    let multipart_key = format!("{key_prefix}multipart.bin");
    let created = client
        .create_multipart_upload()
        .bucket(bucket)
        .key(&multipart_key)
        .server_side_encryption(ServerSideEncryption::Aes256)
        .send()
        .await?;
    assert_eq!(
        created.server_side_encryption().map(|value| value.as_str()),
        Some("AES256"),
        "encrypted multipart initiation should report SSE-S3"
    );
    let upload_id = created.upload_id().ok_or("missing upload id")?.to_string();

    let part1_bytes = vec![0x5Au8; FIRST_PART_LEN];
    let part1 = client
        .upload_part()
        .bucket(bucket)
        .key(&multipart_key)
        .upload_id(&upload_id)
        .part_number(1)
        .body(ByteStream::from(part1_bytes.clone()))
        .send()
        .await?;
    let part1_etag = part1.e_tag().ok_or("missing ETag on UploadPart response")?.to_string();

    let copied = client
        .upload_part_copy()
        .bucket(bucket)
        .key(&multipart_key)
        .upload_id(&upload_id)
        .part_number(2)
        .copy_source(format!("{bucket}/{source_key}"))
        .send()
        .await?;
    let part2_etag = copied
        .copy_part_result()
        .and_then(|result| result.e_tag())
        .ok_or("missing ETag on UploadPartCopy result")?
        .to_string();

    let completed = CompletedMultipartUpload::builder()
        .parts(CompletedPart::builder().part_number(1).set_e_tag(Some(part1_etag)).build())
        .parts(CompletedPart::builder().part_number(2).set_e_tag(Some(part2_etag)).build())
        .build();
    let completion = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(&multipart_key)
        .upload_id(&upload_id)
        .multipart_upload(completed.clone())
        .send()
        .await?;
    assert_eq!(
        completion.server_side_encryption().map(|value| value.as_str()),
        Some("AES256"),
        "completed multipart object should report SSE-S3"
    );
    let retried = client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(&multipart_key)
        .upload_id(&upload_id)
        .multipart_upload(completed)
        .send()
        .await?;
    assert_eq!(
        retried.server_side_encryption().map(|value| value.as_str()),
        Some("AES256"),
        "idempotent completion retry should stay authorized and report SSE-S3"
    );
    assert_eq!(
        retried.e_tag(),
        completion.e_tag(),
        "idempotent completion retry should return the same ETag"
    );

    let head = client.head_object().bucket(bucket).key(&multipart_key).send().await?;
    assert_eq!(
        head.server_side_encryption().map(|value| value.as_str()),
        Some("AES256"),
        "HEAD of completed multipart object should report SSE-S3"
    );

    let start = FIRST_PART_LEN - 8;
    let end = FIRST_PART_LEN + 7;
    let ranged = client
        .get_object()
        .bucket(bucket)
        .key(&multipart_key)
        .range(format!("bytes={start}-{end}"))
        .send()
        .await?;
    let ranged_body = ranged.body.collect().await?.into_bytes();
    let mut expected = Vec::with_capacity(end - start + 1);
    expected.extend_from_slice(&part1_bytes[start..]);
    expected.extend_from_slice(&source_bytes[..end - FIRST_PART_LEN + 1]);
    assert_eq!(
        ranged_body.as_ref(),
        expected.as_slice(),
        "ranged read across the part boundary should return the original bytes"
    );
    Ok(())
}

#[tokio::test]
async fn test_sse_s3_put_object_condition_allows_encrypted_multipart_after_initiation() -> TestResult {
    init_logging();
    let mut env = RustFSTestEnvironment::new_with_management().await?;
    let master_key = local_sse_master_key_value();
    env.start_rustfs_server_with_env(vec![], &[(SSE_S3_MASTER_KEY_ENV, master_key.as_str())])
        .await?;
    let admin = env.create_s3_client();
    let suffix = Uuid::new_v4();
    let source_key = "tasks/source.bin";
    let source_bytes = vec![0x33u8; 1024];

    let user = format!("e2emppsse-{suffix}");
    let user_secret = "longSecretKeyForMpuSsePolicy1!";
    let policy_name = format!("e2e-mpu-sse-pol-{suffix}");
    let bucket = format!("e2e-mpu-sse-bkt-{suffix}");
    admin_create_user(&env, &user, user_secret).await?;
    admin_add_and_attach_policy(&env, &policy_name, &bucket_policy_with_conditional_put(None, &bucket, "tasks/"), &user).await?;
    create_encrypted_bucket(&admin, &bucket).await?;
    admin
        .put_object()
        .bucket(&bucket)
        .key(source_key)
        .body(ByteStream::from(source_bytes.clone()))
        .send()
        .await?;

    let user_client = env.create_s3_client_with_credentials(&user, user_secret);
    run_encrypted_multipart_flow(&user_client, &bucket, "tasks/iam-", source_key, &source_bytes).await?;

    let (service_access_key, service_secret_key) = create_service_account(&env, &user).await?;
    let service_client = env.create_s3_client_with_credentials(&service_access_key, &service_secret_key);
    run_encrypted_multipart_flow(&service_client, &bucket, "tasks/service-account-", source_key, &source_bytes).await?;

    let bucket_policy_user = format!("e2emppssebp-{suffix}");
    let bucket_policy_user_secret = "longSecretKeyForMpuSsePolicy2!";
    let bucket_policy_bucket = format!("e2e-mpu-sse-bp-bkt-{suffix}");
    admin_create_user(&env, &bucket_policy_user, bucket_policy_user_secret).await?;
    create_encrypted_bucket(&admin, &bucket_policy_bucket).await?;
    let policy = bucket_policy_with_conditional_put(Some(&bucket_policy_user), &bucket_policy_bucket, "tasks/");
    admin
        .put_bucket_policy()
        .bucket(&bucket_policy_bucket)
        .policy(policy)
        .send()
        .await?;
    admin
        .put_object()
        .bucket(&bucket_policy_bucket)
        .key(source_key)
        .body(ByteStream::from(source_bytes.clone()))
        .send()
        .await?;

    let bucket_policy_client = env.create_s3_client_with_credentials(&bucket_policy_user, bucket_policy_user_secret);
    run_encrypted_multipart_flow(
        &bucket_policy_client,
        &bucket_policy_bucket,
        "tasks/bucket-policy-",
        source_key,
        &source_bytes,
    )
    .await?;

    info!("test_sse_s3_put_object_condition_allows_encrypted_multipart_after_initiation passed");
    Ok(())
}
