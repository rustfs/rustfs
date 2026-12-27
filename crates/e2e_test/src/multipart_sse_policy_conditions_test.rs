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
    admin_add_canned_policy_via(
        AdminTransport::Signed,
        &env.url,
        &env.access_key,
        &env.secret_key,
        policy_name,
        policy_json,
    )
    .await?;
    admin_attach_user_policy_via(AdminTransport::Signed, &env.url, &env.access_key, &env.secret_key, policy_name, username).await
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

fn bucket_policy_with_sse_kms_conditions(bucket: &str, prefix: &str, kms_key_id: &str) -> String {
    let resource = format!("arn:aws:s3:::{bucket}/{prefix}*");
    let direct_resource = format!("arn:aws:s3:::{bucket}/direct/*");
    let bucket_key_only_resource = format!("arn:aws:s3:::{bucket}/bucket-key-only/*");
    serde_json::json!({
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Action": ["s3:PutObject"],
                "Resource": [resource],
                "Condition": {
                    "StringEquals": {
                        "s3:x-amz-server-side-encryption": "aws:kms",
                        "s3:x-amz-server-side-encryption-aws-kms-key-id": kms_key_id,
                        "s3:x-amz-server-side-encryption-bucket-key-enabled": "true"
                    }
                }
            },
            {
                "Effect": "Allow",
                "Action": ["s3:PutObject"],
                "Resource": [direct_resource],
                "Condition": {
                    "StringEquals": {
                        "s3:x-amz-server-side-encryption": "aws:kms",
                        "s3:x-amz-server-side-encryption-aws-kms-key-id": kms_key_id,
                        "s3:x-amz-server-side-encryption-bucket-key-enabled": "false"
                    }
                }
            },
            {
                "Effect": "Allow",
                "Action": ["s3:PutObject"],
                "Resource": [bucket_key_only_resource],
                "Condition": {
                    "StringEquals": {
                        "s3:x-amz-server-side-encryption-bucket-key-enabled": "true"
                    }
                }
            },
            {
                "Effect": "Allow",
                "Action": ["s3:GetObject"],
                "Resource": [resource]
            }
        ]
    })
    .to_string()
}

async fn send_presigned_put(
    base_url: &str,
    bucket: &str,
    key: &str,
    query: &str,
    access_key: &str,
    secret_key: &str,
) -> Result<reqwest::Response, Box<dyn std::error::Error + Send + Sync>> {
    let presign_uri: http::Uri = format!("{}/{bucket}/{key}?{query}", base_url.trim_end_matches('/')).parse()?;
    let authority = presign_uri.authority().ok_or("presigned URI authority")?.as_str().to_owned();
    let presign_template = http::Request::builder()
        .method(http::Method::PUT)
        .uri(&presign_uri)
        .header(http::header::HOST, authority)
        .body(())
        .map_err(|err| format!("build presign template: {err}"))?;
    let presigned = rustfs_signer::try_pre_sign_v4(
        presign_template,
        access_key,
        secret_key,
        "",
        "us-east-1",
        600,
        time::OffsetDateTime::now_utc(),
    )
    .map_err(|err| format!("presign PUT: {err}"))?;
    Ok(crate::common::local_http_client()
        .put(presigned.uri().to_string())
        .body("presigned bucket key")
        .send()
        .await?)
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
    let mut env = RustFSTestEnvironment::new().await?;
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

    // SSE-KMS bucket keys: later multipart requests evaluate both SSE-KMS condition keys
    // from the upload metadata, and a presigned request hoisted into the query applies them.
    // Bucket Keys are only honored by the Vault Transit backend with the write switch on.
    let mut kms_env = crate::kms::common::VaultTestEnvironment::new().await?;
    kms_env.start_vault().await?;
    kms_env.setup_vault_transit().await?;
    kms_env
        .base_env
        .start_rustfs_server_with_env(vec![], &[("RUSTFS_SSE_KMS_BUCKET_KEYS_ENABLE", "true")])
        .await?;
    kms_env.configure_vault_transit_kms().await?;
    crate::kms::common::start_kms(&kms_env.base_env).await?;
    crate::kms::common::wait_for_kms_ready(&kms_env.base_env).await?;
    let kms_key_id = crate::kms::common::VAULT_KEY_NAME.to_string();
    let kms_admin = kms_env.base_env.create_s3_client();
    let kms_user = format!("e2emmpssekms-{suffix}");
    let kms_user_secret = "longSecretKeyForMpuSseKmsConditions1!";
    let kms_policy_name = format!("e2e-mpu-ssekms-pol-{suffix}");
    let kms_bucket = format!("e2e-mpu-ssekms-bkt-{suffix}");
    admin_create_user(&kms_env.base_env, &kms_user, kms_user_secret).await?;
    let kms_policy = bucket_policy_with_sse_kms_conditions(&kms_bucket, "tasks/", &kms_key_id);
    admin_add_and_attach_policy(&kms_env.base_env, &kms_policy_name, &kms_policy, &kms_user).await?;
    kms_admin.create_bucket().bucket(&kms_bucket).send().await?;
    kms_admin
        .put_object()
        .bucket(&kms_bucket)
        .key(source_key)
        .body(ByteStream::from(source_bytes.clone()))
        .send()
        .await?;
    let kms_client = kms_env.base_env.create_s3_client_with_credentials(&kms_user, kms_user_secret);

    assert_s3_error(
        kms_client
            .put_object()
            .bucket(&kms_bucket)
            .key("tasks/denied.bin")
            .body(ByteStream::from_static(b"x"))
            .send()
            .await,
        "AccessDenied",
        403,
        "a headerless PutObject must not satisfy the SSE-KMS conditions",
    );
    let kms_put = kms_client
        .put_object()
        .bucket(&kms_bucket)
        .key("tasks/put.bin")
        .server_side_encryption(ServerSideEncryption::AwsKms)
        .ssekms_key_id(&kms_key_id)
        .bucket_key_enabled(true)
        .body(ByteStream::from_static(b"bucket key put"))
        .send()
        .await?;
    assert_eq!(
        kms_put.bucket_key_enabled(),
        Some(true),
        "PutObject with the bucket-key header should store the bucket-key setting"
    );
    let kms_copy = kms_client
        .copy_object()
        .bucket(&kms_bucket)
        .key("tasks/copy.bin")
        .copy_source(format!("{kms_bucket}/{source_key}"))
        .server_side_encryption(ServerSideEncryption::AwsKms)
        .ssekms_key_id(&kms_key_id)
        .bucket_key_enabled(true)
        .send()
        .await?;
    assert_eq!(
        kms_copy.bucket_key_enabled(),
        Some(true),
        "CopyObject with the bucket-key header should store the bucket-key setting"
    );

    let kms_multipart_key = "tasks/kms-multipart.bin";
    let created = kms_client
        .create_multipart_upload()
        .bucket(&kms_bucket)
        .key(kms_multipart_key)
        .server_side_encryption(ServerSideEncryption::AwsKms)
        .ssekms_key_id(&kms_key_id)
        .bucket_key_enabled(true)
        .send()
        .await?;
    assert_eq!(created.bucket_key_enabled(), Some(true), "initiation should report the bucket key");
    let upload_id = created.upload_id().ok_or("missing KMS upload id")?.to_string();
    let part = kms_client
        .upload_part()
        .bucket(&kms_bucket)
        .key(kms_multipart_key)
        .upload_id(&upload_id)
        .part_number(1)
        .body(ByteStream::from(vec![0x5Au8; FIRST_PART_LEN]))
        .send()
        .await?;
    let part_etag = part.e_tag().ok_or("missing ETag on KMS UploadPart response")?.to_string();
    let copied_part = kms_client
        .upload_part_copy()
        .bucket(&kms_bucket)
        .key(kms_multipart_key)
        .upload_id(&upload_id)
        .part_number(2)
        .copy_source(format!("{kms_bucket}/{source_key}"))
        .send()
        .await?;
    let copied_etag = copied_part
        .copy_part_result()
        .and_then(|result| result.e_tag())
        .ok_or("missing ETag on KMS UploadPartCopy result")?
        .to_string();
    let kms_completed = CompletedMultipartUpload::builder()
        .parts(CompletedPart::builder().part_number(1).set_e_tag(Some(part_etag)).build())
        .parts(CompletedPart::builder().part_number(2).set_e_tag(Some(copied_etag)).build())
        .build();
    let kms_completion = kms_client
        .complete_multipart_upload()
        .bucket(&kms_bucket)
        .key(kms_multipart_key)
        .upload_id(&upload_id)
        .multipart_upload(kms_completed)
        .send()
        .await?;
    assert_eq!(
        kms_completion.bucket_key_enabled(),
        Some(true),
        "later multipart requests must evaluate the bucket-key and KMS key conditions from the upload"
    );
    assert_eq!(kms_completion.ssekms_key_id(), Some(kms_key_id.as_str()));

    let direct_key = "direct/no-bucket-key.bin";
    assert_s3_error(
        kms_client
            .create_multipart_upload()
            .bucket(&kms_bucket)
            .key(direct_key)
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .ssekms_key_id(&kms_key_id)
            .send()
            .await,
        "AccessDenied",
        403,
        "a bucket-key policy requiring false must reject an omitted bucket-key header",
    );
    let direct_created = kms_client
        .create_multipart_upload()
        .bucket(&kms_bucket)
        .key(direct_key)
        .server_side_encryption(ServerSideEncryption::AwsKms)
        .ssekms_key_id(&kms_key_id)
        .bucket_key_enabled(false)
        .send()
        .await?;
    let direct_upload_id = direct_created.upload_id().ok_or("missing direct upload id")?.to_string();
    let direct_part = kms_client
        .upload_part()
        .bucket(&kms_bucket)
        .key(direct_key)
        .upload_id(&direct_upload_id)
        .part_number(1)
        .body(ByteStream::from_static(b"direct bucket-key disabled"))
        .send()
        .await?;
    let direct_etag = direct_part.e_tag().ok_or("missing ETag on direct UploadPart")?.to_string();
    let direct_completed = CompletedMultipartUpload::builder()
        .parts(CompletedPart::builder().part_number(1).set_e_tag(Some(direct_etag)).build())
        .build();
    let direct_completion = kms_client
        .complete_multipart_upload()
        .bucket(&kms_bucket)
        .key(direct_key)
        .upload_id(&direct_upload_id)
        .multipart_upload(direct_completed)
        .send()
        .await?;
    assert_ne!(
        direct_completion.bucket_key_enabled(),
        Some(true),
        "an explicit bucket-key opt-out is persisted and later multipart requests evaluate false"
    );

    let presigned_key = "tasks/presigned-bucket-key.bin";
    let presigned_query = format!(
        "X-Amz-Server-Side-Encryption=aws%3Akms&X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id={kms_key_id}&X-Amz-Server-Side-Encryption-Bucket-Key-Enabled=true"
    );
    let response = send_presigned_put(
        &kms_env.base_env.url,
        &kms_bucket,
        presigned_key,
        &presigned_query,
        &kms_user,
        kms_user_secret,
    )
    .await?;
    let presigned_status = response.status();
    assert_eq!(
        presigned_status,
        reqwest::StatusCode::OK,
        "presigned hoisted bucket-key PUT must succeed: {}",
        response.text().await?
    );
    let presigned_head = kms_admin.head_object().bucket(&kms_bucket).key(presigned_key).send().await?;
    assert_eq!(
        presigned_head.bucket_key_enabled(),
        Some(true),
        "a presigned request hoisting bucket-key-enabled into the query must store the bucket key"
    );
    assert_eq!(presigned_head.ssekms_key_id(), Some(kms_key_id.as_str()));

    for (key, query, context) in [
        (
            "bucket-key-only/missing-algorithm.bin",
            "X-Amz-Server-Side-Encryption-Bucket-Key-Enabled=true",
            "missing an explicit SSE algorithm",
        ),
        (
            "bucket-key-only/aes256.bin",
            "X-Amz-Server-Side-Encryption=AES256&X-Amz-Server-Side-Encryption-Bucket-Key-Enabled=true",
            "paired with SSE-S3",
        ),
    ] {
        let response = send_presigned_put(&kms_env.base_env.url, &kms_bucket, key, query, &kms_user, kms_user_secret).await?;
        assert_eq!(
            response.status(),
            reqwest::StatusCode::BAD_REQUEST,
            "hoisted bucket-key-enabled {context} must be rejected: {}",
            response.text().await?
        );
        let head_status = kms_admin
            .head_object()
            .bucket(&kms_bucket)
            .key(key)
            .send()
            .await
            .err()
            .and_then(|err| err.raw_response().map(|response| response.status().as_u16()));
        assert_eq!(
            head_status,
            Some(404),
            "a rejected presigned bucket-key PUT ({context}) must not create an object"
        );
    }

    info!("test_sse_s3_put_object_condition_allows_encrypted_multipart_after_initiation passed");
    Ok(())
}
