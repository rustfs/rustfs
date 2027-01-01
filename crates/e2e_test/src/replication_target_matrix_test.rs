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

//! Outbound target matrix: every object shape RustFS replicates, against
//! every remote-target failure mode the fake target models.
//!
//! The matrix exists because a fix for one target class shipped a regression
//! for another (rustfs#6895 fixed rustfs#6853 and caused rustfs#7082; see
//! `docs/postmortems/2026-09-03-replication-checksum-default-regression.md`).
//! Each row is one target mode with its own RustFS source and fake target;
//! each cell is one object shape. [`expectation`] is the single place that
//! says what a cell must do today:
//!
//! - `Completed` cells must replicate and the target must hold the source
//!   bytes; the journal must also show the wire shape the cell relies on.
//! - `KnownFailing` cells pin an open issue. They must fail for the recorded
//!   reason, and the moment they start passing the test fails with an XPASS
//!   message so the expectation is flipped in the same PR as the fix.
//!
//! Adding a target behavior the fleet has shown: add the mode to the fake
//! target, add a row here, and record any cell that is red before the fix.

use crate::common::{RustFSTestEnvironment, admin_request, init_logging, replication_fast_env};
use crate::fake_s3_target::{BucketMode, FAKE_ACCESS_KEY, FAKE_SECRET_KEY};
use crate::fake_s3_target::{
    FakeS3Target, FaultAction as FakeTargetFault, Operation as FakeTargetOperation, RequestRecord, SeedMetadata,
};
use crate::on_demand_migration::common::{ODM_SERVER_ENV, OdmEnvOptions, OdmTestEnv, fake_source_client};
use crate::replication_extension_test::{
    LOOPBACK_REPLICATION_TARGET_ENV, ReplicationTargetOptions, delete_bucket_replication, enable_bucket_versioning,
    get_replication_reset_status, put_bucket_replication, put_bucket_replication_with_delete_statuses,
    send_set_replication_target_update_request, set_replication_target_with_options, start_bucket_replication_reset,
};
use aws_sdk_s3::Client;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::{ByteStream, DateTime};
use aws_sdk_s3::types::{
    Checksum, ChecksumAlgorithm, CompletedMultipartUpload, CompletedPart, ObjectAttributes, ObjectLockLegalHold,
    ObjectLockLegalHoldStatus, ObjectLockMode, ObjectLockRetention, ObjectLockRetentionMode, ServerSideEncryption, Tag, Tagging,
};
use bytes::Bytes;
use md5::{Digest as _, Md5};
use std::error::Error;
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::time::{Duration, sleep, timeout};

type TestResult = Result<(), Box<dyn Error + Send + Sync>>;

/// A remote-target behavior the fleet has shown, as the fake target models it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TargetMode {
    /// RustFS / MinIO-like target: adopts source version ids, decodes any
    /// framing, enforces no checksum rule.
    Baseline,
    /// SeaweedFS 3.97 (rustfs#6853): refuses `aws-chunked` bodies. A sender
    /// that frames its uploads gets a hard failure here instead of a
    /// silently corrupted replica.
    RejectAwsChunked,
    /// AWS S3 / MinIO / Impossible Cloud (rustfs#7082): a PutObject with
    /// Object Lock parameters must carry `Content-MD5` or `x-amz-checksum-*`.
    RequireChecksumWithObjectLock,
    /// AWS S3 (rustfs#10477): the target bucket has a default retention, so
    /// every PutObject and UploadPart is locked and must carry `Content-MD5`
    /// or `x-amz-checksum-*`, whether or not the version has a lock of its own.
    RequireChecksumWithDefaultRetention,
    /// AWS S3 / Wasabi / Impossible Cloud: mints its own version ids
    /// (rustfs/backlog#2085) and, like Wasabi, answers NoSuchVersion to a
    /// DELETE of an id it never had (rustfs/backlog#2340). Data must still
    /// land, and every version-addressed mutation must resolve the replica
    /// through the target-version ledger.
    MintOwnVersionIds,
    /// AWS S3 and other generic S3 services: ignores the replication
    /// source-ETag headers and reports the MD5 of the plaintext it received.
    /// Every single-part replica ETag is therefore checked against the source
    /// ETag for real (the other modes echo the source ETag back).
    ComputesOwnEtags,
}

impl TargetMode {
    const ALL: [TargetMode; 6] = [
        TargetMode::Baseline,
        TargetMode::RejectAwsChunked,
        TargetMode::RequireChecksumWithObjectLock,
        TargetMode::RequireChecksumWithDefaultRetention,
        TargetMode::MintOwnVersionIds,
        TargetMode::ComputesOwnEtags,
    ];

    fn apply(self, target: &FakeS3Target) {
        match self {
            TargetMode::Baseline => {}
            TargetMode::RejectAwsChunked => target.reject_aws_chunked_uploads(true),
            TargetMode::RequireChecksumWithObjectLock | TargetMode::RequireChecksumWithDefaultRetention => {
                target.require_checksum_for_object_lock(true)
            }
            TargetMode::MintOwnVersionIds => {
                target.assign_own_version_ids(true);
                target.reject_unknown_version_deletes(true);
            }
            TargetMode::ComputesOwnEtags => target.ignore_source_etags(true),
        }
    }

    fn slug(self) -> &'static str {
        match self {
            TargetMode::Baseline => "baseline",
            TargetMode::RejectAwsChunked => "reject-aws-chunked",
            TargetMode::RequireChecksumWithObjectLock => "require-checksum-object-lock",
            TargetMode::RequireChecksumWithDefaultRetention => "require-checksum-default-retention",
            TargetMode::MintOwnVersionIds => "mint-own-version-ids",
            TargetMode::ComputesOwnEtags => "computes-own-etags",
        }
    }
}

/// An object shape the replication transport treats differently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ObjectShape {
    /// The exact rustfs#7082 reproduction: a zero-byte object.
    Empty,
    /// Small single-part object with no Object Lock parameters.
    Plain,
    /// Single-part object with a GOVERNANCE retention period.
    Retention,
    /// Single-part object with legal hold ON.
    LegalHold,
    /// Two-part multipart upload, no Object Lock parameters.
    Multipart,
    /// Two-part multipart upload with a GOVERNANCE retention period; the
    /// lock headers travel on CreateMultipartUpload, which has no body.
    LockedMultipart,
    /// ODM stores two local parts while preserving a single-PUT source's MD5 ETag.
    OdmPreservedMd5Multipart,
    /// Single-part object uploaded with `x-amz-checksum-sha256`; the replica
    /// must carry the same header (rustfs/backlog#2340).
    Checksummed,
    /// Single-part SSE-S3 with a content MD5.
    SseS3,
    /// Single-part SSE-KMS with an opaque ETag on the source.
    SseKms,
    /// Two-part SSE-S3 upload: the stored part ETags are not the MD5 of the
    /// decrypted parts replication sends.
    SseS3Multipart,
    /// Two-part SSE-KMS upload, likewise without a wire MD5 per part.
    SseKmsMultipart,
    /// Two-part upload the source stores compressed; replication streams the
    /// decompressed object, so no part ETag is the MD5 of a part sent.
    CompressedMultipart,
}

impl ObjectShape {
    const ALL: [ObjectShape; 13] = [
        ObjectShape::Empty,
        ObjectShape::Plain,
        ObjectShape::Retention,
        ObjectShape::LegalHold,
        ObjectShape::Multipart,
        ObjectShape::LockedMultipart,
        ObjectShape::OdmPreservedMd5Multipart,
        ObjectShape::Checksummed,
        ObjectShape::SseS3,
        ObjectShape::SseKms,
        ObjectShape::SseS3Multipart,
        ObjectShape::SseKmsMultipart,
        ObjectShape::CompressedMultipart,
    ];

    fn key(self) -> &'static str {
        match self {
            ObjectShape::Empty => "matrix/empty.bin",
            ObjectShape::Plain => "matrix/plain.bin",
            ObjectShape::Retention => "matrix/retention.bin",
            ObjectShape::LegalHold => "matrix/legal-hold.bin",
            ObjectShape::Multipart => "matrix/multipart.bin",
            ObjectShape::LockedMultipart => "matrix/locked-multipart.bin",
            ObjectShape::OdmPreservedMd5Multipart => "matrix/odm-preserved-md5.bin",
            ObjectShape::Checksummed => "matrix/checksummed.bin",
            ObjectShape::SseS3 => "matrix/sse-s3.bin",
            ObjectShape::SseKms => "matrix/sse-kms.bin",
            ObjectShape::SseS3Multipart => "matrix/sse-s3-multipart.bin",
            ObjectShape::SseKmsMultipart => "matrix/sse-kms-multipart.bin",
            // Only `.txt` / `text/plain` objects are compressed in this matrix.
            ObjectShape::CompressedMultipart => "matrix/compressed-multipart.txt",
        }
    }

    /// Multipart shapes whose parts have no MD5 of the bytes replication
    /// sends, so a locked upload needs an SDK-computed part checksum.
    fn parts_lack_wire_md5(self) -> bool {
        matches!(
            self,
            ObjectShape::SseS3Multipart | ObjectShape::SseKmsMultipart | ObjectShape::CompressedMultipart
        )
    }

    /// The `x-amz-checksum-*` header the source stored and every upload of
    /// the replica must repeat.
    fn forwarded_checksum_header(self) -> Option<&'static str> {
        match self {
            ObjectShape::Checksummed => Some("x-amz-checksum-sha256"),
            _ => None,
        }
    }

    fn carries_object_lock_params(self) -> bool {
        matches!(self, ObjectShape::Retention | ObjectShape::LegalHold | ObjectShape::LockedMultipart)
    }

    /// Upload the shape to the source and return the bytes the target must
    /// end up holding.
    async fn put(self, env: &OdmTestEnv, bucket: &str) -> Result<Bytes, Box<dyn Error + Send + Sync>> {
        let client = &env.client;
        let key = self.key();
        match self {
            ObjectShape::Empty => {
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from_static(b""))
                    .send()
                    .await?;
                Ok(Bytes::new())
            }
            ObjectShape::Plain => {
                let body = payload(64 * 1024, 0x11);
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from(body.clone()))
                    .send()
                    .await?;
                Ok(body)
            }
            ObjectShape::Retention => {
                let body = payload(48 * 1024, 0x22);
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from(body.clone()))
                    .object_lock_mode(ObjectLockMode::Governance)
                    .object_lock_retain_until_date(retain_until())
                    .send()
                    .await?;
                Ok(body)
            }
            ObjectShape::LegalHold => {
                let body = payload(32 * 1024, 0x33);
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from(body.clone()))
                    .object_lock_legal_hold_status(ObjectLockLegalHoldStatus::On)
                    .send()
                    .await?;
                Ok(body)
            }
            ObjectShape::Multipart => multipart_put(client, bucket, key, 0x44, MultipartSource::default()).await,
            ObjectShape::LockedMultipart => {
                let source = MultipartSource {
                    lock_deadline: Some(retain_until()),
                    ..MultipartSource::default()
                };
                multipart_put(client, bucket, key, 0x55, source).await
            }
            ObjectShape::SseS3Multipart | ObjectShape::SseKmsMultipart => {
                let source = MultipartSource {
                    sse: Some(if self == ObjectShape::SseS3Multipart {
                        ServerSideEncryption::Aes256
                    } else {
                        ServerSideEncryption::AwsKms
                    }),
                    ..MultipartSource::default()
                };
                multipart_put(client, bucket, key, 0x88, source).await
            }
            ObjectShape::CompressedMultipart => {
                let source = MultipartSource {
                    content_type: Some("text/plain"),
                    ..MultipartSource::default()
                };
                multipart_put(client, bucket, key, 0x99, source).await
            }
            ObjectShape::OdmPreservedMd5Multipart => odm_preserved_md5_multipart(env, bucket, key).await,
            ObjectShape::Checksummed => {
                let body = payload(40 * 1024, 0x66);
                client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from(body.clone()))
                    .checksum_algorithm(ChecksumAlgorithm::Sha256)
                    .send()
                    .await?;
                Ok(body)
            }
            ObjectShape::SseS3 | ObjectShape::SseKms => {
                let body = payload(56 * 1024, 0x77);
                let algorithm = if self == ObjectShape::SseS3 {
                    ServerSideEncryption::Aes256
                } else {
                    ServerSideEncryption::AwsKms
                };
                let put = client
                    .put_object()
                    .bucket(bucket)
                    .key(key)
                    .body(ByteStream::from(body.clone()))
                    .server_side_encryption(algorithm)
                    .send()
                    .await?;
                let plaintext_md5 = hex_simd::encode_to_string(Md5::digest(&body), hex_simd::AsciiCase::Lower);
                let source_etag = put.e_tag().ok_or("managed-SSE write returned no ETag")?.trim_matches('"');
                assert_eq!(source_etag == plaintext_md5, self == ObjectShape::SseS3, "{self:?}");
                Ok(body)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expectation {
    /// Replicates COMPLETED and the target holds the source bytes.
    Completed,
    /// Replicates FAILED today for a recorded reason; pinned to an open issue.
    KnownFailing(&'static str),
}

/// The cells that are red today, each pinned to the open issue that owns it.
/// This is the single source of truth: a fix that turns a cell green must
/// remove its entry in the same PR, and [`check_known_failing_cell`] refuses
/// an unexpected pass so the table cannot go stale silently. rustfs#7082
/// (Retention and LegalHold against the checksum-requiring target) lived
/// here until the replication PUT started carrying a Content-MD5 derived
/// from the source ETag.
const KNOWN_FAILING_CELLS: &[(TargetMode, ObjectShape, &str)] = &[];

fn expectation(mode: TargetMode, shape: ObjectShape) -> Expectation {
    KNOWN_FAILING_CELLS
        .iter()
        .find(|(known_mode, known_shape, _)| *known_mode == mode && *known_shape == shape)
        .map(|(_, _, issue)| Expectation::KnownFailing(issue))
        .unwrap_or(Expectation::Completed)
}

/// rustfs/backlog#2340: a target that mints its own version ids (Wasabi,
/// AWS S3) answers 404 to a HEAD by the source uuid, which the worker used to
/// read as "replica missing" and re-drive the PUT — one more target version
/// per heal, MRF retry or resync. Two re-drive shapes, both must converge on
/// the single version the first PUT created:
/// - the first PUT lands but its response is lost, so the MRF journal
///   re-drives it with the scanner disabled;
/// - an existing-object resync re-drives a COMPLETED object unconditionally.
///
/// A permanent delete of the healed version then has to remove exactly the
/// replica the replay located.
#[tokio::test]
async fn matrix_mint_own_version_ids_redrive_does_not_duplicate() -> TestResult {
    run_redrive_does_not_duplicate(RedriveObjects::Plaintext).await
}

#[tokio::test]
async fn expired_retention_replication_stops_automatic_redrive_after_restart() -> TestResult {
    init_logging();
    let target = FakeS3Target::start().await?;
    let target_bucket = "expired-retention-target";
    target.create_bucket_with_object_lock(target_bucket);
    let mut env = replication_fast_env();
    env.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        ("RUSTFS_SCANNER_CYCLE", "1"),
        ("RUSTFS_SCANNER_START_DELAY_SECS", "1"),
    ]);
    let mut source = RustFSTestEnvironment::new_with_management().await?;
    source.start_rustfs_server_with_env(vec![], &env).await?;
    let client = source.create_s3_client();
    let bucket = "expired-retention-source";
    client
        .create_bucket()
        .bucket(bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    enable_bucket_versioning(&source, bucket).await?;

    let expired = "expired.bin";
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
    let deadline = DateTime::from_secs(i64::try_from(now)? + 8);
    client
        .put_object()
        .bucket(bucket)
        .key(expired)
        .object_lock_mode(ObjectLockMode::Compliance)
        .object_lock_retain_until_date(deadline)
        .body(ByteStream::from_static(b"retained payload"))
        .send()
        .await?;
    let expired_multipart = "expired-multipart.bin";
    let locked = MultipartSource {
        lock_deadline: Some(deadline),
        ..MultipartSource::default()
    };
    multipart_put(&client, bucket, expired_multipart, 0x66, locked).await?;
    sleep(Duration::from_secs(9)).await;

    let writes = [
        (expired, FakeTargetOperation::PutObject),
        (expired_multipart, FakeTargetOperation::CreateMultipartUpload),
    ];
    for (key, op) in writes {
        target.inject_for_key(op, key, FakeTargetFault::ExpiredRetention, 16);
    }
    let arn = set_replication_target_with_options(
        &source,
        bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(&source, bucket, &arn).await?;
    for (key, _) in writes {
        assert_eq!(wait_for_terminal_replication_status(&client, bucket, key).await?, "FAILED");
    }

    let count = |key, op| {
        target
            .requests()
            .iter()
            .filter(|request| request.operation == op && request.key.as_deref() == Some(key))
            .count()
    };
    for (key, op) in writes {
        assert_eq!(count(key, op), 1, "{key}");
    }

    // A validation error with identical code and text on an unlocked version
    // is retryable. Its success also confirms a healthy worker and target.
    let unlocked = "unlocked.bin";
    target.inject_for_key(FakeTargetOperation::PutObject, unlocked, FakeTargetFault::ExpiredRetention, 1);
    client
        .put_object()
        .bucket(bucket)
        .key(unlocked)
        .body(ByteStream::from_static(b"plain"))
        .send()
        .await?;
    wait_for_replication_status_and_version_count(&client, bucket, &target, target_bucket, unlocked, 1).await?;
    single_target_version(&target, target_bucket, unlocked)?;
    let heads = writes.map(|(key, _)| count(key, FakeTargetOperation::HeadObject));
    source.restart_server_preserving_data(vec![], &env).await?;
    // The restarted server has one bucket with three one-version objects. Require
    // a completed physical scan covering all three before checking the request counts.
    wait_until("post-restart scan of the replication bucket", || async {
        let (status, body) = admin_request(
            &source.management_url()?,
            http::Method::GET,
            "/rustfs/admin/v5/scanner?view=DETAIL",
            None,
            &source.access_key,
            &source.secret_key,
        )
        .await?;
        assert_eq!(status, http::StatusCode::OK);
        let report: serde_json::Value = serde_json::from_str(&body)?;
        let metrics = &report["metrics"];
        Ok(metrics["last_cycle_result"].as_str() == Some("success")
            && metrics["last_cycle_objects_scanned"]
                .as_u64()
                .is_some_and(|scanned| scanned >= 3))
    })
    .await?;
    for ((key, op), head_count) in writes.into_iter().zip(heads) {
        assert_eq!(count(key, FakeTargetOperation::HeadObject), head_count, "{key}");
        assert_eq!(count(key, op), 1, "{key}");
        assert_eq!(wait_for_terminal_replication_status(&client, bucket, key).await?, "FAILED");
    }

    let (reset_arn, _) = start_bucket_replication_reset(&source, bucket).await?;
    assert_eq!(reset_arn, arn);
    timeout(Duration::from_secs(30), async {
        while writes.iter().any(|&(key, op)| count(key, op) < 2) {
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await?;
    sleep(Duration::from_secs(3)).await;
    for (key, op) in writes {
        assert_eq!(count(key, op), 2, "{key}");
        assert_eq!(wait_for_terminal_replication_status(&client, bucket, key).await?, "FAILED");
    }
    assert_eq!(count(expired_multipart, FakeTargetOperation::UploadPart), 0);

    // Keep the bucket name fixed to exercise an endpoint-only change under the same ARN.
    let replacement = FakeS3Target::start().await?;
    replacement.create_bucket_with_object_lock(target_bucket);
    let response = send_set_replication_target_update_request(
        &source,
        bucket,
        &["creds"],
        serde_json::json!({
            "arn": arn,
            "endpoint": replacement.address(),
            "credentials": { "accessKey": FAKE_ACCESS_KEY, "secretKey": FAKE_SECRET_KEY },
            "targetbucket": target_bucket,
            "secure": false,
            "type": "replication"
        }),
    )
    .await?;
    assert_eq!(response.status(), http::StatusCode::OK);
    assert_eq!(response.json::<String>().await?, arn);
    for (key, op) in writes {
        wait_for_replication_status_and_version_count(&client, bucket, &replacement, target_bucket, key, 1).await?;
        single_target_version(&replacement, target_bucket, key)?;
        assert_eq!(replacement.count_requests(op, key), 1, "{key}");
        assert_eq!(count(key, op), 2, "{key}");
    }
    Ok(())
}

/// The same re-drives for SSE-KMS objects against a target that also computes
/// its own ETags (AWS S3). The source ETag is a keyed fingerprint
/// (docs/operations/encrypted-etags.md) while the replica reports the MD5 of
/// the plaintext it received, so no exact-ETag lookup can ever find the
/// replica: the lost-response replay, the resync and the purge must locate
/// it without comparing ETags. This variant also runs the scanner.
#[tokio::test]
async fn matrix_mint_own_version_ids_encrypted_redrive_does_not_duplicate() -> TestResult {
    run_redrive_does_not_duplicate(RedriveObjects::SseKmsOnEtagComputingTarget).await
}

#[tokio::test]
async fn matrix_mint_own_version_ids_encrypted_redrive_without_scanner() -> TestResult {
    run_redrive_does_not_duplicate(RedriveObjects::SseKmsWithoutScanner).await
}

#[tokio::test]
async fn matrix_mint_own_version_ids_redrive_without_origin_marker_does_not_duplicate() -> TestResult {
    run_redrive_does_not_duplicate(RedriveObjects::PlaintextWithoutOriginMarker).await
}

#[tokio::test]
async fn matrix_mint_own_version_ids_redrive_after_source_restart_preserves_target_history() -> TestResult {
    run_redrive_does_not_duplicate(RedriveObjects::PlaintextBeforeCommitRestart).await
}

#[tokio::test]
async fn matrix_mint_own_version_ids_reconciles_lost_response_after_list_denied_and_restart() -> TestResult {
    run_redrive_does_not_duplicate(RedriveObjects::PlaintextAfterCommitRestart).await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RedriveObjects {
    Plaintext,
    PlaintextBeforeCommitRestart,
    PlaintextAfterCommitRestart,
    PlaintextWithoutOriginMarker,
    SseKmsOnEtagComputingTarget,
    SseKmsWithoutScanner,
}

async fn run_redrive_does_not_duplicate(objects: RedriveObjects) -> TestResult {
    init_logging();
    let encrypted = matches!(
        objects,
        RedriveObjects::SseKmsOnEtagComputingTarget | RedriveObjects::SseKmsWithoutScanner
    );
    let restart_before_replay = objects == RedriveObjects::PlaintextBeforeCommitRestart;

    let target = FakeS3Target::start().await?;
    let target_bucket = "matrix-mint-own-redrive-dst".to_string();
    target.create_bucket_with_object_lock(target_bucket.clone());
    target.assign_own_version_ids(true);
    target.ignore_source_etags(encrypted);
    let drops_origin_marker = objects == RedriveObjects::PlaintextWithoutOriginMarker;
    if drops_origin_marker {
        target.drop_replica_source_version_marker();
    }

    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    if objects == RedriveObjects::SseKmsOnEtagComputingTarget {
        env_vars.extend_from_slice(&[("RUSTFS_SCANNER_CYCLE", "1"), ("RUSTFS_SCANNER_START_DELAY_SECS", "1")]);
    } else {
        // Isolate the journal replay so a scanner pass cannot settle the
        // lost response before the MRF worker has to reconcile it.
        env_vars.extend_from_slice(&[("RUSTFS_SCANNER_ENABLED", "false")]);
    }
    let restart_after_commit = objects == RedriveObjects::PlaintextAfterCommitRestart;
    if restart_before_replay || restart_after_commit {
        env_vars.push(("RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS", "50"));
    }
    let mut env = OdmTestEnv::start_with(OdmEnvOptions {
        env: env_vars.clone(),
        local_kms: encrypted,
        ..OdmEnvOptions::default()
    })
    .await?;
    let source_env = &env.rustfs;

    let source_bucket = "matrix-mint-own-redrive-src";
    let source_client = source_env.create_s3_client();
    source_client
        .create_bucket()
        .bucket(source_bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    enable_bucket_versioning(source_env, source_bucket).await?;
    let target_arn = set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: &target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication_with_delete_statuses(source_env, source_bucket, &target_arn, "Enabled", Some("Enabled")).await?;

    let put = |key: &'static str, fill: u8, len: usize| {
        let request = source_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from(payload(len, fill)));
        let request = if encrypted {
            request.server_side_encryption(ServerSideEncryption::AwsKms)
        } else {
            request
        };
        async move { request.send().await }
    };

    // Teach the worker the target's identity contract with one ordinary
    // write, exactly as production learns it (the PUT response carries the
    // minted id).
    let probe_key = "redrive/identity-probe.bin";
    let probe = put(probe_key, 0x01, 4 * 1024).await?;
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, probe_key).await?,
        "COMPLETED"
    );
    if encrypted {
        // The variant only proves something while the replica's ETag differs
        // from the source's encrypted-ETag fingerprint.
        let replica = single_target_version(&target, &target_bucket, probe_key)?;
        let replica_etag = fake_source_client(&target)
            .head_object()
            .bucket(&target_bucket)
            .key(probe_key)
            .version_id(&replica)
            .send()
            .await?
            .e_tag()
            .map(str::to_string);
        if replica_etag.is_none() || replica_etag.as_deref() == probe.e_tag() {
            return Err(format!(
                "the replica ETag {replica_etag:?} must differ from the source fingerprint {:?}",
                probe.e_tag()
            )
            .into());
        }
    }
    if restart_before_replay {
        verify_uncommitted_write_preserves_target_version(
            &source_client,
            source_bucket,
            &target,
            &target_bucket,
            false,
            Some((&mut env.rustfs, &env_vars)),
        )
        .await?;
        target.shutdown().await;
        return Ok(());
    }
    if !drops_origin_marker && !restart_after_commit {
        verify_uncommitted_write_preserves_target_version(
            &source_client,
            source_bucket,
            &target,
            &target_bucket,
            encrypted,
            None,
        )
        .await?;
    }

    if objects == RedriveObjects::Plaintext {
        verify_sibling_written_after_failed_put(&source_client, source_bucket, &target, &target_bucket).await?;
    }

    // Shape 1: the target already holds an independent version with the
    // same bytes. It then stores the replica but drops the PUT response.
    let heal_key = "redrive/heal.bin";
    let seed_etag = target.put_seed_object(&target_bucket, heal_key, payload(8 * 1024, 0x02), &SeedMetadata::new());
    let seed_version = single_target_version(&target, &target_bucket, heal_key)?;
    if restart_after_commit {
        // Allow the initial snapshot. Deny all replay listings until the
        // source has restarted, even though HEAD can already see the marker.
        target.inject(
            FakeTargetOperation::ListObjectVersions,
            FakeTargetFault::Delay(Duration::from_millis(1)),
            1,
        );
        target.inject(FakeTargetOperation::ListObjectVersions, FakeTargetFault::ResponseStatus(403), 128);
    }
    target.inject_for_key(FakeTargetOperation::PutObject, heal_key, FakeTargetFault::DisconnectAfterResponse, 1);
    let healed = put(heal_key, 0x02, 8 * 1024).await?;
    let healed_version = healed.version_id().ok_or("source PUT returned no version id")?.to_string();
    if !encrypted {
        assert_eq!(healed.e_tag().map(|etag| etag.trim_matches('"')), Some(seed_etag.as_str()));
    }
    if drops_origin_marker {
        let replay = wait_until("repeated reconciliation of a target that discards provenance", || async {
            let requests = target.requests();
            let first_upload = requests.iter().position(|request| {
                request.operation == FakeTargetOperation::PutObject && request.key.as_deref() == Some(heal_key)
            });
            let Some(first_upload) = first_upload else {
                return Ok(false);
            };
            let replay_requests = &requests[first_upload + 1..];
            let uploads = replay_requests.iter().filter(|request| {
                request.operation == FakeTargetOperation::PutObject && request.key.as_deref() == Some(heal_key)
            });
            let lookups = replay_requests.iter().filter(|request| {
                request.operation == FakeTargetOperation::ListObjectVersions && request.prefix.as_deref() == Some(heal_key)
            });
            Ok(uploads.count() > 0 || lookups.count() > 1)
        })
        .await;
        record_replay_trace(&target, &target_bucket, heal_key)?;
        replay?;
        let versions = target.stored_versions(&target_bucket, heal_key);
        let upload_count = target
            .requests()
            .iter()
            .filter(|request| request.operation == FakeTargetOperation::PutObject && request.key.as_deref() == Some(heal_key))
            .count();
        assert_eq!(upload_count, 1, "a lost response with no provenance must not issue a second PUT");
        assert_eq!(versions.len(), 2, "retain the independent version and the original replica");
        assert!(versions.contains(&(seed_version, false)));
        let head = source_client.head_object().bucket(source_bucket).key(heal_key).send().await?;
        assert!(
            !head.replication_status().is_some_and(|status| status.as_str() == "COMPLETED"),
            "an ambiguous target version must not be reported as confirmed"
        );
        target.shutdown().await;
        return Ok(());
    }
    if restart_after_commit {
        wait_until("MRF keeps a committed PUT while version listing is denied", || async {
            let denied = target
                .requests()
                .into_iter()
                .filter(|record| {
                    record.operation == FakeTargetOperation::ListObjectVersions
                        && record.prefix.as_deref() == Some(heal_key)
                        && record.fault == Some(FakeTargetFault::ResponseStatus(403))
                })
                .count();
            Ok(denied >= 2)
        })
        .await?;
        // Change metadata before the original transfer can write its ledger.
        // Even with the status back at PENDING, this must not issue another PUT.
        source_client
            .put_object_tagging()
            .bucket(source_bucket)
            .key(heal_key)
            .version_id(&healed_version)
            .tagging(
                Tagging::builder()
                    .tag_set(Tag::builder().key("phase").value("lost-ack").build()?)
                    .build()?,
            )
            .send()
            .await?;
        wait_until("metadata replay reaches the same denied listing", || async {
            Ok(target
                .requests()
                .iter()
                .filter(|record| {
                    record.operation == FakeTargetOperation::ListObjectVersions
                        && record.prefix.as_deref() == Some(heal_key)
                        && record.fault == Some(FakeTargetFault::ResponseStatus(403))
                })
                .count()
                >= 3)
        })
        .await?;
        env.rustfs.stop_server();
        assert_eq!(target.stored_versions(&target_bucket, heal_key).len(), 2);
        target.clear_faults();
        let mut restart_env = ODM_SERVER_ENV.to_vec();
        restart_env.extend_from_slice(&env_vars);
        env.rustfs.restart_server_preserving_data(vec![], &restart_env).await?;
    }
    let source_env = &env.rustfs;
    wait_for_replication_status_and_version_count(&source_client, source_bucket, &target, &target_bucket, heal_key, 2).await?;
    let target_requests = target.requests();
    let writes: Vec<_> = target_requests
        .iter()
        .filter(|record| record.operation == FakeTargetOperation::PutObject && record.key.as_deref() == Some(heal_key))
        .collect();
    let [initial_write] = writes.as_slice() else {
        return Err(format!("{heal_key}: expected exactly one target PUT, got {writes:?}").into());
    };
    assert_eq!(initial_write.source_version_id.as_deref(), Some(healed_version.as_str()));
    let initial_response = initial_write
        .prepared_response
        .as_ref()
        .ok_or("target did not prepare the first response")?;
    assert_eq!(initial_response.status, 200);
    let committed = initial_response
        .version_id
        .as_deref()
        .ok_or("first PUT assigned no target version")?;
    assert!(
        target
            .stored_versions(&target_bucket, heal_key)
            .contains(&(committed.to_string(), false)),
        "the replay must preserve the version the lost response identified"
    );
    assert_ne!(committed, seed_version);
    if restart_after_commit {
        let target_client = fake_source_client(&target);
        wait_until("tag recovered on the original target version", || async {
            let tags = target_client
                .get_object_tagging()
                .bucket(&target_bucket)
                .key(heal_key)
                .version_id(committed)
                .send()
                .await?;
            Ok(tags
                .tag_set()
                .iter()
                .any(|tag| tag.key() == "phase" && tag.value() == "lost-ack"))
        })
        .await?;
    }

    // Shape 2: an existing-object resync re-drives a COMPLETED object.
    let resync_key = "redrive/resync.bin";
    put(resync_key, 0x03, 8 * 1024).await?;
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, resync_key).await?,
        "COMPLETED"
    );
    let (reset_arn, _reset_id) = start_bucket_replication_reset(source_env, source_bucket).await?;
    assert_eq!(reset_arn, target_arn);
    let resync = async {
        loop {
            let status = get_replication_reset_status(source_env, source_bucket, &target_arn).await?;
            if let Some(entry) = status.targets.iter().find(|entry| entry.arn == target_arn)
                && entry.status == "Completed"
            {
                return Ok::<_, Box<dyn Error + Send + Sync>>(entry.replicated_count);
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    let replicated = timeout(Duration::from_secs(90), resync)
        .await
        .map_err(|_| "existing-object resync did not complete within 90 seconds")??;
    assert!(replicated >= 3, "resync must count the located replicas as replicated, got {replicated}");
    for (key, expected_count) in [(probe_key, 1), (heal_key, 2), (resync_key, 1)] {
        let versions = target.stored_versions(&target_bucket, key);
        assert_eq!(
            versions.len(),
            expected_count,
            "{key}: a re-drive against a target that mints its own version ids must not mint another one: {versions:?}"
        );
    }

    let replicas = target.stored_versions(&target_bucket, heal_key);
    assert!(replicas.contains(&(seed_version.clone(), false)));
    assert!(replicas.contains(&(committed.to_owned(), false)));

    // The replay recorded the replica it located; a permanent delete of
    // that version must remove exactly it.
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(heal_key)
        .version_id(&healed_version)
        .send()
        .await?;
    let purge = wait_until("permanent delete of only the healed replica", || async {
        Ok(target.stored_versions(&target_bucket, heal_key) == [(seed_version.clone(), false)])
    })
    .await;
    record_replay_trace(&target, &target_bucket, heal_key)?;
    if let Err(err) = purge {
        let versions = target.stored_versions(&target_bucket, heal_key);
        let deletes: Vec<_> = target
            .requests()
            .into_iter()
            .filter(|r| r.operation == FakeTargetOperation::DeleteObject && r.key.as_deref() == Some(heal_key))
            .map(|r| (r.version_id, r.prepared_response.map(|response| response.status)))
            .collect();
        return Err(format!("{err}: source {healed_version}, seed {seed_version}, replica {committed}, remaining {versions:?}, deletes {deletes:?}").into());
    }

    target.shutdown().await;
    Ok(())
}

async fn verify_sibling_written_after_failed_put(
    source: &Client,
    bucket: &str,
    target: &FakeS3Target,
    target_bucket: &str,
) -> TestResult {
    let key = "redrive/interleaved.bin";
    // A does not commit. Hold its replay at LIST while B is written and
    // recorded by the sibling ledger. Both generations have identical bytes.
    target.inject(
        FakeTargetOperation::ListObjectVersions,
        FakeTargetFault::Delay(Duration::from_millis(1)),
        1,
    );
    target.inject(FakeTargetOperation::ListObjectVersions, FakeTargetFault::ResponseStatus(403), 128);
    target.inject_for_key(FakeTargetOperation::PutObject, key, FakeTargetFault::DisconnectAfterBytes(1), 1);
    let request = || {
        source
            .put_object()
            .bucket(bucket)
            .key(key)
            .body(ByteStream::from(payload(8192, 0x03)))
    };
    let first = request().send().await?;
    let version = first.version_id().ok_or("missing first version")?;
    wait_until("uncommitted PUT reached replay", || async {
        Ok(target.requests().iter().any(|record| {
            record.operation == FakeTargetOperation::ListObjectVersions
                && record.prefix.as_deref() == Some(key)
                && record.fault == Some(FakeTargetFault::ResponseStatus(403))
        }))
    })
    .await?;
    assert!(target.stored_versions(target_bucket, key).is_empty());
    request()
        .metadata("rustfs-replication-source-version", version)
        .send()
        .await?;
    assert_eq!(wait_for_terminal_replication_status(source, bucket, key).await?, "COMPLETED");
    let sibling = single_target_version(target, target_bucket, key)?;
    target.clear_faults();
    wait_until("independent replay after another version committed", || async {
        let head = source
            .head_object()
            .bucket(bucket)
            .key(key)
            .version_id(version)
            .send()
            .await?;
        Ok(head.replication_status().is_some_and(|status| status.as_str() == "COMPLETED"))
    })
    .await?;
    assert_eq!(target.stored_versions(target_bucket, key).len(), 2);
    source
        .delete_object()
        .bucket(bucket)
        .key(key)
        .version_id(version)
        .send()
        .await?;
    wait_until("deleting the first replica preserves the sibling", || async {
        Ok(target.stored_versions(target_bucket, key) == [(sibling.clone(), false)])
    })
    .await
}

async fn verify_uncommitted_write_preserves_target_version(
    source_client: &Client,
    source_bucket: &str,
    target: &FakeS3Target,
    target_bucket: &str,
    encrypted: bool,
    restart: Option<(&mut RustFSTestEnvironment, &[(&str, &str)])>,
) -> TestResult {
    let key = "redrive/unrelated-target-version.bin";
    let old_body = payload(8 * 1024, 0x07);
    let new_body = if encrypted {
        payload(8 * 1024, 0x08)
    } else {
        old_body.clone()
    };
    // The target clock is ahead. An unrelated version can have the same
    // size and a recent mtime, or even the same plaintext and ETag.
    let seed = SeedMetadata::new().last_modified(SystemTime::now() + Duration::from_secs(3600));
    let old_etag = target.put_seed_object(target_bucket, key, old_body.clone(), &seed);
    let old_version = single_target_version(target, target_bucket, key)?;

    let fault = FakeTargetFault::DisconnectAfterBytes(1);
    target.inject_for_key(
        FakeTargetOperation::PutObject,
        key,
        fault.clone(),
        if restart.is_some() { 128 } else { 1 },
    );
    let request = source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from(new_body.clone()));
    let request = if encrypted {
        request.server_side_encryption(ServerSideEncryption::AwsKms)
    } else {
        request
    };
    let put = request.send().await?;
    if !encrypted {
        assert_eq!(
            put.e_tag().map(|etag| etag.trim_matches('"')),
            Some(old_etag.as_str()),
            "the pre-existing target and the unrelated source version must have the same ETag"
        );
    }
    let source_version = put.version_id().ok_or("source PUT returned no version id")?;
    if let Some((source, env)) = restart {
        wait_until("durable replay sampled before the source restart", || async {
            let records = target.requests();
            let mut puts = records.iter().enumerate().filter(|(_, record)| {
                record.operation == FakeTargetOperation::PutObject
                    && record.key.as_deref() == Some(key)
                    && record.consumed_bytes == Some(1)
            });
            let Some((first, _)) = puts.next() else {
                return Ok(false);
            };
            Ok(puts.any(|(later, _)| {
                records[first + 1..later].iter().any(|record| {
                    record.operation == FakeTargetOperation::ListObjectVersions && record.prefix.as_deref() == Some(key)
                })
            }))
        })
        .await?;
        source.stop_server();
        assert_eq!(target.stored_versions(target_bucket, key), [(old_version.clone(), false)]);
        target.clear_faults();
        let mut restart_env = ODM_SERVER_ENV.to_vec();
        restart_env.extend_from_slice(env);
        source.restart_server_preserving_data(vec![], &restart_env).await?;
    }
    let replicated = wait_until("replication after a target PUT disconnected before commit", || async {
        let head = source_client
            .head_object()
            .bucket(source_bucket)
            .key(key)
            .version_id(source_version)
            .send()
            .await?;
        Ok(head.replication_status().is_some_and(|status| status.as_str() == "COMPLETED"))
    })
    .await;
    record_replay_trace(target, target_bucket, key)?;
    replicated?;

    assert!(
        target.requests().iter().any(|record| {
            record.operation == FakeTargetOperation::PutObject
                && record.key.as_deref() == Some(key)
                && record.fault.as_ref() == Some(&fault)
                && record.consumed_bytes == Some(1)
        }),
        "the target must disconnect the first write before committing it"
    );
    let versions = target.stored_versions(target_bucket, key);
    assert_eq!(versions.len(), 2, "the uncommitted PUT must be retried as a distinct version");
    assert_eq!(versions[0], (old_version.clone(), false));
    assert!(
        target
            .stored_object(target_bucket, key)
            .is_some_and(|(body, _)| body == new_body),
        "the retried replica must contain the source body"
    );

    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(key)
        .version_id(source_version)
        .send()
        .await?;
    wait_until("purge of only the replicated target version", || async {
        Ok(target.stored_versions(target_bucket, key) == [(old_version.clone(), false)])
    })
    .await?;
    assert!(
        target
            .stored_object(target_bucket, key)
            .is_some_and(|(body, _)| body == old_body),
        "the unrelated target version must retain its body"
    );
    Ok(())
}

/// rustfs/backlog#2340 (target-version ledger): on a target that mints its own
/// version ids and answers NoSuchVersion to an unknown id (the Wasabi shape),
/// every version-addressed mutation must land on the version the target
/// assigned, which the replication PUT recorded on the source:
/// - a tag update changes the existing target version, no new version;
/// - a retention extension and legal hold ON/OFF change that version too;
/// - a permanent delete of the older of two same-content generations removes
///   exactly that replica and keeps the live one (content identity alone
///   could not tell them apart).
#[tokio::test]
async fn matrix_mint_own_version_ids_addresses_mutations_through_the_ledger() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "matrix-mint-own-ledger-dst".to_string();
    target.create_bucket_with_object_lock(target_bucket.clone());
    TargetMode::MintOwnVersionIds.apply(&target);

    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        // The scanner heal pass retries a purge the first attempt lost.
        ("RUSTFS_SCANNER_CYCLE", "1"),
        ("RUSTFS_SCANNER_START_DELAY_SECS", "1"),
    ]);
    let env = OdmTestEnv::start_with(OdmEnvOptions {
        env: env_vars,
        ..OdmEnvOptions::default()
    })
    .await?;
    let source_env = &env.rustfs;

    let source_bucket = "matrix-mint-own-ledger-src";
    let source_client = source_env.create_s3_client();
    source_client
        .create_bucket()
        .bucket(source_bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    enable_bucket_versioning(source_env, source_bucket).await?;
    let target_arn = set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: &target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication_with_delete_statuses(source_env, source_bucket, &target_arn, "Enabled", Some("Enabled")).await?;
    let target_client = fake_source_client(&target);

    // Tag update on an existing version.
    let tag_key = "ledger/tags.bin";
    let tagged = source_client
        .put_object()
        .bucket(source_bucket)
        .key(tag_key)
        .body(ByteStream::from(payload(4 * 1024, 0x01)))
        .send()
        .await?;
    let tag_source_version = tagged.version_id().ok_or("source PUT returned no version id")?.to_string();
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, tag_key).await?,
        "COMPLETED"
    );
    let tag_target_version = single_target_version(&target, &target_bucket, tag_key)?;
    source_client
        .put_object_tagging()
        .bucket(source_bucket)
        .key(tag_key)
        .version_id(&tag_source_version)
        .tagging(
            Tagging::builder()
                .tag_set(Tag::builder().key("phase").value("after").build()?)
                .build()?,
        )
        .send()
        .await?;
    wait_until("tag update on the existing target version", || async {
        let tags = target_client
            .get_object_tagging()
            .bucket(&target_bucket)
            .key(tag_key)
            .version_id(&tag_target_version)
            .send()
            .await?;
        Ok(tags
            .tag_set()
            .iter()
            .any(|tag| tag.key() == "phase" && tag.value() == "after"))
    })
    .await?;
    assert_stable_single_version(&target, &target_bucket, tag_key, &tag_target_version).await?;

    // Retention extension and legal hold on an existing version.
    let lock_key = "ledger/lock.bin";
    let locked = source_client
        .put_object()
        .bucket(source_bucket)
        .key(lock_key)
        .body(ByteStream::from(payload(4 * 1024, 0x02)))
        .object_lock_mode(ObjectLockMode::Governance)
        .object_lock_retain_until_date(retain_until())
        .send()
        .await?;
    let lock_source_version = locked.version_id().ok_or("source PUT returned no version id")?.to_string();
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, lock_key).await?,
        "COMPLETED"
    );
    let lock_target_version = single_target_version(&target, &target_bucket, lock_key)?;
    let extended = DateTime::from_secs(retain_until().secs() + 86_400);
    source_client
        .put_object_retention()
        .bucket(source_bucket)
        .key(lock_key)
        .version_id(&lock_source_version)
        .retention(
            ObjectLockRetention::builder()
                .mode(ObjectLockRetentionMode::Governance)
                .retain_until_date(extended)
                .build(),
        )
        .send()
        .await?;
    source_client
        .put_object_legal_hold()
        .bucket(source_bucket)
        .key(lock_key)
        .version_id(&lock_source_version)
        .legal_hold(ObjectLockLegalHold::builder().status(ObjectLockLegalHoldStatus::On).build())
        .send()
        .await?;
    wait_until("retention extension and legal hold on the existing target version", || async {
        let head = target_client
            .head_object()
            .bucket(&target_bucket)
            .key(lock_key)
            .version_id(&lock_target_version)
            .send()
            .await?;
        Ok(head.object_lock_retain_until_date().map(|date| date.secs()) == Some(extended.secs())
            && head.object_lock_legal_hold_status() == Some(&ObjectLockLegalHoldStatus::On))
    })
    .await?;
    source_client
        .put_object_legal_hold()
        .bucket(source_bucket)
        .key(lock_key)
        .version_id(&lock_source_version)
        .legal_hold(ObjectLockLegalHold::builder().status(ObjectLockLegalHoldStatus::Off).build())
        .send()
        .await?;
    wait_until("legal hold removal on the existing target version", || async {
        let head = target_client
            .head_object()
            .bucket(&target_bucket)
            .key(lock_key)
            .version_id(&lock_target_version)
            .send()
            .await?;
        Ok(head.object_lock_legal_hold_status() == Some(&ObjectLockLegalHoldStatus::Off))
    })
    .await?;
    assert_stable_single_version(&target, &target_bucket, lock_key, &lock_target_version).await?;

    // Permanent delete of the older of two same-content generations.
    let generations_key = "ledger/generations.bin";
    let body = payload(4 * 1024, 0x03);
    let older = source_client
        .put_object()
        .bucket(source_bucket)
        .key(generations_key)
        .body(ByteStream::from(body.clone()))
        .send()
        .await?;
    let older_version = older.version_id().ok_or("source PUT returned no version id")?.to_string();
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, generations_key).await?,
        "COMPLETED"
    );
    let older_replica = single_target_version(&target, &target_bucket, generations_key)?;
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(generations_key)
        .body(ByteStream::from(body))
        .send()
        .await?;
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, generations_key).await?,
        "COMPLETED"
    );
    wait_until("both generations replicated", || async {
        Ok(target.stored_versions(&target_bucket, generations_key).len() == 2)
    })
    .await?;
    let newer_replica = target
        .stored_versions(&target_bucket, generations_key)
        .into_iter()
        .map(|(version_id, _)| version_id)
        .find(|version_id| version_id != &older_replica)
        .ok_or("the second generation must have its own target version")?;

    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(generations_key)
        .version_id(&older_version)
        .send()
        .await?;
    wait_until("permanent delete of the older generation's replica", || async {
        let versions: Vec<String> = target
            .stored_versions(&target_bucket, generations_key)
            .into_iter()
            .map(|(version_id, _)| version_id)
            .collect();
        Ok(versions == [newer_replica.clone()])
    })
    .await?;
    assert_stable_single_version(&target, &target_bucket, generations_key, &newer_replica).await?;

    // No mutation above may have gone out as a re-PUT: one upload per key.
    for key in [tag_key, lock_key] {
        let puts = target
            .requests()
            .iter()
            .filter(|record| record.key.as_deref() == Some(key) && record.operation == FakeTargetOperation::PutObject)
            .count();
        assert_eq!(
            puts, 1,
            "{key}: a metadata update must not re-PUT the object on a target that mints its own ids"
        );
    }

    target.shutdown().await;
    Ok(())
}

/// rustfs#10480: a target that mints its own version ids and rejects a
/// foreign version id with 400 (AWS S3, Backblaze B2). Once the target is
/// removed and added again it has a new ARN, so no source version has a
/// ledger entry for it. A full copy of existing objects must then locate every
/// replica the target already lists. Comparing each version against the
/// target's current version instead uploads every noncurrent version again,
/// and the last one uploaded becomes the target's current version.
///
/// The first and last generations carry the same bytes, so content identity
/// alone cannot tell their replicas apart. The ids the bucket assigned,
/// recorded for the former ARN, can: a later permanent delete of the oldest
/// source version removes exactly its replica.
#[tokio::test]
async fn matrix_mint_own_version_ids_full_copy_to_readded_target_keeps_history() -> TestResult {
    run_full_copy_keeps_history(FullCopyTarget::Readded).await
}

/// The same full copy into a bucket that already holds the generations but
/// never was this source's target (copied there by other means): the ids
/// recorded for the former target mean nothing in it, so only content
/// identity is left. Neither same-bytes generation may then be recorded as
/// the other's: a later permanent delete of the oldest source version must
/// not remove the target's current version.
#[tokio::test]
async fn matrix_mint_own_version_ids_full_copy_to_copied_bucket_keeps_history() -> TestResult {
    run_full_copy_keeps_history(FullCopyTarget::CopiedBucket).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FullCopyTarget {
    /// The bucket the first copy went to, removed and added again.
    Readded,
    /// Another bucket holding the same generations, added in its place.
    CopiedBucket,
}

async fn run_full_copy_keeps_history(full_copy_target: FullCopyTarget) -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let first_bucket = "matrix-mint-own-readd-dst".to_string();
    target.create_bucket(first_bucket.clone());
    // The bucket the full copy goes to.
    let target_bucket = match full_copy_target {
        FullCopyTarget::Readded => first_bucket.clone(),
        FullCopyTarget::CopiedBucket => {
            let copied = "matrix-mint-own-readd-copy".to_string();
            target.create_bucket(copied.clone());
            copied
        }
    };
    TargetMode::MintOwnVersionIds.apply(&target);
    target.reject_foreign_version_ids(true);
    target.stamp_own_upload_times(true);

    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        // Leave the resync walk (oldest version first) as the only actor, so
        // the oldest generation is always the first to look for its replica.
        ("RUSTFS_SCANNER_ENABLED", "false"),
    ]);
    let env = OdmTestEnv::start_with(OdmEnvOptions {
        env: env_vars,
        ..OdmEnvOptions::default()
    })
    .await?;
    let source_env = &env.rustfs;

    let source_bucket = "matrix-mint-own-readd-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(source_env, source_bucket).await?;
    let target_address = target.address();
    let target_options = |target_bucket| ReplicationTargetOptions {
        endpoint: &target_address,
        access_key: FAKE_ACCESS_KEY,
        secret_key: FAKE_SECRET_KEY,
        target_bucket,
        secure: false,
        skip_tls_verify: false,
        ca_cert_pem: None,
    };
    let first_arn = set_replication_target_with_options(source_env, source_bucket, target_options(&first_bucket)).await?;
    put_bucket_replication(source_env, source_bucket, &first_arn).await?;

    let key = "readd/mutable.bin";
    let generations = [0x21_u8, 0x22, 0x21];
    let mut source_versions = Vec::new();
    for fill in generations {
        let put = source_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from(payload(4 * 1024, fill)))
            .send()
            .await?;
        source_versions.push(put.version_id().ok_or("source PUT returned no version id")?.to_string());
        assert_eq!(
            wait_for_terminal_replication_status(&source_client, source_bucket, key).await?,
            "COMPLETED"
        );
    }
    wait_until("every generation replicated", || async {
        Ok(target.stored_versions(&first_bucket, key).len() == generations.len())
    })
    .await?;
    let target_client = fake_source_client(&target);
    if full_copy_target == FullCopyTarget::CopiedBucket {
        for fill in generations {
            target_client
                .put_object()
                .bucket(&target_bucket)
                .key(key)
                .body(ByteStream::from(payload(4 * 1024, fill)))
                .send()
                .await?;
        }
    }
    let replicas = target.stored_versions(&target_bucket, key);
    assert_eq!(replicas.len(), generations.len());
    // The generation the target serves for a GET without a version id.
    let current_generation = || async {
        let body = target_client
            .get_object()
            .bucket(&target_bucket)
            .key(key)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        Ok::<_, Box<dyn Error + Send + Sync>>(generations.into_iter().find(|fill| payload(4 * 1024, *fill) == body))
    };
    assert_eq!(current_generation().await?, generations.last().copied());
    let put_count = || {
        target
            .requests()
            .iter()
            .filter(|record| {
                record.bucket == target_bucket
                    && record.key.as_deref() == Some(key)
                    && record.operation == FakeTargetOperation::PutObject
            })
            .count()
    };
    assert_eq!(put_count(), generations.len());

    // Remove the target and add it again: deleting the replication
    // configuration removes its target, and the new one gets a new ARN
    // without ledger entries.
    let response = delete_bucket_replication(source_env, source_bucket).await?;
    assert!(response.status().is_success(), "DeleteBucketReplication: {}", response.status());
    let second_arn = set_replication_target_with_options(source_env, source_bucket, target_options(&target_bucket)).await?;
    assert_ne!(second_arn, first_arn, "a re-added target must get a new ARN");
    put_bucket_replication_with_delete_statuses(source_env, source_bucket, &second_arn, "Enabled", Some("Enabled")).await?;

    let (reset_arn, _reset_id) = start_bucket_replication_reset(source_env, source_bucket).await?;
    assert_eq!(reset_arn, second_arn);
    let resync = async {
        loop {
            let status = get_replication_reset_status(source_env, source_bucket, &second_arn).await?;
            if let Some(entry) = status.targets.iter().find(|entry| entry.arn == second_arn)
                && entry.status == "Completed"
            {
                return Ok::<_, Box<dyn Error + Send + Sync>>(entry.replicated_count);
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    let replicated = timeout(Duration::from_secs(90), resync)
        .await
        .map_err(|_| "existing-object resync did not complete within 90 seconds")??;
    assert!(
        replicated >= i64::try_from(generations.len())?,
        "resync must count every located replica as replicated, got {replicated}"
    );

    // Any re-driven upload shows up as an extra target version and a
    // different current body.
    for _ in 0..12 {
        let versions = target.stored_versions(&target_bucket, key);
        if versions != replicas {
            record_replay_trace(&target, &target_bucket, key)?;
            return Err(format!(
                "{key}: the full copy re-sent versions the target already lists: {versions:?}; current generation {:?}",
                current_generation().await?
            )
            .into());
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(
        put_count(),
        generations.len(),
        "a version the target already lists must not be uploaded again"
    );
    assert_eq!(
        current_generation().await?,
        generations.last().copied(),
        "the target's current version must stay the source's current one"
    );

    // Permanently delete the oldest source version.
    let journaled = target.requests().len();
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(key)
        .version_id(&source_versions[0])
        .send()
        .await?;
    wait_until("the version delete reached the target", || async {
        // A listing carries the key only as its prefix, which the journal
        // does not record; nothing else lists while the scanner is off.
        Ok(target.requests().iter().skip(journaled).any(|record| {
            record.operation == FakeTargetOperation::ListObjectVersions
                || (record.key.as_deref() == Some(key)
                    && matches!(record.operation, FakeTargetOperation::HeadObject | FakeTargetOperation::DeleteObject))
        }))
    })
    .await?;
    if full_copy_target == FullCopyTarget::Readded {
        // The full copy recorded each replica's id for the new ARN, so the
        // delete addresses the oldest generation's replica and nothing else.
        let (oldest_replica, _) = replicas.last().ok_or("no replica")?;
        wait_until("the oldest generation's replica was removed", || async {
            Ok(target.stored_versions(&target_bucket, key) == replicas[..replicas.len() - 1])
        })
        .await?;
        assert_eq!(current_generation().await?, generations.last().copied());
        let deleted: Vec<_> = target
            .requests()
            .into_iter()
            .skip(journaled)
            .filter(|record| record.key.as_deref() == Some(key) && record.operation == FakeTargetOperation::DeleteObject)
            .map(|record| record.version_id)
            .collect();
        assert_eq!(deleted, [Some(oldest_replica.clone())], "{key}: one DELETE, of the recorded replica");
        target.shutdown().await;
        return Ok(());
    }
    // Without a recorded id the replica cannot be told apart from the newest
    // one's, so the target must keep both rather than remove its current
    // version.
    for _ in 0..12 {
        let versions = target.stored_versions(&target_bucket, key);
        if versions.first() != replicas.first() {
            return Err(format!(
                "{key}: deleting the oldest source version removed the target's current version: {versions:?} (was {replicas:?}); current generation {:?}",
                current_generation().await?
            )
            .into());
        }
        sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(current_generation().await?, generations.last().copied());
    // The target refuses the source id (400), so the purge can only find the
    // replica by content, where two versions match: it must refuse as
    // ambiguous and back off, not retry the source id on every pass.
    let purge_requests: Vec<_> = target.requests().into_iter().skip(journaled).collect();
    assert!(
        purge_requests
            .iter()
            .any(|record| record.operation == FakeTargetOperation::ListObjectVersions),
        "{key}: the purge must look the replica up by content: {purge_requests:?}"
    );
    let deletes = purge_requests
        .iter()
        .filter(|record| record.key.as_deref() == Some(key) && record.operation == FakeTargetOperation::DeleteObject)
        .count();
    assert!(
        deletes <= 1,
        "{key}: an ambiguous purge must not keep retrying the source id: {deletes} DELETE requests in {purge_requests:?}"
    );

    target.shutdown().await;
    Ok(())
}

/// rustfs#10480, the replicas content identity cannot single out. The target
/// is removed and added again, so no version has a ledger entry under the new
/// ARN, but each still has the id the target's bucket assigned, recorded for
/// the former ARN. A full copy must find every replica through that id:
///
/// - same-size generations of an encrypted key share a shape, so they were
///   uploaded again and an older one ended up current;
/// - a replica uploaded in a part layout the source ETag does not describe
///   reports another ETag, so it was uploaded again on every full copy;
/// - a version whose lookups failed during one full copy stayed FAILED after
///   it, because no upload carried the write marker its retries looked for.
#[tokio::test]
async fn matrix_mint_own_version_ids_full_copy_to_readded_target_reuses_recorded_versions() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "matrix-mint-own-recorded-dst".to_string();
    target.create_bucket(target_bucket.clone());
    TargetMode::MintOwnVersionIds.apply(&target);
    target.reject_foreign_version_ids(true);
    target.stamp_own_upload_times(true);
    target.ignore_source_etags(true);

    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        // Leave the full copy as the only actor, so a failed lookup is only
        // retried by the second full copy.
        ("RUSTFS_SCANNER_ENABLED", "false"),
    ]);
    let env = OdmTestEnv::start_with(OdmEnvOptions {
        env: env_vars,
        local_kms: true,
        ..OdmEnvOptions::default()
    })
    .await?;
    let source_env = &env.rustfs;

    let source_bucket = "matrix-mint-own-recorded-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(source_env, source_bucket).await?;
    let target_address = target.address();
    let target_options = || ReplicationTargetOptions {
        endpoint: &target_address,
        access_key: FAKE_ACCESS_KEY,
        secret_key: FAKE_SECRET_KEY,
        target_bucket: &target_bucket,
        secure: false,
        skip_tls_verify: false,
        ca_cert_pem: None,
    };
    let first_arn = set_replication_target_with_options(source_env, source_bucket, target_options()).await?;
    put_bucket_replication(source_env, source_bucket, &first_arn).await?;

    // Three encrypted generations of one size.
    let encrypted_key = "recorded/encrypted.bin";
    let generations = [0x31_u8, 0x32, 0x33];
    for fill in generations {
        source_client
            .put_object()
            .bucket(source_bucket)
            .key(encrypted_key)
            .body(ByteStream::from(payload(4 * 1024, fill)))
            .server_side_encryption(ServerSideEncryption::AwsKms)
            .send()
            .await?;
        assert_eq!(
            wait_for_terminal_replication_status(&source_client, source_bucket, encrypted_key).await?,
            "COMPLETED"
        );
    }
    // A single-MD5 source ETag whose replica is uploaded in two parts.
    let layout_key = ObjectShape::OdmPreservedMd5Multipart.key();
    ObjectShape::OdmPreservedMd5Multipart.put(&env, source_bucket).await?;
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, layout_key).await?,
        "COMPLETED"
    );
    // A plain object whose lookups fail during the first full copy.
    let failing_key = "recorded/lookup-fails.bin";
    source_client
        .put_object()
        .bucket(source_bucket)
        .key(failing_key)
        .body(ByteStream::from(payload(4 * 1024, 0x41)))
        .send()
        .await?;
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, failing_key).await?,
        "COMPLETED"
    );

    let keys = [encrypted_key, layout_key, failing_key];
    wait_until("the first copy reached the target", || async {
        Ok(target.stored_versions(&target_bucket, encrypted_key).len() == generations.len()
            && target.stored_versions(&target_bucket, layout_key).len() == 1
            && target.stored_versions(&target_bucket, failing_key).len() == 1)
    })
    .await?;
    let replicas = keys.map(|key| target.stored_versions(&target_bucket, key));
    let target_client = fake_source_client(&target);
    let current_encrypted_generation = || async {
        let body = target_client
            .get_object()
            .bucket(&target_bucket)
            .key(encrypted_key)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        Ok::<_, Box<dyn Error + Send + Sync>>(generations.into_iter().find(|fill| payload(4 * 1024, *fill) == body))
    };
    assert_eq!(current_encrypted_generation().await?, generations.last().copied());

    let response = delete_bucket_replication(source_env, source_bucket).await?;
    assert!(response.status().is_success(), "DeleteBucketReplication: {}", response.status());
    let second_arn = set_replication_target_with_options(source_env, source_bucket, target_options()).await?;
    assert_ne!(second_arn, first_arn, "a re-added target must get a new ARN");
    put_bucket_replication(source_env, source_bucket, &second_arn).await?;

    let full_copy = || async {
        let (reset_arn, _reset_id) = start_bucket_replication_reset(source_env, source_bucket).await?;
        assert_eq!(reset_arn, second_arn);
        wait_until("the full copy finished", || async {
            let status = get_replication_reset_status(source_env, source_bucket, &second_arn).await?;
            Ok(status
                .targets
                .iter()
                .any(|entry| entry.arn == second_arn && matches!(entry.status.as_str(), "Completed" | "Failed")))
        })
        .await
    };
    // Whether every version of `key` reports `status` on the source.
    let every_version_is = |key: &'static str, status: &'static str| {
        let source_client = &source_client;
        async move {
            let listed = source_client
                .list_object_versions()
                .bucket(source_bucket)
                .prefix(key)
                .send()
                .await?;
            for version in listed.versions().iter().filter(|version| version.key() == Some(key)) {
                let head = source_client
                    .head_object()
                    .bucket(source_bucket)
                    .key(key)
                    .set_version_id(version.version_id().map(str::to_string))
                    .send()
                    .await?;
                if head.replication_status().is_none_or(|reported| reported.as_str() != status) {
                    return Ok::<_, Box<dyn Error + Send + Sync>>(false);
                }
            }
            Ok(true)
        }
    };

    // Every lookup of one key fails during the first full copy, which leaves
    // it FAILED for the new ARN; the second full copy is its retry.
    target.take_requests();
    target.inject_for_key(FakeTargetOperation::HeadObject, failing_key, FakeTargetFault::ResponseStatus(503), 64);
    full_copy().await?;
    wait_until("the version whose lookups fail is FAILED", || every_version_is(failing_key, "FAILED")).await?;
    target.clear_faults();
    full_copy().await?;

    let journal_uploads = |key: &str| {
        target
            .requests()
            .iter()
            .filter(|record| {
                record.key.as_deref() == Some(key)
                    && matches!(
                        record.operation,
                        FakeTargetOperation::PutObject | FakeTargetOperation::CreateMultipartUpload
                    )
            })
            .count()
    };
    let mut problems = Vec::new();
    for (key, before) in keys.into_iter().zip(&replicas) {
        if let Err(e) = wait_until("every version is COMPLETED", || every_version_is(key, "COMPLETED")).await {
            problems.push(format!("{key}: {e}"));
        }
        let uploads = journal_uploads(key);
        if uploads != 0 {
            problems.push(format!("{key}: {uploads} uploads of versions the target already holds"));
        }
        let versions = target.stored_versions(&target_bucket, key);
        if &versions != before {
            problems.push(format!("{key}: target versions changed from {before:?} to {versions:?}"));
        }
    }
    let current = current_encrypted_generation().await?;
    if current != generations.last().copied() {
        problems.push(format!("{encrypted_key}: the target's current generation is {current:?}"));
    }
    assert!(problems.is_empty(), "{problems:#?}");

    target.shutdown().await;
    Ok(())
}

/// A source with a versioned bucket replicating to a target that mints its
/// own ids, rejects foreign ones and orders versions by upload time, with the
/// scanner off so the test's own writes and full copies are the only actors.
struct ReaddedTargetFixture {
    target: FakeS3Target,
    target_bucket: String,
    env: OdmTestEnv,
    source_bucket: &'static str,
}

impl ReaddedTargetFixture {
    async fn start(source_bucket: &'static str, target_bucket: &str) -> Result<Self, Box<dyn Error + Send + Sync>> {
        let target = FakeS3Target::start().await?;
        target.create_bucket(target_bucket.to_string());
        TargetMode::MintOwnVersionIds.apply(&target);
        target.reject_foreign_version_ids(true);
        target.stamp_own_upload_times(true);

        let mut env_vars = replication_fast_env();
        env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
        env_vars.extend_from_slice(&[
            ("NO_PROXY", "127.0.0.1,localhost"),
            ("HTTP_PROXY", ""),
            ("HTTPS_PROXY", ""),
            ("RUSTFS_SCANNER_ENABLED", "false"),
        ]);
        let env = OdmTestEnv::start_with(OdmEnvOptions {
            env: env_vars,
            ..OdmEnvOptions::default()
        })
        .await?;
        env.rustfs
            .create_s3_client()
            .create_bucket()
            .bucket(source_bucket)
            .send()
            .await?;
        enable_bucket_versioning(&env.rustfs, source_bucket).await?;
        Ok(Self {
            target,
            target_bucket: target_bucket.to_string(),
            env,
            source_bucket,
        })
    }

    /// Add the target and replicate to it, deletes included; returns its ARN.
    async fn add_target(&self) -> Result<String, Box<dyn Error + Send + Sync>> {
        let address = self.target.address();
        let arn = set_replication_target_with_options(
            &self.env.rustfs,
            self.source_bucket,
            ReplicationTargetOptions {
                endpoint: &address,
                access_key: FAKE_ACCESS_KEY,
                secret_key: FAKE_SECRET_KEY,
                target_bucket: &self.target_bucket,
                secure: false,
                skip_tls_verify: false,
                ca_cert_pem: None,
            },
        )
        .await?;
        put_bucket_replication_with_delete_statuses(&self.env.rustfs, self.source_bucket, &arn, "Enabled", Some("Enabled"))
            .await?;
        Ok(arn)
    }

    /// Remove the target and add it again under a new ARN.
    async fn readd_target(&self, former_arn: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
        let response = delete_bucket_replication(&self.env.rustfs, self.source_bucket).await?;
        assert!(response.status().is_success(), "DeleteBucketReplication: {}", response.status());
        let arn = self.add_target().await?;
        assert_ne!(arn, former_arn, "a re-added target must get a new ARN");
        Ok(arn)
    }

    /// Write one generation of `key` and return its source version id.
    async fn put(&self, key: &str, fill: u8) -> Result<String, Box<dyn Error + Send + Sync>> {
        let put = self
            .env
            .rustfs
            .create_s3_client()
            .put_object()
            .bucket(self.source_bucket)
            .key(key)
            .body(ByteStream::from(payload(4 * 1024, fill)))
            .send()
            .await?;
        Ok(put.version_id().ok_or("source PUT returned no version id")?.to_string())
    }

    /// The first byte of what the target serves for `key` without a version id.
    async fn target_current_fill(&self, key: &str) -> Result<Option<u8>, Box<dyn Error + Send + Sync>> {
        let body = fake_source_client(&self.target)
            .get_object()
            .bucket(&self.target_bucket)
            .key(key)
            .send()
            .await?
            .body
            .collect()
            .await?
            .into_bytes();
        Ok(body.first().copied())
    }
}

/// The id recorded for a former target is trusted as this version's replica.
/// A version made by restoring an older one through CopyObject carries the
/// older version's record, which names the older version's replica: reading
/// it for the copy's first write would report the copy replicated without
/// uploading it, and the restore would never reach the target.
#[tokio::test]
async fn matrix_mint_own_version_ids_readded_target_uploads_a_version_restored_by_copy() -> TestResult {
    init_logging();

    let fixture = ReaddedTargetFixture::start("matrix-mint-own-restored-src", "matrix-mint-own-restored-dst").await?;
    let source_client = fixture.env.rustfs.create_s3_client();
    let source_bucket = fixture.source_bucket;
    let first_arn = fixture.add_target().await?;

    let key = "restored/self.bin";
    let mut source_versions = Vec::new();
    for fill in [0x61_u8, 0x62] {
        source_versions.push(fixture.put(key, fill).await?);
        assert_eq!(
            wait_for_terminal_replication_status(&source_client, source_bucket, key).await?,
            "COMPLETED"
        );
    }
    wait_until("both generations replicated", || async {
        Ok(fixture.target.stored_versions(&fixture.target_bucket, key).len() == 2)
    })
    .await?;
    assert_eq!(fixture.target_current_fill(key).await?, Some(0x62));

    // No full copy: the older generation is recorded for the former ARN only.
    fixture.readd_target(&first_arn).await?;
    source_client
        .copy_object()
        .bucket(source_bucket)
        .key(key)
        .copy_source(format!("{source_bucket}/{key}?versionId={}", source_versions[0]))
        .send()
        .await?;

    wait_until("the restored version reached the target", || async {
        Ok(fixture.target.stored_versions(&fixture.target_bucket, key).len() == 3)
    })
    .await?;
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, key).await?,
        "COMPLETED"
    );
    assert_eq!(
        fixture.target_current_fill(key).await?,
        Some(0x61),
        "the target must serve the restored generation"
    );

    fixture.target.shutdown().await;
    Ok(())
}

/// Two versions with the same content, of which only the newer was
/// replicated before the target was removed. The one replica matches the
/// content of both and is recorded for the former ARN on the newer one. The
/// older one must not take it, neither in the full copy to the re-added
/// target nor when it is permanently deleted before that copy: with two
/// owners, a delete of either source version removes the other's replica.
#[tokio::test]
async fn matrix_mint_own_version_ids_full_copy_to_readded_target_keeps_same_content_versions_apart() -> TestResult {
    init_logging();

    let fixture = ReaddedTargetFixture::start("matrix-mint-own-apart-src", "matrix-mint-own-apart-dst").await?;
    let source_client = fixture.env.rustfs.create_s3_client();
    let source_bucket = fixture.source_bucket;

    // Written before the bucket replicates: no status, no record.
    let key = "apart/same-content.bin";
    let early_key = "apart/deleted-before-the-copy.bin";
    let unreplicated = fixture.put(key, 0x71).await?;
    let early_unreplicated = fixture.put(early_key, 0x72).await?;
    let first_arn = fixture.add_target().await?;
    for (key, fill) in [(key, 0x71), (early_key, 0x72)] {
        fixture.put(key, fill).await?;
        assert_eq!(
            wait_for_terminal_replication_status(&source_client, source_bucket, key).await?,
            "COMPLETED"
        );
        wait_until("the newer version replicated", || async {
            Ok(fixture.target.stored_versions(&fixture.target_bucket, key).len() == 1)
        })
        .await?;
    }
    let early_replica = fixture.target.stored_versions(&fixture.target_bucket, early_key);

    let second_arn = fixture.readd_target(&first_arn).await?;
    let journaled = fixture.target.requests().len();
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(early_key)
        .version_id(&early_unreplicated)
        .send()
        .await?;
    wait_until("the delete looked for a replica on the target", || async {
        Ok(fixture
            .target
            .requests()
            .iter()
            .skip(journaled)
            .any(|record| record.operation == FakeTargetOperation::ListObjectVersions))
    })
    .await?;
    sleep(Duration::from_secs(3)).await;
    assert_eq!(
        fixture.target.stored_versions(&fixture.target_bucket, early_key),
        early_replica,
        "the surviving version must keep its replica"
    );

    start_bucket_replication_reset(&fixture.env.rustfs, source_bucket).await?;
    wait_until("the full copy finished", || async {
        let status = get_replication_reset_status(&fixture.env.rustfs, source_bucket, &second_arn).await?;
        Ok(status
            .targets
            .iter()
            .any(|entry| entry.arn == second_arn && matches!(entry.status.as_str(), "Completed" | "Failed")))
    })
    .await?;
    wait_until("each version has a replica of its own", || async {
        Ok(fixture.target.stored_versions(&fixture.target_bucket, key).len() == 2)
    })
    .await?;

    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(key)
        .version_id(&unreplicated)
        .send()
        .await?;
    wait_until("the deleted version's replica was removed", || async {
        Ok(fixture.target.stored_versions(&fixture.target_bucket, key).len() < 2)
    })
    .await?;
    // A second DELETE through a shared record would follow at once.
    sleep(Duration::from_secs(3)).await;
    assert_eq!(
        fixture.target.stored_versions(&fixture.target_bucket, key).len(),
        1,
        "the surviving version must keep its replica"
    );
    assert_eq!(fixture.target_current_fill(key).await?, Some(0x71));

    fixture.target.shutdown().await;
    Ok(())
}

/// CopyObject with the default COPY directive builds the new version from the
/// metadata of the version it copies. The version id a target assigned to
/// that source version is its replica's address, not the copy's: carried
/// over, the copy's first replication finds the older replica under it,
/// matches its bytes and reports COMPLETED without uploading. Restoring an
/// older generation onto the same key then never reaches the target, which
/// keeps serving the newer one.
#[tokio::test]
async fn matrix_mint_own_version_ids_copy_of_replicated_version_is_uploaded() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "matrix-mint-own-copy-dst".to_string();
    target.create_bucket(target_bucket.clone());
    TargetMode::MintOwnVersionIds.apply(&target);
    target.reject_foreign_version_ids(true);
    target.stamp_own_upload_times(true);

    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        // The copy's own first replication is the only actor: a scanner
        // re-drive must not be what delivers it.
        ("RUSTFS_SCANNER_ENABLED", "false"),
    ]);
    let env = OdmTestEnv::start_with(OdmEnvOptions {
        env: env_vars,
        ..OdmEnvOptions::default()
    })
    .await?;
    let source_env = &env.rustfs;

    let source_bucket = "matrix-mint-own-copy-src";
    let source_client = source_env.create_s3_client();
    source_client.create_bucket().bucket(source_bucket).send().await?;
    enable_bucket_versioning(source_env, source_bucket).await?;
    let target_address = target.address();
    let arn = set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target_address,
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: &target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication_with_delete_statuses(source_env, source_bucket, &arn, "Enabled", Some("Enabled")).await?;

    let key = "copy/restored.bin";
    let generations = [0x61_u8, 0x62];
    let mut source_versions = Vec::new();
    for fill in generations {
        let put = source_client
            .put_object()
            .bucket(source_bucket)
            .key(key)
            .body(ByteStream::from(payload(4 * 1024, fill)))
            .send()
            .await?;
        source_versions.push(put.version_id().ok_or("source PUT returned no version id")?.to_string());
        assert_eq!(
            wait_for_terminal_replication_status(&source_client, source_bucket, key).await?,
            "COMPLETED"
        );
    }
    let replicas = target.stored_versions(&target_bucket, key);
    assert_eq!(
        replicas.len(),
        generations.len(),
        "{key}: every generation must be replicated: {replicas:?}"
    );
    let target_client = fake_source_client(&target);
    // The generation the target serves for a GET without a version id.
    let current_generation = |key: &'static str| {
        let target_client = &target_client;
        let target_bucket = &target_bucket;
        async move {
            let body = target_client
                .get_object()
                .bucket(target_bucket)
                .key(key)
                .send()
                .await?
                .body
                .collect()
                .await?
                .into_bytes();
            Ok::<_, Box<dyn Error + Send + Sync>>(generations.into_iter().find(|fill| payload(4 * 1024, *fill) == body))
        }
    };
    assert_eq!(current_generation(key).await?, Some(0x62));
    let put_count = |key: &str| {
        target
            .requests()
            .iter()
            .filter(|record| record.key.as_deref() == Some(key) && record.operation == FakeTargetOperation::PutObject)
            .count()
    };
    assert_eq!(put_count(key), generations.len());

    // Restore the older generation onto the same key.
    let restored = source_client
        .copy_object()
        .bucket(source_bucket)
        .key(key)
        .copy_source(format!("{source_bucket}/{key}?versionId={}", source_versions[0]))
        .send()
        .await?;
    let restored_version = restored
        .version_id()
        .ok_or("the restoring copy returned no version id")?
        .to_string();
    assert!(
        !source_versions.contains(&restored_version),
        "the restoring copy must create a new source version"
    );
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, key).await?,
        "COMPLETED"
    );
    let mut failures = Vec::new();
    // COMPLETED is recorded after the upload, so the target is settled here.
    let after_restore = target.stored_versions(&target_bucket, key);
    if after_restore.len() != generations.len() + 1 {
        failures.push(format!(
            "{key}: the restored version is COMPLETED on the source but the target holds {} versions, expected {}: {after_restore:?}",
            after_restore.len(),
            generations.len() + 1
        ));
    }
    if put_count(key) != generations.len() + 1 {
        failures.push(format!(
            "{key}: the restored version must be uploaded, the target saw {} PUTs",
            put_count(key)
        ));
    }
    let serving = current_generation(key).await?;
    if serving != Some(0x61) {
        failures.push(format!(
            "{key}: the target must serve the restored generation 0x61, it serves {serving:?}"
        ));
    }
    if !replicas.iter().all(|replica| after_restore.contains(replica)) {
        failures.push(format!(
            "{key}: the restore must not replace an earlier replica: {replicas:?} became {after_restore:?}"
        ));
    }

    // The restored version owns its own replica: permanently deleting it
    // removes that replica and no other. Addressed through an inherited
    // record, the delete would remove the replica of the generation it was
    // copied from, which the source still holds.
    let journaled = target.requests().len();
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(key)
        .version_id(&restored_version)
        .send()
        .await?;
    let purge = wait_until("the delete of the restored version to leave the earlier replicas", || async {
        Ok(target
            .requests()
            .iter()
            .skip(journaled)
            .any(|record| record.key.as_deref() == Some(key) && record.operation == FakeTargetOperation::DeleteObject)
            && target.stored_versions(&target_bucket, key) == replicas)
    })
    .await;
    if let Err(err) = purge {
        failures.push(format!(
            "{key}: {err}: the target holds {:?}, expected {replicas:?}",
            target.stored_versions(&target_bucket, key)
        ));
    }

    // A copy onto another key is a new object as well. Nothing on the target
    // carries a version of this key yet, so asking for one under an id the
    // target assigned to the source key means the record travelled with the
    // copy.
    let other_key = "copy/elsewhere.bin";
    let journaled = target.requests().len();
    source_client
        .copy_object()
        .bucket(source_bucket)
        .key(other_key)
        .copy_source(format!("{source_bucket}/{key}?versionId={}", source_versions[1]))
        .send()
        .await?;
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, other_key).await?,
        "COMPLETED"
    );
    let inherited_lookups: Vec<_> = target
        .requests()
        .into_iter()
        .skip(journaled)
        .filter(|record| {
            record.key.as_deref() == Some(other_key)
                && record
                    .version_id
                    .as_ref()
                    .is_some_and(|version_id| replicas.iter().any(|(replica, _)| replica == version_id))
        })
        .map(|record| (record.operation, record.version_id))
        .collect();
    if !inherited_lookups.is_empty() {
        failures.push(format!(
            "{other_key}: the copy was looked up under version ids the target assigned to {key}: {inherited_lookups:?}"
        ));
    }
    let other_replicas = target.stored_versions(&target_bucket, other_key);
    if other_replicas.len() != 1 || put_count(other_key) != 1 {
        failures.push(format!(
            "{other_key}: expected one uploaded replica, the target holds {other_replicas:?} after {} PUTs",
            put_count(other_key)
        ));
    }
    let serving = current_generation(other_key).await?;
    if serving != Some(0x62) {
        failures.push(format!(
            "{other_key}: the target must serve the copied generation 0x62, it serves {serving:?}"
        ));
    }

    target.shutdown().await;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

/// rustfs/backlog#2340 (pending purge lifecycle): a permanent delete whose
/// replication keeps failing leaves the version in xl.meta as a PENDING purge,
/// hidden from listings. Once the bucket's replication configuration is
/// removed nothing can ever confirm that purge remotely, so the delete worker
/// must settle it locally (abandoned, with the replica left on the former
/// target) — otherwise the bucket stays `BucketNotEmpty` forever with a
/// residue the client cannot see.
#[tokio::test]
async fn matrix_removed_replication_config_abandons_pending_purge() -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = "matrix-abandoned-purge-dst".to_string();
    target.create_bucket_with_object_lock(target_bucket.clone());
    TargetMode::MintOwnVersionIds.apply(&target);

    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[
        ("NO_PROXY", "127.0.0.1,localhost"),
        ("HTTP_PROXY", ""),
        ("HTTPS_PROXY", ""),
        // The scanner heal pass is what revisits a pending purge.
        ("RUSTFS_SCANNER_CYCLE", "1"),
        ("RUSTFS_SCANNER_START_DELAY_SECS", "1"),
    ]);
    let env = OdmTestEnv::start_with(OdmEnvOptions {
        env: env_vars,
        ..OdmEnvOptions::default()
    })
    .await?;
    let source_env = &env.rustfs;

    let source_bucket = "matrix-abandoned-purge-src";
    let source_client = source_env.create_s3_client();
    source_client
        .create_bucket()
        .bucket(source_bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    enable_bucket_versioning(source_env, source_bucket).await?;
    let target_arn = set_replication_target_with_options(
        source_env,
        source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: &target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication_with_delete_statuses(source_env, source_bucket, &target_arn, "Enabled", Some("Enabled")).await?;

    let key = "purge/orphaned.bin";
    let put = source_client
        .put_object()
        .bucket(source_bucket)
        .key(key)
        .body(ByteStream::from(payload(4 * 1024, 0x07)))
        .send()
        .await?;
    let source_version = put.version_id().ok_or("source PUT returned no version id")?.to_string();
    assert_eq!(
        wait_for_terminal_replication_status(&source_client, source_bucket, key).await?,
        "COMPLETED"
    );
    let replica = single_target_version(&target, &target_bucket, key)?;

    // The target refuses every purge: the version stays a pending purge.
    // More refusals than any scanner cycle can consume within the test.
    target.inject_for_key(FakeTargetOperation::DeleteObject, key, FakeTargetFault::ResponseStatus(503), 4_000);
    source_client
        .delete_object()
        .bucket(source_bucket)
        .key(key)
        .version_id(&source_version)
        .send()
        .await?;
    wait_until("the refused purge to reach the target at least once", || async {
        Ok(target.count_requests(FakeTargetOperation::DeleteObject, key) >= 1)
    })
    .await?;
    let listed = source_client.list_object_versions().bucket(source_bucket).send().await?;
    assert!(
        listed.versions().is_empty() && listed.delete_markers().is_empty(),
        "a pending purge is hidden from listings: {listed:?}"
    );
    let blocked = source_client.delete_bucket().bucket(source_bucket).send().await;
    assert!(
        blocked
            .as_ref()
            .err()
            .and_then(|err| err.as_service_error())
            .is_some_and(|err| err.code() == Some("BucketNotEmpty")),
        "the hidden pending purge must block DeleteBucket while the target is still configured: {blocked:?}"
    );

    // Removing the replication configuration orphans the purge; the scanner
    // heal pass must settle it locally so the bucket becomes deletable.
    let response = delete_bucket_replication(source_env, source_bucket).await?;
    assert!(response.status().is_success(), "DeleteBucketReplication: {}", response.status());
    wait_until("DeleteBucket to succeed once the orphaned purge is abandoned", || async {
        match source_client.delete_bucket().bucket(source_bucket).send().await {
            Ok(_) => Ok(true),
            Err(err) if err.as_service_error().is_some_and(|err| err.code() == Some("BucketNotEmpty")) => Ok(false),
            Err(err) => Err(err.into()),
        }
    })
    .await?;
    // Abandoned means abandoned: the replica stays on the former target and,
    // once the attempts in flight at removal time have drained, no further
    // purge attempts are sent to it.
    assert_eq!(
        single_target_version(&target, &target_bucket, key)?,
        replica,
        "an abandoned purge must not touch the replica on the former target"
    );
    sleep(Duration::from_secs(3)).await;
    let settled = target.count_requests(FakeTargetOperation::DeleteObject, key);
    sleep(Duration::from_secs(3)).await;
    assert_eq!(
        target.count_requests(FakeTargetOperation::DeleteObject, key),
        settled,
        "purge attempts must stop once the target is no longer configured"
    );

    target.shutdown().await;
    Ok(())
}

fn single_target_version(target: &FakeS3Target, target_bucket: &str, key: &str) -> Result<String, Box<dyn Error + Send + Sync>> {
    let versions = target.stored_versions(target_bucket, key);
    match versions.as_slice() {
        [(version_id, false)] => Ok(version_id.clone()),
        other => Err(format!("{key}: expected exactly one live target version, got {other:?}").into()),
    }
}

/// The target keeps holding exactly `version_id` for a few scanner cycles: a
/// re-driven PUT or a wrong delete would show up here.
async fn assert_stable_single_version(target: &FakeS3Target, target_bucket: &str, key: &str, version_id: &str) -> TestResult {
    for _ in 0..8 {
        let versions = target.stored_versions(target_bucket, key);
        if versions.len() != 1 || versions[0].0 != version_id {
            return Err(
                format!("{key}: target versions drifted from the single expected replica {version_id}: {versions:?}").into(),
            );
        }
        sleep(Duration::from_millis(500)).await;
    }
    Ok(())
}

async fn wait_until<F, Fut>(what: &str, mut probe: F) -> TestResult
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool, Box<dyn Error + Send + Sync>>>,
{
    let wait = async {
        loop {
            if probe().await? {
                return Ok::<_, Box<dyn Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    timeout(Duration::from_secs(90), wait)
        .await
        .map_err(|_| format!("{what} did not happen within 90 seconds"))?
}

/// Wait until `key` is COMPLETED on the source and, for the observation
/// window after that, the target still holds the expected number of versions.
async fn wait_for_replication_status_and_version_count(
    source_client: &Client,
    source_bucket: &str,
    target: &FakeS3Target,
    target_bucket: &str,
    key: &str,
    expected_count: usize,
) -> TestResult {
    // A lost PUT response may temporarily report FAILED before recovery
    // can prove the replica exists. Wait for COMPLETED alone.
    let converged = async {
        loop {
            let head = source_client.head_object().bucket(source_bucket).key(key).send().await?;
            if head.replication_status().is_some_and(|status| status.as_str() == "COMPLETED") {
                return Ok::<_, Box<dyn Error + Send + Sync>>(());
            }
            sleep(Duration::from_millis(250)).await;
        }
    };
    let outcome = timeout(Duration::from_secs(90), converged).await;
    if !matches!(outcome, Ok(Ok(()))) {
        record_replay_trace(target, target_bucket, key)?;
        return outcome.map_err(|_| format!("{key}: heal re-drive did not converge to COMPLETED within 90 seconds"))?;
    }
    // Observe the target through several recovery intervals. A duplicate
    // would show up here as an extra stored version.
    for _ in 0..12 {
        let versions = target.stored_versions(target_bucket, key);
        if versions.len() != expected_count {
            record_replay_trace(target, target_bucket, key)?;
            return Err(format!("{key}: expected {expected_count} live target versions, got {}", versions.len()).into());
        }
        sleep(Duration::from_millis(500)).await;
    }
    record_replay_trace(target, target_bucket, key)
}

fn record_replay_trace(target: &FakeS3Target, target_bucket: &str, key: &str) -> TestResult {
    let Some(trace) = std::env::var_os("RUSTFS_E2E_REPLAY_TRACE") else {
        return Ok(());
    };
    let requests = target.requests();
    let events: Vec<_> = requests
        .iter()
        .filter(|record| {
            record.bucket == target_bucket && (record.key.as_deref() == Some(key) || record.prefix.as_deref() == Some(key))
        })
        .map(|record| {
            let version = |id: Option<&str>| id.and_then(|id| uuid::Uuid::parse_str(id).ok()).map(|id| id.to_string());
            let response = record.prepared_response.as_ref();
            serde_json::json!({
                "operation": format!("{:?}", record.operation),
                "requested_version": version(record.version_id.as_deref().or(record.source_version_id.as_deref())),
                "status": response.map(|response| response.status),
                "assigned_version": version(response.and_then(|response| response.version_id.as_deref())),
            })
        })
        .collect();
    std::fs::write(trace, serde_json::to_vec_pretty(&events)?)?;
    Ok(())
}

#[tokio::test]
async fn matrix_baseline_target() -> TestResult {
    run_row(TargetMode::Baseline).await
}

#[tokio::test]
async fn matrix_reject_aws_chunked_target() -> TestResult {
    run_row(TargetMode::RejectAwsChunked).await
}

#[tokio::test]
async fn matrix_require_checksum_with_object_lock_target() -> TestResult {
    run_row(TargetMode::RequireChecksumWithObjectLock).await
}

#[tokio::test]
async fn matrix_require_checksum_with_default_retention_target() -> TestResult {
    run_row(TargetMode::RequireChecksumWithDefaultRetention).await
}

#[tokio::test]
async fn matrix_mint_own_version_ids_target() -> TestResult {
    run_row(TargetMode::MintOwnVersionIds).await
}

#[tokio::test]
async fn matrix_computes_own_etags_target() -> TestResult {
    run_row(TargetMode::ComputesOwnEtags).await
}

/// Every known-red entry must name a real cell and an issue, and the lookup
/// must round-trip, so a stale or mistyped entry cannot silently pin nothing.
#[test]
fn known_failing_table_names_real_cells() {
    for (mode, shape, issue) in KNOWN_FAILING_CELLS {
        assert!(
            TargetMode::ALL.contains(mode) && ObjectShape::ALL.contains(shape),
            "{mode:?}/{shape:?} is not a matrix cell"
        );
        assert!(
            issue.starts_with("rustfs#") || issue.starts_with("rustfs/backlog#"),
            "{issue} must name an open issue"
        );
        assert_eq!(expectation(*mode, *shape), Expectation::KnownFailing(issue));
    }
    let red_cells = TargetMode::ALL
        .iter()
        .flat_map(|mode| ObjectShape::ALL.iter().map(move |shape| (*mode, *shape)))
        .filter(|(mode, shape)| matches!(expectation(*mode, *shape), Expectation::KnownFailing(_)))
        .count();
    assert_eq!(red_cells, KNOWN_FAILING_CELLS.len());
}

async fn run_row(mode: TargetMode) -> TestResult {
    init_logging();

    let target = FakeS3Target::start().await?;
    let target_bucket = format!("matrix-{}-dst", mode.slug());
    if mode == TargetMode::RequireChecksumWithDefaultRetention {
        target.create_bucket_with_default_retention(target_bucket.clone());
    } else {
        target.create_bucket_with_object_lock(target_bucket.clone());
    }
    mode.apply(&target);

    let mut env_vars = replication_fast_env();
    env_vars.extend_from_slice(LOOPBACK_REPLICATION_TARGET_ENV);
    env_vars.extend_from_slice(&[("NO_PROXY", "127.0.0.1,localhost"), ("HTTP_PROXY", ""), ("HTTPS_PROXY", "")]);
    // Compress `CompressedMultipart` and nothing else: the default lists also
    // match `.bin` and `binary/octet-stream`, which every other shape uses.
    env_vars.extend_from_slice(&[
        ("RUSTFS_COMPRESSION_ENABLED", "true"),
        ("RUSTFS_COMPRESSION_MULTIPART_ENABLED", "true"),
        ("RUSTFS_COMPRESSION_EXTENSIONS", ".txt"),
        ("RUSTFS_COMPRESSION_MIME_TYPES", "text/plain"),
    ]);
    let env = OdmTestEnv::start_with(OdmEnvOptions {
        env: env_vars,
        // The managed-SSE shapes use the local KMS.
        local_kms: true,
        ..OdmEnvOptions::default()
    })
    .await?;
    let source_env = &env.rustfs;

    let source_bucket = format!("matrix-{}-src", mode.slug());
    let source_client = source_env.create_s3_client();
    source_client
        .create_bucket()
        .bucket(&source_bucket)
        .object_lock_enabled_for_bucket(true)
        .send()
        .await?;
    enable_bucket_versioning(source_env, &source_bucket).await?;
    let target_arn = set_replication_target_with_options(
        source_env,
        &source_bucket,
        ReplicationTargetOptions {
            endpoint: &target.address(),
            access_key: FAKE_ACCESS_KEY,
            secret_key: FAKE_SECRET_KEY,
            target_bucket: &target_bucket,
            secure: false,
            skip_tls_verify: false,
            ca_cert_pem: None,
        },
    )
    .await?;
    put_bucket_replication(source_env, &source_bucket, &target_arn).await?;

    let target_client = fake_source_client(&target);
    let mut failures = Vec::new();
    for shape in ObjectShape::ALL {
        let cell = format!("{}/{:?}", mode.slug(), shape);
        let expected_body = shape.put(&env, &source_bucket).await?;
        let status = wait_for_terminal_replication_status(&source_client, &source_bucket, shape.key()).await?;
        if shape == ObjectShape::OdmPreservedMd5Multipart {
            assert_eq!(
                env.source.count_requests(FakeTargetOperation::GetObject, shape.key()),
                2,
                "one passthrough GET plus one background pull; replication must read the persisted local parts"
            );
        }
        let journal = target.requests();
        let outcome = match expectation(mode, shape) {
            Expectation::Completed => {
                check_completed_cell(mode, &status, &target_client, &target_bucket, shape, &expected_body, &journal).await
            }
            Expectation::KnownFailing(issue) => check_known_failing_cell(&cell, issue, &status, shape, &journal),
        };
        if let Err(err) = outcome {
            failures.push(format!("{cell}: {err}"));
        }
    }

    target.shutdown().await;
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{} matrix cell(s) violated their expectation:\n  {}",
            failures.len(),
            failures.join("\n  ")
        )
        .into())
    }
}

async fn check_completed_cell(
    mode: TargetMode,
    status: &str,
    target_client: &Client,
    target_bucket: &str,
    shape: ObjectShape,
    expected_body: &Bytes,
    journal: &[RequestRecord],
) -> TestResult {
    let cell = format!("{}/{:?}", mode.slug(), shape);
    if status != "COMPLETED" {
        return Err(format!("expected COMPLETED, source reports {status}").into());
    }
    let stored = target_client
        .get_object()
        .bucket(target_bucket)
        .key(shape.key())
        .send()
        .await
        .map_err(|err| format!("target GET failed after COMPLETED: {err}"))?
        .body
        .collect()
        .await?
        .into_bytes();
    if stored != *expected_body {
        return Err(format!(
            "target holds {} bytes that differ from the {} source bytes (COMPLETED over a corrupted replica)",
            stored.len(),
            expected_body.len()
        )
        .into());
    }
    // The wire shape the cell relies on: plain signed payloads (rustfs#6853)
    // for every upload of this key, and the lock headers present exactly when
    // the shape carries them.
    let uploads: Vec<&RequestRecord> = journal
        .iter()
        .filter(|record| {
            record.key.as_deref() == Some(shape.key())
                && matches!(
                    record.operation,
                    FakeTargetOperation::PutObject | FakeTargetOperation::UploadPart | FakeTargetOperation::CreateMultipartUpload
                )
        })
        .collect();
    if uploads.is_empty() {
        return Err("no upload reached the target although the source reports COMPLETED".into());
    }
    if shape == ObjectShape::OdmPreservedMd5Multipart {
        let key_requests: Vec<_> = journal
            .iter()
            .filter(|record| record.key.as_deref() == Some(shape.key()))
            .collect();
        for operation in [
            FakeTargetOperation::CreateMultipartUpload,
            FakeTargetOperation::CompleteMultipartUpload,
        ] {
            if !key_requests.iter().any(|record| record.operation == operation) {
                return Err(format!("preserved-MD5 multipart object did not use {operation:?}").into());
            }
        }
        if key_requests
            .iter()
            .any(|record| record.operation == FakeTargetOperation::PutObject)
        {
            return Err("preserved-MD5 multipart object used a single PutObject".into());
        }
        let mut part_numbers: Vec<_> = key_requests
            .iter()
            .filter(|record| record.operation == FakeTargetOperation::UploadPart)
            .map(|record| record.part_number)
            .collect();
        part_numbers.sort_unstable();
        part_numbers.dedup();
        if part_numbers != [Some(1), Some(2)] {
            return Err(format!("preserved-MD5 multipart object uploaded unexpected parts: {part_numbers:?}").into());
        }
    }
    // Under a default retention a managed-SSE source has no wire MD5, so its
    // integrity header is an SDK trailer checksum; every other upload stays
    // a plain signed payload.
    let sdk_checksum_allowed = mode == TargetMode::RequireChecksumWithDefaultRetention
        && (matches!(shape, ObjectShape::SseS3 | ObjectShape::SseKms) || shape.parts_lack_wire_md5());
    if !sdk_checksum_allowed && let Some(framed) = uploads.iter().find(|record| record.transport.aws_chunked) {
        return Err(format!("{cell}: an upload went out aws-chunked (rustfs#6853 framing): {framed:?}").into());
    }
    // rustfs#10477 contract: under a default retention every body-bearing
    // upload carries an integrity header, lock headers or not.
    if mode == TargetMode::RequireChecksumWithDefaultRetention
        && let Some(bare) = uploads.iter().find(|record| {
            matches!(record.operation, FakeTargetOperation::PutObject | FakeTargetOperation::UploadPart)
                && record.transport.content_md5.is_none()
                && record.transport.checksum_headers.is_empty()
        })
    {
        return Err(format!("an upload into a default-retention bucket went out without an integrity header: {bare:?}").into());
    }
    // rustfs#10477: those parts have no MD5 to send, so each carries the
    // CRC32 the upload announced. This also proves the source really stored
    // the shape transformed: a plaintext part would carry Content-MD5.
    if mode == TargetMode::RequireChecksumWithDefaultRetention
        && shape.parts_lack_wire_md5()
        && let Some(part) = uploads.iter().find(|record| {
            record.operation == FakeTargetOperation::UploadPart
                && !(record.transport.aws_chunked
                    && record.transport.content_md5.is_none()
                    && record
                        .transport
                        .checksum_headers
                        .iter()
                        .any(|name| name == "x-amz-sdk-checksum-algorithm"))
        })
    {
        return Err(format!("a part without a wire MD5 went out without an SDK checksum: {part:?}").into());
    }
    let lock_headers_seen = uploads.iter().any(|record| record.transport.object_lock_params);
    if lock_headers_seen != shape.carries_object_lock_params() {
        return Err(format!(
            "object lock headers on the wire: {lock_headers_seen}, shape carries them: {}",
            shape.carries_object_lock_params()
        )
        .into());
    }
    // rustfs#7082 contract: every PutObject that carries Object Lock
    // parameters also carries Content-MD5 or an x-amz-checksum-* header,
    // whatever the target's own policy is.
    if let Some(bare) = uploads.iter().find(|record| {
        record.operation == FakeTargetOperation::PutObject
            && record.transport.object_lock_params
            && record.transport.content_md5.is_none()
            && record.transport.checksum_headers.is_empty()
    }) {
        return Err(format!("a locked PutObject went out without any integrity header (rustfs#7082): {bare:?}").into());
    }
    // rustfs/backlog#2340 contract: a source checksum reaches the target as
    // the `x-amz-checksum-*` header, not as user metadata; every PutObject of
    // the shape carries it.
    if let Some(header) = shape.forwarded_checksum_header()
        && let Some(missing) = uploads.iter().find(|record| {
            record.operation == FakeTargetOperation::PutObject
                && !record.transport.checksum_headers.iter().any(|name| name == header)
        })
    {
        return Err(
            format!("a PutObject went out without the source's {header} header (rustfs/backlog#2340): {missing:?}").into(),
        );
    }
    Ok(())
}

fn check_known_failing_cell(cell: &str, issue: &str, status: &str, shape: ObjectShape, journal: &[RequestRecord]) -> TestResult {
    if status == "COMPLETED" {
        return Err(format!(
            "XPASS: {cell} reached COMPLETED but the expectation table pins it to {issue}; \
             the fix landed, so flip this cell to Expectation::Completed in the same PR"
        )
        .into());
    }
    if status != "FAILED" {
        return Err(format!("expected FAILED ({issue}), source reports {status}").into());
    }
    // Fail for the recorded reason, not by accident: the PUT carried the lock
    // headers and no integrity header at all.
    let rejected = journal.iter().any(|record| {
        record.operation == FakeTargetOperation::PutObject
            && record.key.as_deref() == Some(shape.key())
            && record.transport.object_lock_params
            && record.transport.content_md5.is_none()
            && record.transport.checksum_headers.is_empty()
    });
    if !rejected {
        return Err(format!(
            "FAILED, but not for the {issue} reason (a locked PUT without Content-MD5 / x-amz-checksum-*); journal: {journal:?}"
        )
        .into());
    }
    Ok(())
}

/// First terminal replication status (`COMPLETED` or `FAILED`) the source
/// reports for the key.
async fn wait_for_terminal_replication_status(
    client: &Client,
    bucket: &str,
    key: &str,
) -> Result<String, Box<dyn Error + Send + Sync>> {
    let wait = async {
        loop {
            let head = client.head_object().bucket(bucket).key(key).send().await?;
            match head.replication_status().map(|status| status.as_str().to_string()) {
                Some(status) if status == "COMPLETED" || status == "FAILED" => return Ok(status),
                _ => sleep(Duration::from_millis(200)).await,
            }
        }
    };
    match timeout(Duration::from_secs(90), wait).await {
        Ok(result) => result,
        Err(_) => Err(format!("{key} reached no terminal replication status within 90 seconds").into()),
    }
}

async fn odm_preserved_md5_multipart(env: &OdmTestEnv, bucket: &str, key: &str) -> Result<Bytes, Box<dyn Error + Send + Sync>> {
    const PART_SIZE: usize = 5 * 1024 * 1024;
    let origin_bucket = format!("{bucket}-origin");
    env.source.create_bucket_with_mode(&origin_bucket, BucketMode::Unversioned);
    let mut spec = env.fake_source_spec(&origin_bucket);
    // Below the 16 MiB inline default the pull is one tee'd PUT with a single
    // part; force the passthrough + background multipart write-back instead.
    spec.policy.inline_max_bytes = 4096;
    spec.policy.multipart_part_size_bytes = PART_SIZE as u64;
    spec.policy.preserve_etag = true;
    env.configure_and_wait(bucket, &spec).await?;

    // A normal source PUT produces the MD5 ETag; only ODM chooses the local parts.
    let body = payload(PART_SIZE + 4096, 0x66);
    let source_put = env
        .source_client()
        .put_object()
        .bucket(&origin_bucket)
        .key(key)
        .body(ByteStream::from(body.clone()))
        .send()
        .await?;
    let source_etag = source_put.e_tag().ok_or("source PUT omitted its ETag")?.trim_matches('"');
    assert_eq!(source_etag.len(), 32, "source fixture must have a single-PUT MD5 ETag");
    assert!(source_etag.bytes().all(|byte| byte.is_ascii_hexdigit()));

    let pulled = env.raw_get(bucket, key).await?;
    assert_eq!(pulled.status, 200, "{}", String::from_utf8_lossy(&pulled.body));
    assert_eq!(pulled.body, body);
    assert!(
        env.wait_local_listed(bucket, key, Duration::from_secs(30)).await?,
        "ODM must persist the object"
    );
    let attributes = env
        .client
        .get_object_attributes()
        .bucket(bucket)
        .key(key)
        .object_attributes(ObjectAttributes::Etag)
        .object_attributes(ObjectAttributes::ObjectParts)
        .object_attributes(ObjectAttributes::Checksum)
        .send()
        .await?;
    assert_eq!(attributes.e_tag().map(|etag| etag.trim_matches('"')), Some(source_etag));
    let parts = attributes
        .object_parts()
        .ok_or("the ODM copy must expose its two local parts")?;
    assert_eq!(parts.total_parts_count(), Some(2));
    assert_eq!(parts.max_parts(), None);
    assert_eq!(parts.is_truncated(), None);
    assert!(
        parts.parts().is_empty(),
        "AWS S3 omits the part list for an unchecksummed multipart object (#10716): {:?}",
        parts.parts()
    );
    assert!(
        attributes
            .checksum()
            .is_none_or(|checksum| checksum == &Checksum::builder().build()),
        "multipart routing must work without an object checksum record"
    );
    Ok(body)
}

/// How a [`multipart_put`] source upload is created.
#[derive(Default)]
struct MultipartSource {
    lock_deadline: Option<DateTime>,
    sse: Option<ServerSideEncryption>,
    content_type: Option<&'static str>,
}

async fn multipart_put(
    client: &Client,
    bucket: &str,
    key: &str,
    fill: u8,
    source: MultipartSource,
) -> Result<Bytes, Box<dyn Error + Send + Sync>> {
    let part_one = payload(5 * 1024 * 1024, fill);
    let part_two = payload(256 * 1024, fill.wrapping_add(1));
    let mut create = client
        .create_multipart_upload()
        .bucket(bucket)
        .key(key)
        .set_server_side_encryption(source.sse)
        .set_content_type(source.content_type.map(str::to_string));
    if let Some(lock_deadline) = source.lock_deadline {
        create = create
            .object_lock_mode(ObjectLockMode::Governance)
            .object_lock_retain_until_date(lock_deadline);
    }
    let upload_id = create
        .send()
        .await?
        .upload_id()
        .ok_or("CreateMultipartUpload returned no upload id")?
        .to_string();
    let mut completed = Vec::new();
    for (number, part) in [(1, &part_one), (2, &part_two)] {
        let etag = client
            .upload_part()
            .bucket(bucket)
            .key(key)
            .upload_id(&upload_id)
            .part_number(number)
            .body(ByteStream::from(part.clone()))
            .send()
            .await?
            .e_tag()
            .ok_or("UploadPart returned no ETag")?
            .to_string();
        completed.push(CompletedPart::builder().part_number(number).e_tag(etag).build());
    }
    client
        .complete_multipart_upload()
        .bucket(bucket)
        .key(key)
        .upload_id(&upload_id)
        .multipart_upload(CompletedMultipartUpload::builder().set_parts(Some(completed)).build())
        .send()
        .await?;
    let mut body = Vec::with_capacity(part_one.len() + part_two.len());
    body.extend_from_slice(&part_one);
    body.extend_from_slice(&part_two);
    Ok(Bytes::from(body))
}

fn payload(len: usize, fill: u8) -> Bytes {
    Bytes::from((0..len).map(|i| fill.wrapping_add((i % 251) as u8)).collect::<Vec<u8>>())
}

fn retain_until() -> DateTime {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_secs();
    DateTime::from_secs(now as i64 + 86_400)
}
