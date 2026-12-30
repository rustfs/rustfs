// Copyright 2026 RustFS Team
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

use super::harness::{DistCluster, DistLayout, TestResult, assert_object_bytes, get_object_bytes, put_object, unique_bucket};
use crate::common::{init_logging, local_http_client};
use aws_sdk_s3::Client;
use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::presigning::PresigningConfig;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, Delete, MetadataDirective, ObjectIdentifier};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Barrier;

#[tokio::test]
async fn four_node_bucket_tags_opa_refreshes_warm_peer_caches() -> TestResult {
    use crate::common::{AdminTransport, admin_create_user_via};
    use crate::sts_query_compat_test::{OPA_AUTH_TOKEN, OpaMock, set_department};

    init_logging();
    let mut opa = OpaMock::start().await?;
    let dist = DistCluster::start_with_management(
        DistLayout::FourNodeFourDisk,
        &[
            ("RUSTFS_POLICY_PLUGIN_URL", opa.url.as_str()),
            ("RUSTFS_POLICY_PLUGIN_AUTH_TOKEN", OPA_AUTH_TOKEN),
        ],
    )
    .await?;
    let secret = uuid::Uuid::new_v4().to_string();
    admin_create_user_via(
        AdminTransport::Signed,
        &dist.cluster.nodes[0].admin_url(),
        &dist.cluster.access_key,
        &dist.cluster.secret_key,
        "opabuckettags",
        &secret,
    )
    .await?;
    let bucket = unique_bucket("opa-tags");
    dist.create_bucket(&bucket).await?;
    let admin = dist.client(0)?;
    put_object(&admin, &bucket, "report", b"report".to_vec()).await?;
    let clients = (0..4)
        .map(|node| dist.client_with_credentials(node, "opabuckettags", &secret))
        .collect::<Result<Vec<_>, _>>()?;

    // Warm every peer, then verify the acknowledged updates/removal without
    // polling or restarting nodes. This exercises healthy-peer metadata reload.
    for department in [Some("finance"), Some("engineering"), None, Some("finance")] {
        match department {
            Some(value) => set_department(&admin, &bucket, value).await?,
            None => {
                admin.delete_bucket_tagging().bucket(&bucket).send().await?;
            }
        }
        for client in &clients {
            let result = client.get_object().bucket(&bucket).key("report").send().await;
            if department == Some("finance") {
                assert_eq!(result?.body.collect().await?.into_bytes().as_ref(), b"report");
            } else {
                let error = result.expect_err("updated or removed bucket tags must revoke this policy's read access");
                assert_eq!(error.as_service_error().and_then(ProvideErrorMetadata::code), Some("AccessDenied"));
            }
            opa.expect_bucket_tags("s3:GetObject", &bucket, department).await?;
        }
    }
    Ok(())
}

#[tokio::test]
async fn four_node_four_drive_s3_put_get_head_list_copy_rename_delete_and_presign() -> TestResult {
    init_logging();
    let dist = DistCluster::start(DistLayout::FourByFour).await?;
    let bucket = unique_bucket("s3basic");
    dist.create_bucket(&bucket).await?;

    let writer = dist.client(0)?;
    let reader = dist.client(3)?;
    let key = "dir/object.bin";
    let body = vec![0xA5u8; 256 * 1024];
    put_object(&writer, &bucket, key, body.clone()).await?;

    let head = reader.head_object().bucket(&bucket).key(key).send().await?;
    assert_eq!(head.content_length(), Some(body.len() as i64));
    assert_object_bytes(&reader, &bucket, key, &body).await?;

    let ranged = reader
        .get_object()
        .bucket(&bucket)
        .key(key)
        .range("bytes=0-15")
        .send()
        .await?;
    let ranged_body = ranged.body.collect().await?.into_bytes();
    assert_eq!(ranged_body.as_ref(), &body[..16]);

    let listed = reader.list_objects_v2().bucket(&bucket).prefix("dir/").send().await?;
    let keys: Vec<_> = listed.contents().iter().filter_map(|object| object.key()).collect();
    assert_eq!(keys, vec![key]);

    let copy_key = "dir/object-copy.bin";
    reader
        .copy_object()
        .bucket(&bucket)
        .key(copy_key)
        .copy_source(format!("{bucket}/{key}"))
        .metadata_directive(MetadataDirective::Copy)
        .send()
        .await?;
    assert_object_bytes(&writer, &bucket, copy_key, &body).await?;

    let moved_key = "dir/object-moved.bin";
    writer
        .copy_object()
        .bucket(&bucket)
        .key(moved_key)
        .copy_source(format!("{bucket}/{copy_key}"))
        .send()
        .await?;
    writer.delete_object().bucket(&bucket).key(copy_key).send().await?;
    match writer.head_object().bucket(&bucket).key(copy_key).send().await {
        Ok(_) => return Err("copied source still present after rename delete".into()),
        Err(error) if error.as_service_error().is_some_and(|err| err.is_not_found()) => {}
        Err(error) => return Err(error.into()),
    }
    assert_object_bytes(&reader, &bucket, moved_key, &body).await?;

    let presigned = writer
        .get_object()
        .bucket(&bucket)
        .key(key)
        .presigned(PresigningConfig::expires_in(Duration::from_secs(120))?)
        .await?;
    let response = local_http_client().get(presigned.uri().to_string()).send().await?;
    assert!(response.status().is_success(), "presigned GET failed: {}", response.status());
    let presigned_body = response.bytes().await?;
    assert_eq!(presigned_body.as_ref(), body.as_slice());

    let empty_key = "empty";
    put_object(&writer, &bucket, empty_key, Vec::new()).await?;
    let empty = get_object_bytes(&reader, &bucket, empty_key).await?;
    assert!(empty.is_empty());

    let deleted = writer
        .delete_objects()
        .bucket(&bucket)
        .delete(
            Delete::builder()
                .objects(ObjectIdentifier::builder().key(key).build()?)
                .objects(ObjectIdentifier::builder().key(moved_key).build()?)
                .objects(ObjectIdentifier::builder().key(empty_key).build()?)
                .build()?,
        )
        .send()
        .await?;
    assert!(deleted.errors().is_empty(), "DeleteObjects reported failures: {deleted:?}");
    assert_eq!(deleted.deleted().len(), 3, "DeleteObjects did not acknowledge every key");

    let remaining = reader.list_objects_v2().bucket(&bucket).send().await?;
    assert!(remaining.contents().is_empty(), "bucket still has objects after delete");
    Ok(())
}

#[tokio::test]
async fn four_node_s3_metadata_tags_special_keys_pagination_and_multipart_abort() -> TestResult {
    init_logging();
    let dist = DistCluster::start(DistLayout::FourByFour).await?;
    let bucket = unique_bucket("s3matrix");
    dist.create_bucket(&bucket).await?;
    let writer = dist.client(0)?;
    let reader = dist.client(3)?;

    let special_key = "unicode/测试 space+percent%25.txt";
    let special_body = b"metadata and tagging survive distributed routing".to_vec();
    let put = writer
        .put_object()
        .bucket(&bucket)
        .key(special_key)
        .metadata("test-meta", "distributed")
        .tagging("purpose=compatibility&scope=four-by-four")
        .body(ByteStream::from(special_body.clone()))
        .send()
        .await?;
    let etag = put.e_tag().ok_or("PutObject omitted ETag")?.to_string();

    let head = reader.head_object().bucket(&bucket).key(special_key).send().await?;
    assert_eq!(
        head.metadata()
            .and_then(|metadata| metadata.get("test-meta"))
            .map(String::as_str),
        Some("distributed")
    );
    assert_eq!(head.e_tag(), Some(etag.as_str()));
    let tags = reader.get_object_tagging().bucket(&bucket).key(special_key).send().await?;
    let actual_tags: std::collections::BTreeMap<_, _> = tags
        .tag_set()
        .iter()
        .map(|tag| (tag.key().to_string(), tag.value().to_string()))
        .collect();
    assert_eq!(actual_tags.get("purpose").map(String::as_str), Some("compatibility"));
    assert_eq!(actual_tags.get("scope").map(String::as_str), Some("four-by-four"));

    let conditional = reader
        .get_object()
        .bucket(&bucket)
        .key(special_key)
        .if_match(&etag)
        .send()
        .await?;
    assert_eq!(conditional.body.collect().await?.into_bytes().as_ref(), special_body.as_slice());
    let invalid_range = reader
        .get_object()
        .bucket(&bucket)
        .key(special_key)
        .range("bytes=999999-1000000")
        .send()
        .await
        .expect_err("an unsatisfiable range must fail");
    assert_eq!(
        invalid_range.as_service_error().and_then(ProvideErrorMetadata::code),
        Some("InvalidRange"),
        "unexpected invalid-range error: {invalid_range:?}"
    );

    let upload_key = "multipart/aborted.bin";
    let upload = writer
        .create_multipart_upload()
        .bucket(&bucket)
        .key(upload_key)
        .send()
        .await?;
    let upload_id = upload.upload_id().ok_or("CreateMultipartUpload omitted upload ID")?;
    writer
        .upload_part()
        .bucket(&bucket)
        .key(upload_key)
        .upload_id(upload_id)
        .part_number(1)
        .body(ByteStream::from(vec![0x5Au8; 5 * 1024 * 1024]))
        .send()
        .await?;
    let pending = reader
        .list_multipart_uploads()
        .bucket(&bucket)
        .prefix("multipart/")
        .send()
        .await?;
    assert!(pending.uploads().iter().any(|entry| entry.upload_id() == Some(upload_id)));
    writer
        .abort_multipart_upload()
        .bucket(&bucket)
        .key(upload_key)
        .upload_id(upload_id)
        .send()
        .await?;
    let after_abort = reader
        .list_multipart_uploads()
        .bucket(&bucket)
        .prefix("multipart/")
        .send()
        .await?;
    assert!(after_abort.uploads().iter().all(|entry| entry.upload_id() != Some(upload_id)));
    let aborted_head = reader
        .head_object()
        .bucket(&bucket)
        .key(upload_key)
        .send()
        .await
        .expect_err("aborted multipart upload must not create an object");
    assert_eq!(
        aborted_head.raw_response().map(|response| response.status().as_u16()),
        Some(404),
        "aborted multipart object returned an unexpected HEAD result: {aborted_head:?}"
    );

    for index in 0..113 {
        let key = format!("page/{index:04}.txt");
        put_object(&writer, &bucket, &key, format!("page-{index}").into_bytes()).await?;
    }
    let mut token = None;
    let mut paged_keys = Vec::new();
    loop {
        let page = reader
            .list_objects_v2()
            .bucket(&bucket)
            .prefix("page/")
            .max_keys(37)
            .set_continuation_token(token.take())
            .send()
            .await?;
        paged_keys.extend(page.contents().iter().filter_map(|object| object.key().map(str::to_string)));
        if page.is_truncated() != Some(true) {
            break;
        }
        token = Some(
            page.next_continuation_token()
                .ok_or("truncated ListObjectsV2 page omitted next continuation token")?
                .to_string(),
        );
    }
    assert_eq!(paged_keys.len(), 113);
    let expected: Vec<_> = (0..113).map(|index| format!("page/{index:04}.txt")).collect();
    assert_eq!(paged_keys, expected, "pagination lost, duplicated, or reordered keys");
    Ok(())
}

/// Regression test for rustfs/backlog#3425: unsupported `DELETE /<bucket>?<subresource>`
/// requests must return `501 NotImplemented` (`405 MethodNotAllowed` for `?acl`) and preserve both
/// empty and non-empty buckets.
#[tokio::test]
async fn delete_bucket_unsupported_subresources_preserves_empty_and_nonempty_buckets() -> TestResult {
    init_logging();
    let dist = DistCluster::start(DistLayout::FourNodeFourDisk).await?;
    let empty_bucket = unique_bucket("del-subres-empty");
    let nonempty_bucket = unique_bucket("del-subres-full");
    dist.create_bucket(&empty_bucket).await?;
    dist.create_bucket(&nonempty_bucket).await?;

    let writer = dist.client(0)?;
    let verifier = dist.client(2)?;
    let object_key = "hello.txt";
    let payload = b"hello world".to_vec();
    put_object(&writer, &nonempty_bucket, object_key, payload.clone()).await?;

    let unsupported_queries = [
        ("requestPayment", 501, "NotImplemented"),
        ("requestPayment=", 501, "NotImplemented"),
        ("accelerate", 501, "NotImplemented"),
        ("accelerate=", 501, "NotImplemented"),
        ("notification&logging", 501, "NotImplemented"),
        ("versioning", 501, "NotImplemented"),
        ("acl", 405, "MethodNotAllowed"),
        ("location", 501, "NotImplemented"),
        ("object-lock", 501, "NotImplemented"),
        ("unknown-subresource", 501, "NotImplemented"),
    ];

    for bucket in [&empty_bucket, &nonempty_bucket] {
        // Configuration-only bucket deletes (`?notification` / `?logging`) clear only the
        // configuration and must preserve both empty and non-empty buckets.
        for config_query in ["notification", "notification=", "logging", "logging="] {
            writer
                .delete_bucket()
                .bucket(bucket)
                .customize()
                .mutate_request(move |request| {
                    let uri = request.uri();
                    let path = uri.split_once('?').map_or(uri, |(path, _)| path);
                    request
                        .set_uri(format!("{path}?{config_query}"))
                        .expect("configuration-only bucket delete URI");
                })
                .send()
                .await
                .map_err(|err| format!("DELETE /{bucket}?{config_query} must clear configuration only: {err:?}"))?;
        }

        for (query, expected_status, expected_code) in unsupported_queries {
            let err = writer
                .delete_bucket()
                .bucket(bucket)
                .customize()
                .mutate_request(move |request| {
                    let uri = request.uri();
                    let path = uri.split_once('?').map_or(uri, |(path, _)| path);
                    request
                        .set_uri(format!("{path}?{query}"))
                        .expect("unsupported bucket subresource URI");
                })
                .send()
                .await
                .expect_err("unsupported bucket subresource DELETE must be rejected");
            let status = err.raw_response().map(|response| response.status().as_u16());
            let code = err.as_service_error().and_then(ProvideErrorMetadata::code);
            assert_eq!(
                (status, code),
                (Some(expected_status), Some(expected_code)),
                "DELETE /{bucket}?{query} must return {expected_status} {expected_code}, got {err:?}"
            );
        }

        verifier
            .head_bucket()
            .bucket(bucket)
            .send()
            .await
            .map_err(|err| format!("bucket {bucket} disappeared after unsupported subresource DELETE: {err:?}"))?;
    }

    assert_object_bytes(&verifier, &nonempty_bucket, object_key, &payload).await?;

    writer.delete_object().bucket(&nonempty_bucket).key(object_key).send().await?;
    writer.delete_bucket().bucket(&nonempty_bucket).send().await?;
    writer.delete_bucket().bucket(&empty_bucket).send().await?;
    Ok(())
}

/// Regression test for rustfs/rustfs#9936: concurrent multi-endpoint `CreateMultipartUpload`,
/// `AbortMultipartUpload`, and `CompleteMultipartUpload` churn in the same bucket must never
/// cause `ListMultipartUploads(prefix=<active key>)` to return spurious `NoSuchKey` (404).
#[tokio::test]
async fn multi_endpoint_concurrent_list_multipart_uploads_never_returns_no_such_key() -> TestResult {
    const WORKERS: usize = 12;
    const ROUNDS: usize = 6;

    init_logging();
    let dist = DistCluster::start_with_env(DistLayout::FourNodeFourDisk, &[("RUSTFS_STORAGE_CLASS_STANDARD", "EC:1")]).await?;
    let bucket = unique_bucket("list-mpu-churn");
    dist.create_bucket(&bucket).await?;

    let clients: Arc<Vec<Client>> = Arc::new(
        dist.clients()?
            .into_iter()
            .map(|client| {
                Client::from_conf(
                    client
                        .config()
                        .to_builder()
                        .retry_config(RetryConfig::standard().with_max_attempts(1))
                        .build(),
                )
            })
            .collect(),
    );
    let node_count = clients.len();
    assert!(node_count >= 3, "multi-endpoint regression requires at least 3 endpoints");

    let canary_key = "repro-list-mpu/canary/data";
    let canary_upload_id = clients[0]
        .create_multipart_upload()
        .bucket(&bucket)
        .key(canary_key)
        .send()
        .await?
        .upload_id()
        .ok_or("canary CreateMultipartUpload omitted upload_id")?
        .to_string();

    let barrier = Arc::new(Barrier::new(WORKERS));
    let mut handles = Vec::with_capacity(WORKERS);
    for worker in 0..WORKERS {
        let clients = Arc::clone(&clients);
        let bucket = bucket.clone();
        let canary_upload_id = canary_upload_id.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            for round in 0..ROUNDS {
                let create_idx = (worker + round) % node_count;
                let peer_list_idx = (worker + round + 1) % node_count;
                let finish_idx = (worker + round + 2) % node_count;
                let canary_list_idx = (worker + round + 3) % node_count;
                let key = format!("repro-list-mpu/w{worker}-r{round}/data");

                let created = clients[create_idx]
                    .create_multipart_upload()
                    .bucket(&bucket)
                    .key(&key)
                    .send()
                    .await
                    .map_err(|err| format!("worker {worker} round {round} create failed: {err:?}"))?;
                let upload_id = created
                    .upload_id()
                    .ok_or_else(|| format!("worker {worker} round {round} create omitted upload_id"))?
                    .to_string();

                let should_complete = (worker + round) % 2 == 1;
                let part_etag = if should_complete {
                    let payload = vec![u8::try_from((worker + round) % 251).unwrap_or(0x42); 16 * 1024];
                    let uploaded = clients[peer_list_idx]
                        .upload_part()
                        .bucket(&bucket)
                        .key(&key)
                        .upload_id(&upload_id)
                        .part_number(1)
                        .body(ByteStream::from(payload))
                        .send()
                        .await
                        .map_err(|err| format!("worker {worker} round {round} upload_part failed: {err:?}"))?;
                    Some(
                        uploaded
                            .e_tag()
                            .ok_or_else(|| format!("worker {worker} round {round} upload_part omitted ETag"))?
                            .to_string(),
                    )
                } else {
                    None
                };

                // Check ListMultipartUploads(prefix=key) on both a peer endpoint and the creator endpoint.
                for (label, list_idx) in [("peer", peer_list_idx), ("same", create_idx)] {
                    let listed = clients[list_idx]
                        .list_multipart_uploads()
                        .bucket(&bucket)
                        .prefix(&key)
                        .send()
                        .await
                        .map_err(|err| {
                            let status = err.raw_response().map(|response| response.status().as_u16());
                            let code = err.as_service_error().and_then(ProvideErrorMetadata::code);
                            format!(
                                "worker {worker} round {round} {label}-node ListMultipartUploads(prefix={key}) failed: status={status:?} code={code:?} err={err:?}"
                            )
                        })?;
                    assert!(
                        listed
                            .uploads()
                            .iter()
                            .any(|entry| entry.key() == Some(key.as_str()) && entry.upload_id() == Some(upload_id.as_str())),
                        "worker {worker} round {round} {label}-node ListMultipartUploads(prefix={key}) missed active upload {upload_id}: {:?}",
                        listed.uploads()
                    );
                }

                // Also assert the long-lived canary upload stays visible under concurrent churn.
                let canary_listed = clients[canary_list_idx]
                    .list_multipart_uploads()
                    .bucket(&bucket)
                    .prefix(canary_key)
                    .send()
                    .await
                    .map_err(|err| {
                        let status = err.raw_response().map(|response| response.status().as_u16());
                        let code = err.as_service_error().and_then(ProvideErrorMetadata::code);
                        format!(
                            "worker {worker} round {round} canary ListMultipartUploads failed: status={status:?} code={code:?} err={err:?}"
                        )
                    })?;
                assert!(
                    canary_listed
                        .uploads()
                        .iter()
                        .any(|entry| entry.key() == Some(canary_key) && entry.upload_id() == Some(canary_upload_id.as_str())),
                    "worker {worker} round {round} canary ListMultipartUploads missed {canary_upload_id}: {:?}",
                    canary_listed.uploads()
                );

                if let Some(etag) = part_etag {
                    let completed = CompletedMultipartUpload::builder()
                        .parts(CompletedPart::builder().part_number(1).e_tag(etag).build())
                        .build();
                    clients[finish_idx]
                        .complete_multipart_upload()
                        .bucket(&bucket)
                        .key(&key)
                        .upload_id(&upload_id)
                        .multipart_upload(completed)
                        .send()
                        .await
                        .map_err(|err| format!("worker {worker} round {round} complete failed: {err:?}"))?;
                } else {
                    clients[finish_idx]
                        .abort_multipart_upload()
                        .bucket(&bucket)
                        .key(&key)
                        .upload_id(&upload_id)
                        .send()
                        .await
                        .map_err(|err| format!("worker {worker} round {round} abort failed: {err:?}"))?;
                }
            }
            Ok::<(), String>(())
        }));
    }

    for handle in handles {
        handle.await.map_err(|err| format!("worker task panicked: {err}"))??;
    }

    for (node, client) in clients.iter().enumerate() {
        let final_canary = client
            .list_multipart_uploads()
            .bucket(&bucket)
            .prefix(canary_key)
            .send()
            .await?;
        assert!(
            final_canary
                .uploads()
                .iter()
                .any(|entry| entry.key() == Some(canary_key) && entry.upload_id() == Some(canary_upload_id.as_str())),
            "node {node} missed canary upload {canary_upload_id} after concurrent churn"
        );
    }

    clients[0]
        .abort_multipart_upload()
        .bucket(&bucket)
        .key(canary_key)
        .upload_id(&canary_upload_id)
        .send()
        .await?;
    Ok(())
}
