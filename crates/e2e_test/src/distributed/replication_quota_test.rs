// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::harness::{
    DistCluster, DistLayout, TestResult, cluster_admin, enable_versioning, put_bucket_replication, put_object,
    quota_stats_current_usage, quota_stats_on_every_node, retrying_put, set_bucket_quota, set_remote_target, unique_bucket,
    wait_for_ready, wait_for_replicated_bytes, wait_until,
};
use crate::common::{FAST_DATA_USAGE_SCANNER_ENV, admin_request, init_logging};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::primitives::ByteStream;
use http::{Method, StatusCode};
use std::time::Duration;

async fn wait_for_replication_status(
    client: &aws_sdk_s3::Client,
    bucket: &str,
    key: &str,
    expected: &[&str],
    timeout: Duration,
) -> TestResult {
    wait_until(
        timeout,
        || async {
            let head = client.head_object().bucket(bucket).key(key).send().await?;
            Ok(head
                .replication_status()
                .is_some_and(|status| expected.contains(&status.as_str())))
        },
        &format!("replication status for {bucket}/{key} in {expected:?}"),
    )
    .await
}

#[tokio::test]
async fn four_node_bucket_replication_converges_to_peer_cluster() -> TestResult {
    init_logging();
    let (source, mut target) = DistCluster::start_replication_pair().await?;
    let source_bucket = unique_bucket("replsrc");
    let target_bucket = unique_bucket("repldst");
    source.create_bucket(&source_bucket).await?;
    target.create_bucket(&target_bucket).await?;

    let source_client = source.client(0)?;
    let target_client = target.client(0)?;
    enable_versioning(&source_client, &source_bucket).await?;
    enable_versioning(&target_client, &target_bucket).await?;

    let arn = set_remote_target(&source.cluster, &source_bucket, &target.cluster, &target_bucket).await?;
    put_bucket_replication(&source.cluster, &source_bucket, &arn).await?;

    let key = "replicated/metadata-and-tags.bin";
    let body = b"distributed-bucket-replication".to_vec();
    source_client
        .put_object()
        .bucket(&source_bucket)
        .key(key)
        .metadata("origin", "four-node-source")
        .tagging("suite=distributed&shape=metadata")
        .body(ByteStream::from(body.clone()))
        .send()
        .await?;
    wait_for_replicated_bytes(&target_client, &target_bucket, key, &body, Duration::from_secs(45)).await?;
    wait_for_replication_status(&source_client, &source_bucket, key, &["COMPLETED"], Duration::from_secs(30)).await?;

    let peer_read = target.client(3)?;
    wait_for_replicated_bytes(&peer_read, &target_bucket, key, &body, Duration::from_secs(15)).await?;
    let replica_head = peer_read.head_object().bucket(&target_bucket).key(key).send().await?;
    assert_eq!(
        replica_head
            .metadata()
            .and_then(|metadata| metadata.get("origin"))
            .map(String::as_str),
        Some("four-node-source")
    );
    assert_eq!(replica_head.replication_status().map(|status| status.as_str()), Some("REPLICA"));
    let replica_tags = peer_read.get_object_tagging().bucket(&target_bucket).key(key).send().await?;
    let tags: std::collections::BTreeMap<_, _> = replica_tags.tag_set().iter().map(|tag| (tag.key(), tag.value())).collect();
    assert_eq!(tags.get("suite"), Some(&"distributed"));
    assert_eq!(tags.get("shape"), Some(&"metadata"));

    target.cluster.stop();
    let outage_key = "replicated/queued-during-target-outage.bin";
    let outage_body = b"retry-after-target-restart".to_vec();
    put_object(&source_client, &source_bucket, outage_key, outage_body.clone()).await?;
    wait_for_replication_status(
        &source_client,
        &source_bucket,
        outage_key,
        &["PENDING", "FAILED"],
        Duration::from_secs(30),
    )
    .await?;

    target.cluster.start().await?;
    wait_for_ready(&target.cluster).await?;
    wait_for_replicated_bytes(&target.client(2)?, &target_bucket, outage_key, &outage_body, Duration::from_secs(90)).await?;
    wait_for_replication_status(&source_client, &source_bucket, outage_key, &["COMPLETED"], Duration::from_secs(45)).await?;
    Ok(())
}

#[tokio::test]
async fn four_node_quota_changes_refresh_peers_before_response() -> TestResult {
    init_logging();
    let mut dist = DistCluster::start_with_management(DistLayout::FourByFour, &[]).await?;
    let bucket = unique_bucket("quota-refresh");
    dist.create_bucket(&bucket).await?;
    let native_path = format!("/rustfs/admin/v3/quota/{bucket}");
    let compat_set = format!("/rustfs/admin/v3/set-bucket-quota?bucket={bucket}");
    let compat_get = format!("/rustfs/admin/v3/get-bucket-quota?bucket={bucket}");
    let complete_reload = serde_json::json!({"status": "complete", "unconfirmed_peers": []});

    // Sign a valid quota write against each data authority before checking the peer caches.
    for node in &dist.cluster.nodes {
        let (status, body) = admin_request(
            &node.url,
            Method::PUT,
            &native_path,
            Some(serde_json::json!({"quota": 1024, "quota_type": "HARD"}).to_string()),
            &dist.cluster.access_key,
            &dist.cluster.secret_key,
        )
        .await?;
        assert_eq!(status, StatusCode::NOT_FOUND, "quota write on data listener {}: {body}", node.address);
    }

    // Warm every node's no-quota cache. The compatibility GET does not
    // depend on a scanner usage snapshot for this newly created bucket.
    for node in &dist.cluster.nodes {
        let (status, body) = admin_request(
            &node.admin_url(),
            Method::GET,
            &compat_get,
            None,
            &dist.cluster.access_key,
            &dist.cluster.secret_key,
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        let response: serde_json::Value = serde_json::from_str(&body)?;
        assert_eq!(response["quota"], 0);
        assert!(
            response.get("metadata_reload").is_none(),
            "GET must not report a mutation outcome: {body}"
        );
    }
    wait_until(
        Duration::from_secs(30),
        || async {
            let (status, body) = admin_request(
                &dist.cluster.nodes[0].admin_url(),
                Method::PUT,
                &native_path,
                Some(serde_json::json!({"quota": 8192, "quota_type": "HARD"}).to_string()),
                &dist.cluster.access_key,
                &dist.cluster.secret_key,
            )
            .await?;
            if status == StatusCode::SERVICE_UNAVAILABLE {
                return Ok(false);
            }
            assert_eq!(status, StatusCode::OK, "{body}");
            let response: serde_json::Value = serde_json::from_str(&body)?;
            assert_eq!(response["metadata_reload"], complete_reload, "{body}");
            Ok(true)
        },
        "quota fleet capability ready",
    )
    .await?;

    for (method, path, payload, expected) in [
        (Method::GET, native_path.as_str(), None, Some(8192_u64)),
        (
            Method::PUT,
            native_path.as_str(),
            Some(serde_json::json!({"quota": 4096, "quota_type": "HARD"})),
            Some(4096),
        ),
        (Method::DELETE, native_path.as_str(), None, None),
        (
            Method::PUT,
            compat_set.as_str(),
            Some(serde_json::json!({"quota": 16384, "quotatype": "hard", "reservation_protocol": 2})),
            Some(16384),
        ),
        (
            Method::PUT,
            compat_set.as_str(),
            Some(serde_json::json!({"quota": 0, "quotatype": "hard"})),
            None,
        ),
    ] {
        if method != Method::GET {
            let (status, body) = cluster_admin(&dist.cluster, method, path, payload.map(|value| value.to_string())).await?;
            assert_eq!(status, StatusCode::OK, "{body}");
            if path == compat_set {
                assert!(body.is_empty(), "compatible quota mutations must preserve their empty response: {body}");
            } else {
                let response: serde_json::Value = serde_json::from_str(&body)?;
                assert_eq!(response["metadata_reload"], complete_reload, "{body}");
            }
        }
        // No polling: a successful mutation waits for healthy peers to reload.
        for (index, node) in dist.cluster.nodes.iter().enumerate() {
            let (status, body) = admin_request(
                &node.admin_url(),
                Method::GET,
                &compat_get,
                None,
                &dist.cluster.access_key,
                &dist.cluster.secret_key,
            )
            .await?;
            assert_eq!(status, StatusCode::OK, "node {index}: {body}");
            let response: serde_json::Value = serde_json::from_str(&body)?;
            assert_eq!(response["quota"], expected.unwrap_or(0), "node {index} kept stale quota metadata",);
            assert!(
                response.get("metadata_reload").is_none(),
                "GET must not report a mutation outcome: {body}"
            );
            if expected.is_some() {
                let (status, body) = admin_request(
                    &node.admin_url(),
                    Method::GET,
                    &native_path,
                    None,
                    &dist.cluster.access_key,
                    &dist.cluster.secret_key,
                )
                .await?;
                assert_eq!(status, StatusCode::OK, "node {index}: {body}");
                let response: serde_json::Value = serde_json::from_str(&body)?;
                assert_eq!(response["quota"].as_u64(), expected);
                assert!(
                    response.get("metadata_reload").is_none(),
                    "GET must not report a mutation outcome: {body}"
                );
            }
        }
    }

    let (status, body) = cluster_admin(
        &dist.cluster,
        Method::PUT,
        &native_path,
        Some(serde_json::json!({"quota": 8192, "quota_type": "HARD"}).to_string()),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let response: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(response["metadata_reload"], complete_reload, "{body}");
    let offline_host = dist.cluster.nodes[3].address.clone();
    dist.cluster.stop_node(3)?;
    // An unreachable peer cannot turn an already committed clear into a failure.
    let (status, body) = cluster_admin(&dist.cluster, Method::DELETE, &native_path, None).await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let response: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(
        response["metadata_reload"],
        serde_json::json!({"status": "incomplete", "unconfirmed_peers": [offline_host]}),
        "the response must identify exactly the peer that did not acknowledge the reload: {body}",
    );
    for node in dist.cluster.nodes.iter().take(3) {
        let (status, body) = admin_request(
            &node.admin_url(),
            Method::GET,
            &compat_get,
            None,
            &dist.cluster.access_key,
            &dist.cluster.secret_key,
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        let response: serde_json::Value = serde_json::from_str(&body)?;
        assert_eq!(response["quota"], 0);
        assert!(
            response.get("metadata_reload").is_none(),
            "GET must not report a mutation outcome: {body}"
        );
    }
    let management_url = dist.cluster.nodes[3].admin_url();
    let management_address: std::net::SocketAddr = management_url
        .strip_prefix("http://")
        .ok_or("four-node fixture requires an HTTP management listener")?
        .parse()?;
    let occupied = std::net::TcpListener::bind(management_address)?;
    let error = dist
        .cluster
        .start_node(3)
        .await
        .expect_err("occupied management port must prevent node startup");
    assert!(error.to_string().contains("exited before TCP readiness"), "{error}");
    drop(occupied);

    dist.cluster.start_node(3).await?;
    assert_eq!(dist.cluster.nodes[3].admin_url(), management_url);
    let (status, body) = admin_request(
        &management_url,
        Method::GET,
        &compat_get,
        None,
        &dist.cluster.access_key,
        &dist.cluster.secret_key,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    let response: serde_json::Value = serde_json::from_str(&body)?;
    assert_eq!(response["quota"], 0, "restarted peer must load the cleared quota");
    Ok(())
}

#[tokio::test]
async fn four_node_four_drive_hard_quota_rejects_over_limit_put() -> TestResult {
    init_logging();
    let dist = DistCluster::start_with_management(DistLayout::FourByFour, FAST_DATA_USAGE_SCANNER_ENV).await?;
    let bucket = unique_bucket("quota");
    dist.create_bucket(&bucket).await?;
    // A bucket without a quota reports usage only once a snapshot covers it.
    // The scanner leader sees its own save at once; every other node holds a
    // snapshot cached before the bucket existed and must reload it early
    // rather than answer 503 for the rest of the 30 s cache TTL.
    wait_until(
        Duration::from_secs(30),
        || async {
            let stats = quota_stats_on_every_node(&dist.cluster, &bucket).await?;
            Ok(stats.iter().any(|(status, _)| status.is_success()))
        },
        "first node reports quota stats for the new bucket",
    )
    .await?;
    wait_until(
        Duration::from_secs(15),
        || async {
            let stats = quota_stats_on_every_node(&dist.cluster, &bucket).await?;
            Ok(stats.iter().all(|(status, _)| status.is_success()))
        },
        "every node reports quota stats for the new bucket",
    )
    .await?;
    set_bucket_quota(&dist.cluster, &bucket, 8 * 1024).await?;

    let client = dist.client(1)?;
    retrying_put(&client, &bucket, "small.bin", vec![0u8; 1024], Duration::from_secs(30)).await?;
    wait_until(
        Duration::from_secs(30),
        || async {
            for (status, body) in quota_stats_on_every_node(&dist.cluster, &bucket).await? {
                if status.is_success() && quota_stats_current_usage(&body)?.is_some_and(|usage| usage >= 1024) {
                    return Ok(true);
                }
            }
            Ok(false)
        },
        "quota stats observe small object",
    )
    .await?;

    let oversized_key = "too-big.bin";
    let error = client
        .put_object()
        .bucket(&bucket)
        .key(oversized_key)
        .body(vec![0u8; 16 * 1024].into())
        .send()
        .await
        .expect_err("hard quota must reject the oversized PUT");
    let service_error = error
        .as_service_error()
        .ok_or("quota rejection was not an S3 service error")?;
    assert_eq!(
        error.raw_response().map(|response| response.status().as_u16()),
        Some(400),
        "quota rejection must be HTTP 400: {error:?}"
    );
    assert_eq!(service_error.code(), Some("InvalidRequest"), "unexpected quota error: {error:?}");
    assert!(
        service_error
            .message()
            .is_some_and(|message| message.starts_with("Bucket quota exceeded")),
        "PUT must fail specifically at quota admission: {error:?}"
    );

    let missing = client
        .head_object()
        .bucket(&bucket)
        .key(oversized_key)
        .send()
        .await
        .expect_err("an object rejected by quota must not become visible");
    assert_eq!(
        missing.raw_response().map(|response| response.status().as_u16()),
        Some(404),
        "quota-rejected object returned an unexpected HEAD result: {missing:?}"
    );

    let listed = client.list_objects_v2().bucket(&bucket).send().await?;
    assert!(
        listed.contents().iter().all(|object| object.key() != Some(oversized_key)),
        "quota-rejected key leaked into ListObjectsV2"
    );
    Ok(())
}
