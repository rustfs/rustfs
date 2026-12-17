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

use crate::common::RustFSTestClusterEnvironment;
use aws_sdk_s3::Client;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::types::{CorsConfiguration, CorsRule};
use bytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::Barrier;
use tracing::{info, warn};

const BUCKET: &str = "conditional-put-race-bucket";
const BUCKET_METADATA_RELOAD_BUCKET: &str = "bucket-metadata-reload-barrier";
const IF_MATCH_WRITERS: usize = 8;
const IF_MATCH_INCREMENTS: usize = 10;
const IF_MATCH_MAX_ATTEMPTS: usize = 500;

async fn cleanup_object(client: &Client, key: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    client.delete_object().bucket(BUCKET).key(key).send().await?;
    Ok(())
}

async fn assert_bucket_cors_missing(client: &Client) {
    let result = client.get_bucket_cors().bucket(BUCKET_METADATA_RELOAD_BUCKET).send().await;
    match result {
        Err(SdkError::ServiceError(error)) => {
            assert_eq!(error.err().meta().code(), Some("NoSuchCORSConfiguration"));
        }
        result => panic!("expected the peer to report a missing CORS configuration: {result:?}"),
    }
}

async fn conditional_if_match_put(
    client: &Client,
    key: &str,
    data: &[u8],
    etag: &str,
) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
    let result = client
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(Bytes::copy_from_slice(data).into())
        .if_match(etag)
        .send()
        .await;

    match result {
        Ok(response) => {
            let etag = response
                .e_tag()
                .map(str::to_owned)
                .ok_or_else(|| std::io::Error::other("If-Match PUT response did not include an ETag"))?;
            Ok(Some(etag))
        }
        Err(SdkError::ServiceError(error)) if error.err().meta().code() == Some("PreconditionFailed") => Ok(None),
        Err(error) => Err(format!("If-Match PUT failed unexpectedly: {error:?}").into()),
    }
}

async fn conditional_put(
    client: &Client,
    key: &str,
    data: &[u8],
    client_id: usize,
) -> Result<bool, Box<dyn std::error::Error + Send + Sync>> {
    let result = client
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(Bytes::copy_from_slice(data).into())
        .if_none_match("*")
        .send()
        .await;

    match result {
        Ok(resp) => {
            info!("  Client {} SUCCEEDED - ETag: {}", client_id, resp.e_tag().unwrap_or("none"));
            Ok(true)
        }
        Err(SdkError::ServiceError(e)) => {
            let code = e.err().meta().code().unwrap_or("");
            let message = e.err().meta().message().unwrap_or("");
            if code == "PreconditionFailed" {
                warn!("  Client {} got 412 PreconditionFailed", client_id);
                Ok(false)
            } else {
                warn!("  Client {} got ServiceError: code={}, message={}", client_id, code, message);
                Err(e.into_err().into())
            }
        }
        Err(e) => {
            warn!("  Client {} got non-ServiceError: {:?}", client_id, e);
            Err(e.into())
        }
    }
}

async fn run_race_iteration(
    clients: &[Client],
    test_key: &str,
    iteration: usize,
) -> Result<usize, Box<dyn std::error::Error + Send + Sync>> {
    cleanup_object(&clients[0], test_key).await?;
    tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;

    match clients[0].head_object().bucket(BUCKET).key(test_key).send().await {
        Ok(_) => return Err(format!("object still exists after cleanup in iteration {iteration}").into()),
        Err(error) if error.as_service_error().is_some_and(|error| error.is_not_found()) => {}
        Err(error) => return Err(format!("failed to verify cleanup in iteration {iteration}: {error:?}").into()),
    }

    info!("\n=== Iteration {} ===", iteration);
    info!("Launching {} concurrent conditional PUTs to different nodes...", clients.len());

    let barrier = Arc::new(Barrier::new(clients.len()));
    let test_key = test_key.to_string();

    let mut handles = vec![];
    for (i, client) in clients.iter().enumerate() {
        let client = client.clone();
        let barrier = barrier.clone();
        let key = test_key.clone();
        let data = format!("data from client {}", i).into_bytes();

        let handle = tokio::spawn(async move {
            barrier.wait().await;
            conditional_put(&client, &key, &data, i).await
        });
        handles.push(handle);
    }

    let mut success_count = 0;
    let mut had_error = false;
    for handle in handles {
        match handle.await {
            Ok(Ok(true)) => success_count += 1,
            Ok(Ok(false)) => {}
            Ok(Err(e)) => {
                had_error = true;
                info!("  Error: {}", e);
            }
            Err(e) => {
                had_error = true;
                info!("  Task error: {}", e);
            }
        }
    }

    info!("Result: {} out of {} succeeded", success_count, clients.len());

    if had_error {
        return Err("one or more conditional PUTs failed unexpectedly".into());
    }

    if success_count > 1 {
        info!(">>> RACE CONDITION DETECTED!");
    } else if success_count == 1 {
        info!(">>> Correct behavior: exactly 1 writer succeeded.");
    } else {
        return Err("no conditional PUT succeeded".into());
    }

    Ok(success_count)
}

#[tokio::test]
async fn test_conditional_put_race_cluster() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    crate::common::init_logging();
    info!("Starting conditional PUT race test with auto cluster");

    let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
    cluster.start().await?;

    cluster.create_test_bucket(BUCKET).await?;

    let clients = cluster.create_all_clients()?;

    let iterations = 5;
    let mut races_detected = 0;
    let mut correct_count = 0;
    let mut error_count = 0;

    for i in 1..=iterations {
        let test_key = format!("race-test-{}-{}", std::process::id(), i);

        match run_race_iteration(&clients, &test_key, i).await {
            Ok(success_count) => {
                if success_count > 1 {
                    races_detected += 1;
                } else if success_count == 1 {
                    correct_count += 1;
                }
            }
            Err(e) => {
                error_count += 1;
                warn!("Iteration {} failed (not a race; e.g. cluster/network): {}", i, e)
            }
        }

        cleanup_object(&clients[0], &test_key).await?;
        tokio::time::sleep(tokio::time::Duration::from_millis(50)).await;
    }

    info!("\n====================================");
    info!("SUMMARY");
    info!("====================================");
    info!("Total iterations:   {}", iterations);
    info!("Correct (1 winner): {}", correct_count);
    info!("Race conditions:    {}", races_detected);
    info!("Failed iterations:  {}", error_count);

    assert_eq!(races_detected, 0, "Race conditions detected: {}/{}", races_detected, iterations);
    assert_eq!(
        error_count, 0,
        "{} iteration(s) failed due to errors (e.g. cluster not ready)",
        error_count
    );
    assert_eq!(
        correct_count, iterations,
        "only {correct_count}/{iterations} iterations observed exactly one winner"
    );

    Ok(())
}

#[tokio::test]
async fn test_conditional_put_basic_cluster() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    crate::common::init_logging();
    info!("Starting basic conditional PUT test with auto cluster");

    let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
    cluster.start().await?;

    cluster.create_test_bucket(BUCKET).await?;

    let client = cluster.create_s3_client(0)?;
    let test_key = "basic-conditional-put";
    cleanup_object(&client, test_key).await?;

    let result = client
        .put_object()
        .bucket(BUCKET)
        .key(test_key)
        .body(Bytes::from("first write").into())
        .if_none_match("*")
        .send()
        .await;
    assert!(result.is_ok(), "First PUT with If-None-Match:* should succeed");

    let result = client
        .put_object()
        .bucket(BUCKET)
        .key(test_key)
        .body(Bytes::from("second write").into())
        .if_none_match("*")
        .send()
        .await;
    assert!(result.is_err(), "Second PUT with If-None-Match:* should fail");

    assert!(
        matches!(result, Err(SdkError::ServiceError(_))),
        "Expected ServiceError but got different error type"
    );

    if let Err(SdkError::ServiceError(e)) = result {
        let code = e.err().meta().code().unwrap_or("");
        assert_eq!(code, "PreconditionFailed");
    }

    cleanup_object(&client, test_key).await?;
    Ok(())
}

#[tokio::test]
async fn test_bucket_cors_write_is_visible_on_peer_before_response() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    crate::common::init_logging();

    let mut cluster = RustFSTestClusterEnvironment::new(2).await?;
    cluster.start().await?;
    cluster.create_test_bucket(BUCKET_METADATA_RELOAD_BUCKET).await?;

    let writer = cluster.create_s3_client(0)?;
    let reader = cluster.create_s3_client(1)?;
    assert_bucket_cors_missing(&reader).await;

    let rule = CorsRule::builder()
        .allowed_methods("GET")
        .allowed_origins("https://example.com")
        .allowed_headers("*")
        .build()?;
    let configuration = CorsConfiguration::builder().cors_rules(rule).build()?;

    writer
        .put_bucket_cors()
        .bucket(BUCKET_METADATA_RELOAD_BUCKET)
        .cors_configuration(configuration)
        .send()
        .await?;

    let response = reader.get_bucket_cors().bucket(BUCKET_METADATA_RELOAD_BUCKET).send().await?;
    let rules = response.cors_rules();
    assert_eq!(
        rules.len(),
        1,
        "peer should observe the committed CORS rule before the write response returns"
    );
    assert_eq!(rules[0].allowed_methods(), ["GET"]);
    assert_eq!(rules[0].allowed_origins(), ["https://example.com"]);

    let http = reqwest::Client::builder().no_proxy().build()?;
    let url = format!("http://{}/{}", cluster.nodes[1].address, BUCKET_METADATA_RELOAD_BUCKET);
    let without_headers = http
        .request(reqwest::Method::OPTIONS, &url)
        .header("Origin", "https://example.com")
        .header("Access-Control-Request-Method", "GET")
        .send()
        .await?;
    assert!(without_headers.status().is_success());
    assert!(!without_headers.headers().contains_key("access-control-allow-headers"));
    assert!(
        without_headers
            .headers()
            .get("vary")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("Access-Control-Request-Headers")),
        "a cached header-free preflight must not suppress a later requested header grant"
    );
    let preflight = http
        .request(reqwest::Method::OPTIONS, &url)
        .header("Origin", "https://example.com")
        .header("Access-Control-Request-Method", "GET")
        .header("Access-Control-Request-Headers", "X-Another-Header, x-could-be-anything")
        .send()
        .await?;
    assert!(preflight.status().is_success(), "peer preflight should succeed: {preflight:?}");
    assert_eq!(
        preflight
            .headers()
            .get("access-control-allow-headers")
            .and_then(|value| value.to_str().ok()),
        Some("x-another-header,x-could-be-anything"),
        "a wildcard rule must return only the headers requested by this preflight"
    );
    assert!(
        preflight
            .headers()
            .get("vary")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("Access-Control-Request-Headers")),
        "preflight caches must distinguish the requested header list"
    );
    let denied = http
        .request(reqwest::Method::OPTIONS, &url)
        .header("Origin", "https://disallowed.example.com")
        .header("Access-Control-Request-Method", "GET")
        .header("Access-Control-Request-Headers", "x-another-header")
        .send()
        .await?;
    assert!(
        !denied.headers().contains_key("access-control-allow-headers"),
        "a rejected origin must not receive the requested header grant"
    );

    writer
        .delete_bucket_cors()
        .bucket(BUCKET_METADATA_RELOAD_BUCKET)
        .send()
        .await?;
    assert_bucket_cors_missing(&reader).await;
    writer.delete_bucket().bucket(BUCKET_METADATA_RELOAD_BUCKET).send().await?;
    Ok(())
}

#[tokio::test]
async fn test_if_match_put_race_cluster_exactly_one_winner() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    crate::common::init_logging();
    info!("Starting cluster If-Match conditional PUT race test");

    let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
    cluster.start().await?;
    cluster.create_test_bucket(BUCKET).await?;
    let clients = cluster.create_all_clients()?;

    const ROUNDS: usize = 5;
    for round in 1..=ROUNDS {
        let key = format!("if-match-race-{}-{round}", std::process::id());
        let initial = clients[0]
            .put_object()
            .bucket(BUCKET)
            .key(&key)
            .body(Bytes::from_static(b"initial").into())
            .send()
            .await
            .map_err(|error| format!("round {round} initial PUT failed: {error:?}"))?;
        let initial_etag = initial
            .e_tag()
            .map(str::to_owned)
            .ok_or_else(|| std::io::Error::other("initial PUT response did not include an ETag"))?;

        let barrier = Arc::new(Barrier::new(clients.len()));
        let mut handles = Vec::with_capacity(clients.len());
        for (client_id, client) in clients.iter().enumerate() {
            let client = client.clone();
            let barrier = Arc::clone(&barrier);
            let key = key.clone();
            let etag = initial_etag.clone();
            let body = format!("winner-{client_id}-round-{round}").into_bytes();
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let result = conditional_if_match_put(&client, &key, &body, &etag).await;
                (client_id, body, result)
            }));
        }

        let mut winners = Vec::new();
        for handle in handles {
            let (client_id, body, result) = handle
                .await
                .map_err(|error| format!("round {round} If-Match PUT task failed: {error}"))?;
            if let Some(response_etag) = result? {
                winners.push((client_id, body, response_etag));
            }
        }
        assert_eq!(
            winners.len(),
            1,
            "round {round}: expected exactly one If-Match winner across nodes, got clients {:?}",
            winners.iter().map(|(client_id, _, _)| *client_id).collect::<Vec<_>>()
        );
        let (winner_client, winner_body, winner_etag) = winners.remove(0);
        info!("Round {round}: client {winner_client} won with ETag {winner_etag}");

        for (node, client) in clients.iter().enumerate() {
            let response = client
                .get_object()
                .bucket(BUCKET)
                .key(&key)
                .send()
                .await
                .map_err(|error| format!("round {round} node {node} GET failed: {error:?}"))?;
            let served_etag = response.e_tag().unwrap_or_default().to_owned();
            let served_body = response
                .body
                .collect()
                .await
                .map_err(|error| format!("round {round} node {node} GET body failed: {error:?}"))?
                .into_bytes();
            assert_eq!(
                served_body.as_ref(),
                winner_body.as_slice(),
                "round {round} node {node} served a stale body after client {winner_client} committed"
            );
            assert_eq!(
                served_etag, winner_etag,
                "round {round} node {node} served a stale ETag after client {winner_client} committed"
            );
        }

        cleanup_object(&clients[0], &key).await?;
    }

    Ok(())
}

#[tokio::test]
async fn test_if_match_put_no_lost_updates_cluster() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    crate::common::init_logging();
    info!("Starting cluster If-Match read-modify-write counter test");

    let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
    cluster.start().await?;
    cluster.create_test_bucket(BUCKET).await?;
    let clients = cluster.create_all_clients()?;

    let key = format!("if-match-counter-{}", std::process::id());
    clients[0]
        .put_object()
        .bucket(BUCKET)
        .key(&key)
        .body(Bytes::from_static(b"0").into())
        .send()
        .await
        .map_err(|error| format!("initial counter PUT failed: {error:?}"))?;

    let acknowledged = Arc::new(AtomicUsize::new(0));
    let barrier = Arc::new(Barrier::new(IF_MATCH_WRITERS));
    let mut handles = Vec::with_capacity(IF_MATCH_WRITERS);
    for writer in 0..IF_MATCH_WRITERS {
        let client = clients[writer % clients.len()].clone();
        let barrier = Arc::clone(&barrier);
        let acknowledged = Arc::clone(&acknowledged);
        let key = key.clone();
        handles.push(tokio::spawn(async move {
            barrier.wait().await;
            for increment in 1..=IF_MATCH_INCREMENTS {
                let mut attempt = 0usize;
                loop {
                    let response = client
                        .get_object()
                        .bucket(BUCKET)
                        .key(&key)
                        .send()
                        .await
                        .map_err(|error| format!("writer {writer} GET failed: {error:?}"))?;
                    let etag = response
                        .e_tag()
                        .map(str::to_owned)
                        .ok_or_else(|| std::io::Error::other("counter GET response did not include an ETag"))?;
                    let body = response
                        .body
                        .collect()
                        .await
                        .map_err(|error| format!("writer {writer} GET body failed: {error:?}"))?
                        .into_bytes();
                    let current = std::str::from_utf8(&body)
                        .map_err(|error| format!("writer {writer} counter is not UTF-8: {error}"))?
                        .trim()
                        .parse::<usize>()
                        .map_err(|error| format!("writer {writer} counter is not an integer: {error}"))?;
                    let next = current
                        .checked_add(1)
                        .ok_or_else(|| std::io::Error::other("counter overflow"))?;
                    let payload = next.to_string().into_bytes();
                    if conditional_if_match_put(&client, &key, &payload, &etag).await?.is_some() {
                        acknowledged.fetch_add(1, Ordering::SeqCst);
                        break;
                    }

                    attempt += 1;
                    if attempt >= IF_MATCH_MAX_ATTEMPTS {
                        return Err(format!(
                            "writer {writer} exhausted {IF_MATCH_MAX_ATTEMPTS} retries on increment {increment}"
                        )
                        .into());
                    }
                    // Deterministic jitter keeps writers from retrying in lockstep without
                    // depending on a random source in the test.
                    let jitter = (writer % 17 + (attempt % 17) * 7 + (current % 17) * 13) % 17;
                    let backoff_ms = u64::try_from(attempt.min(5) * 4 + jitter).unwrap_or(36);
                    tokio::time::sleep(tokio::time::Duration::from_millis(backoff_ms)).await;
                }
            }
            Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
        }));
    }
    for handle in handles {
        let result = handle.await.map_err(|error| format!("counter writer task failed: {error}"))?;
        result?;
    }

    let acknowledged_count = acknowledged.load(Ordering::SeqCst);
    assert_eq!(
        acknowledged_count,
        IF_MATCH_WRITERS * IF_MATCH_INCREMENTS,
        "every counter increment should have acknowledged one swap"
    );
    let expected = acknowledged_count.to_string();
    let mut final_etag: Option<String> = None;
    for (node, client) in clients.iter().enumerate() {
        let response = client
            .get_object()
            .bucket(BUCKET)
            .key(&key)
            .send()
            .await
            .map_err(|error| format!("node {node} final counter GET failed: {error:?}"))?;
        let served_etag = response.e_tag().map(str::to_owned);
        let served_body = response
            .body
            .collect()
            .await
            .map_err(|error| format!("node {node} final counter GET body failed: {error:?}"))?
            .into_bytes();
        assert_eq!(
            std::str::from_utf8(&served_body).map_err(|error| format!("node {node} final counter is not UTF-8: {error}"))?,
            expected,
            "node {node} lost an acknowledged counter swap"
        );
        match &final_etag {
            Some(expected_etag) => assert_eq!(
                served_etag.as_deref(),
                Some(expected_etag.as_str()),
                "node {node} served a stale final counter ETag"
            ),
            None => final_etag = served_etag,
        }
    }

    cleanup_object(&clients[0], &key).await?;
    Ok(())
}
