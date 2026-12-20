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
use tokio::sync::Barrier;
use tracing::{info, warn};

const BUCKET: &str = "conditional-put-race-bucket";
const BUCKET_METADATA_RELOAD_BUCKET: &str = "bucket-metadata-reload-barrier";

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

const IF_MATCH_RACE_WRITERS_PER_NODE: usize = 2;
const IF_MATCH_COUNTER_INCREMENTS_PER_WRITER: u64 = 10;
const IF_MATCH_MAX_ATTEMPTS_PER_WRITER: usize = 2_000;

/// Outcome of one `If-Match` PUT: the new ETag, or `None` for 412.
async fn if_match_put(
    client: &Client,
    key: &str,
    body: Bytes,
    etag: &str,
) -> Result<Option<String>, Box<dyn std::error::Error + Send + Sync>> {
    match client
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(body.into())
        .if_match(etag)
        .send()
        .await
    {
        Ok(resp) => Ok(Some(resp.e_tag().ok_or("If-Match PUT returned no ETag")?.to_string())),
        Err(SdkError::ServiceError(e)) if e.err().meta().code() == Some("PreconditionFailed") => Ok(None),
        Err(e) => Err(format!("If-Match PUT failed with something other than 412: {e:?}").into()),
    }
}

async fn get_body_and_etag(client: &Client, key: &str) -> Result<(Bytes, String), Box<dyn std::error::Error + Send + Sync>> {
    let resp = client.get_object().bucket(BUCKET).key(key).send().await?;
    let etag = resp.e_tag().ok_or("GET returned no ETag")?.to_string();
    let body = resp.body.collect().await?.into_bytes();
    Ok((body, etag))
}

/// Every node receives an `If-Match` PUT carrying the same current ETag at the
/// same moment. Exactly one may win; the others must get 412, and every node
/// must then serve the winner's body under the winner's ETag.
#[tokio::test]
async fn test_conditional_put_if_match_race_cluster() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    crate::common::init_logging();
    info!("Starting If-Match conditional PUT race test with auto cluster");

    let mut cluster = RustFSTestClusterEnvironment::new(4).await?;
    cluster.start().await?;
    cluster.create_test_bucket(BUCKET).await?;
    let clients = cluster.create_all_clients()?;

    let key = format!("if-match-race-{}", std::process::id());
    let mut etag = clients[0]
        .put_object()
        .bucket(BUCKET)
        .key(&key)
        .body(Bytes::from_static(b"initial").into())
        .send()
        .await?
        .e_tag()
        .ok_or("initial PUT returned no ETag")?
        .to_string();

    for iteration in 1..=5 {
        let barrier = Arc::new(Barrier::new(clients.len()));
        let handles: Vec<_> = clients
            .iter()
            .enumerate()
            .map(|(writer, client)| {
                let (client, barrier, key, etag) = (client.clone(), barrier.clone(), key.clone(), etag.clone());
                let body = Bytes::from(format!("iteration {iteration} writer {writer}"));
                tokio::spawn(async move {
                    barrier.wait().await;
                    let outcome = if_match_put(&client, &key, body.clone(), &etag).await;
                    outcome.map(|won| won.map(|new_etag| (new_etag, body)))
                })
            })
            .collect();

        let mut winners = Vec::new();
        for handle in handles {
            if let Some(winner) = handle.await.expect("If-Match writer task panicked")? {
                winners.push(winner);
            }
        }
        assert_eq!(
            winners.len(),
            1,
            "iteration {iteration}: {} of {} If-Match PUTs on ETag {etag} succeeded",
            winners.len(),
            clients.len()
        );
        let (winner_etag, winner_body) = winners.pop().expect("exactly one winner");

        for (node, client) in clients.iter().enumerate() {
            let (body, stored_etag) = get_body_and_etag(client, &key).await?;
            assert_eq!(stored_etag, winner_etag, "iteration {iteration}: node {node} serves another ETag");
            assert_eq!(body, winner_body, "iteration {iteration}: node {node} serves another body");
        }
        etag = winner_etag;
    }

    cleanup_object(&clients[0], &key).await?;
    Ok(())
}

/// Read-modify-write increments of one counter object from several writers
/// on every node, each retrying on 412 (the loop-until-win pattern of table
/// formats that commit through `If-Match`). Every acknowledged swap must be
/// visible: the final counter equals the number of successful PUTs.
#[tokio::test]
async fn test_conditional_put_if_match_counter_has_no_lost_updates() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    crate::common::init_logging();
    info!("Starting If-Match read-modify-write counter test with auto cluster");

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
        .await?;

    let writers: Vec<Client> = clients
        .iter()
        .flat_map(|client| std::iter::repeat_n(client.clone(), IF_MATCH_RACE_WRITERS_PER_NODE))
        .collect();
    let barrier = Arc::new(Barrier::new(writers.len()));
    let handles: Vec<_> = writers
        .into_iter()
        .enumerate()
        .map(|(writer, client)| {
            let (barrier, key) = (barrier.clone(), key.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                let (mut won, mut lost, mut consecutive_losses) = (0u64, 0usize, 0u64);
                for _ in 0..IF_MATCH_MAX_ATTEMPTS_PER_WRITER {
                    if won == IF_MATCH_COUNTER_INCREMENTS_PER_WRITER {
                        break;
                    }
                    let (body, etag) = get_body_and_etag(&client, &key).await?;
                    let value: u64 = std::str::from_utf8(&body)?.parse()?;
                    match if_match_put(&client, &key, Bytes::from((value + 1).to_string()), &etag).await? {
                        Some(_) => {
                            won += 1;
                            consecutive_losses = 0;
                        }
                        None => {
                            lost += 1;
                            consecutive_losses += 1;
                            // Jittered backoff that widens with consecutive 412s keeps the
                            // losers from re-colliding in lockstep; a win resets it.
                            let window_ms = 5 * consecutive_losses.min(10);
                            let delay_ms = rand::random_range(0..=window_ms);
                            tokio::time::sleep(tokio::time::Duration::from_millis(delay_ms)).await;
                        }
                    }
                }
                info!("  writer {writer}: {won} swaps won, {lost} lost (412)");
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(won)
            })
        })
        .collect();

    let mut total_won = 0;
    for handle in handles {
        let won = handle.await.expect("If-Match counter writer task panicked")?;
        assert_eq!(
            won, IF_MATCH_COUNTER_INCREMENTS_PER_WRITER,
            "a writer gave up after {IF_MATCH_MAX_ATTEMPTS_PER_WRITER} attempts"
        );
        total_won += won;
    }

    for (node, client) in clients.iter().enumerate() {
        let (body, _) = get_body_and_etag(client, &key).await?;
        let final_value: u64 = std::str::from_utf8(&body)?.parse()?;
        assert_eq!(
            final_value, total_won,
            "node {node}: counter is {final_value} after {total_won} acknowledged If-Match swaps (lost updates)"
        );
    }

    cleanup_object(&clients[0], &key).await?;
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
        Some("X-Another-Header, x-could-be-anything"),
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
