// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::compat_harness::{SigV4WireClient, restore_permissions};
use super::*;

async fn ok(client: &SigV4WireClient, operation: &str, body: Value) -> Value {
    let response = client.call(operation, body).await;
    assert_eq!(response.status, http::StatusCode::OK, "{operation} failed: {}", response.json);
    response.json
}

async fn seed_index(client: &SigV4WireClient) -> (String, String) {
    let bucket = format!("inverted-pages-{}", Uuid::new_v4().simple());
    ok(client, "CreateVectorBucket", json!({"vectorBucketName": bucket})).await;
    let created = ok(
        client,
        "CreateIndex",
        json!({
            "vectorBucketName": bucket, "indexName": "search", "dataType": "float32",
            "dimension": 1, "distanceMetric": "euclidean",
            "metadataConfiguration": {"textSearchConfigurations": [{"metadataKey": "title"}]}
        }),
    )
    .await;
    let arn = created["indexArn"].as_str().expect("created index ARN");
    // The nearest vector has no text match. The strongest text match is outside the 102 nearest vectors.
    for start in [0, 35, 70] {
        let vectors: Vec<_> = (start..(start + 35).min(103)).map(|i| {
            let title = match i {
                0 => "stone",
                102 => "fern fern fern",
                _ => "fern",
            };
            json!({"key": format!("row-{i:03}"), "data": {"float32": [i]}, "metadata": {"title": title, "revision": "original"}})
        }).collect();
        ok(client, "PutVectors", json!({"indexArn": arn, "vectors": vectors})).await;
    }
    (bucket, arn.to_owned())
}

#[test]
#[serial_test::serial]
fn inverted_query_saturation_returns_503_without_blocking_delete() {
    use crate::table_catalog::{VectorQueryMode, VectorQueryOutcome};

    const CONCURRENCY: usize = 16;
    run_inverted_index_test("inverted-query-saturation", || async {
        let fixture = Fixture::new().await;
        let server = SdkServer::new(&fixture).await;
        let client = server.wire_client(&fixture.credentials);
        let result = AssertUnwindSafe(async {
            let (bucket, arn) = seed_index(&client).await;
            let text = json!({"indexArn": arn, "topK": 5, "returnScores": true,
                "queryTexts": [{"metadataKey": "title", "text": "fern"}]});
            let mut hybrid = text.clone();
            hybrid["queryVector"] = json!({"float32": [0]});
            let cache = fixture.app.vector_numeric_proof_cache();
            let previous = fixture.service.diagnostics().snapshot().total_queries_recorded;

            // Leave just one sixteenth of the node budget for a small indexed request.
            let mut held = cache.saturate_text_query_budget_for_test();
            drop(
                held.split(held.num_permits() / CONCURRENCY)
                    .expect("release one query's share"),
            );
            let expected = ok(&client, "QueryVectors", hybrid.clone()).await;
            assert!(expected["vectors"][0]["scores"]["fused"].is_number());
            drop(held);

            let requests = (0..CONCURRENCY).map(|_| ok(&client, "QueryVectors", hybrid.clone()));
            for response in futures_util::future::join_all(requests).await {
                assert_eq!(response, expected);
            }
            let mut records = fixture.service.diagnostics().snapshot().queries;
            records.retain(|record| record.sequence > previous);
            assert_eq!(records.len(), CONCURRENCY + 1);
            for record in records {
                assert_eq!(record.mode, VectorQueryMode::Hybrid);
                assert_eq!(record.text.path(), "inverted");
                assert_eq!(record.text.text_rows_scanned, 0);
            }

            let held = cache.saturate_text_query_budget_for_test();
            tokio::time::timeout(Duration::from_secs(15), async {
                for (query, mode) in [(text, VectorQueryMode::FullText), (hybrid, VectorQueryMode::Hybrid)] {
                    let response = client.call("QueryVectors", query).await;
                    assert_eq!(response.status, http::StatusCode::SERVICE_UNAVAILABLE, "{}", response.json);
                    let diagnostics = fixture.service.diagnostics().snapshot();
                    let rejected = diagnostics.queries.last().expect("rejected query diagnostic");
                    assert_eq!(rejected.mode, mode);
                    assert_eq!(rejected.outcome, VectorQueryOutcome::ExecutionError);
                    assert_eq!(rejected.catalog_generation, None);
                    assert_eq!(rejected.manifest_version, None);
                    assert_eq!(rejected.io_read_ops, 0);
                }
                let vector = json!({"indexArn": arn, "topK": 1, "queryVector": {"float32": [0]}});
                let nearest = ok(&client, "QueryVectors", vector).await;
                assert_eq!(nearest["vectors"][0]["key"], "row-000");
                ok(&client, "DeleteIndex", json!({"indexArn": arn})).await;
                ok(&client, "DeleteVectorBucket", json!({"vectorBucketName": bucket})).await;
            })
            .await
            .expect("deletion must complete without releasing the saturated query budget");
            drop(held);
        })
        .catch_unwind()
        .await;
        server.finish().await;
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

async fn check_query_pages(fixture: &Fixture, client: &SigV4WireClient, mut query: Value) -> (Value, Value) {
    let first = ok(client, "QueryVectors", query.clone()).await;
    let record = fixture
        .service
        .diagnostics()
        .snapshot()
        .queries
        .last()
        .cloned()
        .expect("query diagnostic");
    assert_eq!(record.text.path(), "inverted");
    assert!(record.text.indexed_fragments > 0);
    assert_eq!(record.text.text_rows_scanned, 0);
    let rows = first["vectors"].as_array().unwrap();
    assert_eq!(rows.len(), 100);
    let text_only = rows.iter().find(|row| row["key"] == "row-102").expect("text-only candidate");
    assert!(text_only["scores"]["bm25Scores"][0]["score"].is_number());
    assert!(text_only.get("distance").is_none());
    assert!(text_only["scores"].get("vectorDistance").is_none());
    if query.get("queryVector").is_some() {
        assert!(text_only["scores"]["fused"].is_number());
        let vector_only = rows
            .iter()
            .find(|row| row["key"] == "row-000")
            .expect("vector-only candidate");
        assert!(vector_only["scores"].get("bm25Scores").is_none());
        assert!(vector_only["scores"]["fused"].is_number());
        assert_eq!(vector_only["scores"]["vectorDistance"], 0.0);
    } else {
        assert_eq!(rows[0]["key"], "row-102");
        assert!(!rows.iter().any(|row| row["key"] == "row-000"));
    }
    let mut unscored = query.clone();
    unscored["returnScores"] = json!(false);
    query["nextToken"] = first["nextToken"].clone();
    // Continuations reuse the stored ranking even when new text queries cannot start.
    let held = fixture.app.vector_numeric_proof_cache().saturate_text_query_budget_for_test();
    let last = ok(client, "QueryVectors", query.clone()).await;
    drop(held);
    let tail = last["vectors"].as_array().unwrap();
    assert_eq!(tail.len(), 2);
    assert!(last.get("nextToken").is_none());
    assert!(
        tail.iter()
            .all(|row| row["metadata"]["revision"] == "original" && row["scores"]["bm25Scores"][0]["score"].is_number())
    );
    assert!(tail.iter().any(|row| row["key"] == "row-100"));

    // Compare both pages with a full scan of the same committed snapshot. In this
    // fixture the vector distances are exactly 0..102, so the vector ranks and
    // the excluded last vector are known independently of the search engine.
    {
        let (_guard, _, snapshot) = open_committed_lance_snapshot(fixture, query["indexArn"].as_str().unwrap()).await;
        let reference = snapshot
            .text_matches(&[("title", "fern")], NonZeroUsize::new(102).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(reference.len(), 102);
        let hybrid = query.get("queryVector").is_some();
        let mut expected = Vec::new();
        for (rank, hit) in reference.iter().enumerate() {
            let distance = hit.key.strip_prefix("row-").unwrap().parse::<u32>().unwrap();
            let fused = 1.0 / (61.0 + rank as f64)
                + if distance < 102 {
                    1.0 / (61.0 + f64::from(distance))
                } else {
                    0.0
                };
            expected.push((hit.key.as_str(), Some(hit.scores["title"]), fused));
        }
        if hybrid {
            expected.push(("row-000", None, 1.0 / 61.0));
            expected.sort_by(|a, b| b.2.total_cmp(&a.2).then_with(|| a.0.cmp(b.0)));
            expected.truncate(102);
        }
        for (row, (key, score, fused)) in rows.iter().chain(tail).zip(expected) {
            assert_eq!(row["key"], key);
            if let Some(score) = score {
                assert_eq!(row["scores"]["bm25Scores"][0]["score"].as_f64().unwrap() as f32, score);
            }
            if hybrid {
                assert_eq!(row["scores"]["fused"].as_f64().unwrap() as f32, fused as f32);
            }
        }
    }

    for page in [&first, &last] {
        let projected = ok(client, "QueryVectors", unscored.clone()).await;
        let mut expected = page["vectors"].clone();
        for row in expected.as_array_mut().unwrap() {
            row.as_object_mut().unwrap().remove("scores").expect("scored result");
        }
        assert_eq!(projected["vectors"], expected);
        unscored["nextToken"] = projected["nextToken"].clone();
    }
    (query, last)
}

#[test]
#[serial_test::serial]
fn inverted_queries_keep_scores_across_nodes_and_compaction() {
    run_inverted_index_test("inverted-query-pages", || async {
        let fixture = Fixture::new().await;
        let first = SdkServer::new(&fixture).await;
        let (second, slot) = SdkServer::start_uninstalled(&fixture).await;
        let app = &fixture.app;
        let peer = Arc::new(AppContext::new(app.object_store(), app.iam(), app.kms()));
        assert!(peer.publish_action_credentials(app.action_credentials().get().unwrap()));
        assert!(slot.install(peer.clone()));
        let writer = first.wire_client(&fixture.credentials);
        let reader = second.wire_client(&fixture.credentials);
        let result = AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(120), async {
            let (_, arn) = seed_index(&writer).await;
            let text = json!({"indexArn": arn, "topK": 102, "returnScores": true, "returnMetadata": true,
                "returnDistance": true, "queryTexts": [{"metadataKey": "title", "text": "fern"}]});
            let mut hybrid = text.clone();
            hybrid["queryVector"] = json!({"float32": [0]});
            let (text_page, text_expected) = check_query_pages(&fixture, &writer, text.clone()).await;
            let (hybrid_page, hybrid_expected) = check_query_pages(&fixture, &writer, hybrid).await;

            // Change records on both pending pages and replace their fragments through the maintenance worker.
            ok(
                &writer,
                "PutVectors",
                json!({"indexArn": arn, "vectors": [
                    {"key": "row-100", "data": {"float32": [0]}, "metadata": {"title": "stone", "revision": "updated"}}
                ]}),
            )
            .await;
            ok(&writer, "DeleteVectors", json!({"indexArn": arn, "keys": ["row-099", "row-101"]})).await;
            compact_inverted_index(&fixture, &arn).await;
            {
                let (_guard, _entry, snapshot) = open_committed_lance_snapshot(&fixture, &arn).await;
                let report = snapshot.verify_inverted_index_against_ground_truth().await.unwrap();
                assert_eq!(report.field_stats["title"].covered_fragments, 1);
            }

            fixture
                .set_statements(json!([{"Effect": "Allow", "Action": "s3vectors:QueryVectors", "Resource": "*"}]))
                .await;
            let mut keys_only = text.clone();
            keys_only["returnMetadata"] = json!(false);
            for query in [keys_only, hybrid_page.clone()] {
                let denied = reader.call("QueryVectors", query).await;
                assert_eq!(denied.status, http::StatusCode::FORBIDDEN);
                assert_eq!(denied.error_code(), Some("AccessDeniedException"));
            }
            restore_permissions(&fixture).await;

            let (text_actual, hybrid_actual, _) = tokio::join!(
                ok(&reader, "QueryVectors", text_page),
                ok(&reader, "QueryVectors", hybrid_page),
                ok(
                    &writer,
                    "PutVectors",
                    json!({"indexArn": arn, "vectors": [
                        {"key": "new", "data": {"float32": [0]}, "metadata": {"title": "fern", "revision": "new"}}
                    ]})
                ),
            );
            assert_eq!(text_actual, text_expected);
            assert_eq!(hybrid_actual, hybrid_expected);
            let record = peer
                .vector_diagnostics()
                .snapshot()
                .queries
                .last()
                .cloned()
                .expect("continuation diagnostic");
            assert_eq!(record.mode, crate::table_catalog::VectorQueryMode::Pagination);
            assert_eq!(record.text.path(), "none");
            let fresh = ok(&reader, "QueryVectors", text).await;
            let rows = fresh["vectors"].as_array().unwrap();
            assert_eq!(rows.len(), 100);
            assert!(rows.iter().any(|row| row["key"] == "new"));
            assert!(
                !rows
                    .iter()
                    .any(|row| matches!(row["key"].as_str(), Some("row-099" | "row-100" | "row-101")))
            );
        }))
        .catch_unwind()
        .await;
        first.finish().await;
        second.finish().await;
        cleanup_iam(&fixture).await;
        match result {
            Ok(timeout) => timeout.expect("inverted query pagination timed out"),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    });
}
