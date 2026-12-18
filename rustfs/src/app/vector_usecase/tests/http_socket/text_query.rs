// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

async fn ok(fixture: &Fixture, operation: &str, body: Value) -> Value {
    let (status, output) = signed_socket(fixture, operation, body).await;
    assert_eq!(status, http::StatusCode::OK, "{operation}: {output}");
    output
}

async fn create(fixture: &Fixture) -> Value {
    let bucket = format!("text-{}", Uuid::new_v4().simple());
    ok(fixture, "CreateVectorBucket", json!({"vectorBucketName":bucket})).await;
    let created = ok(
        fixture,
        "CreateIndex",
        json!({
            "vectorBucketName":bucket,"indexName":"papers","dimension":1,"dataType":"float32","distanceMetric":"euclidean",
            "metadataConfiguration":{"nonFilterableMetadataKeys":["body"],"textSearchConfigurations":[
                {"metadataKey":"title"},{"metadataKey":"body","language":"en"}]}
        }),
    )
    .await;
    created["indexArn"].clone()
}

fn record(key: &str, x: u16, title: &str, body: Value, group: &str) -> Value {
    json!({"key":key,"data":{"float32":[x]},"metadata":{"title":title,"body":body,"group":group}})
}

fn keys(output: &Value) -> Vec<&str> {
    output["vectors"]
        .as_array()
        .expect("vectors array")
        .iter()
        .map(|row| row["key"].as_str().expect("result key"))
        .collect()
}

#[test]
#[serial_test::serial]
fn signed_query_vectors_text_and_hybrid() {
    run_large_stack_test("vector-text-ranking", || async {
        let fixture = Fixture::new().await;
        let index = create(&fixture).await;
        ok(
            &fixture,
            "PutVectors",
            json!({"indexArn":index,"vectors":[
                record("z-near",0,"stone",json!(123),"included"),
                record("y-both",1,"ember",json!("the fox"),"included"),
                record("a-text",30,"ember ember",json!(["bright","running"]),"included"),
                record("excluded",0,"ember ember ember",json!("running"),"other")
            ]}),
        )
        .await;
        let mut text = json!({"indexArn":index,"topK":2,"queryTexts":[{"metadataKey":"title","text":"EMBER"}],
            "filter":{"group":"included"},"returnDistance":true,"returnScores":true});
        let mut hybrid = text.clone();
        hybrid["queryVector"] = json!({"float32":[0]});
        let (text_status, text_result) = signed_socket(&fixture, "QueryVectors", text.clone()).await;
        let (hybrid_status, hybrid_result) = signed_socket(&fixture, "QueryVectors", hybrid.clone()).await;
        assert_eq!(
            (text_status, hybrid_status),
            (http::StatusCode::OK, http::StatusCode::OK),
            "text={text_result}, hybrid={hybrid_result}"
        );
        assert_eq!(keys(&text_result), ["a-text", "y-both"]);
        let scored = &text_result["vectors"][0];
        assert!(scored.get("distance").is_none());
        assert!(scored.get("metadata").is_none());
        assert!(scored["scores"].get("fused").is_none());
        assert!(scored["scores"].get("vectorDistance").is_none());
        assert_eq!(scored["scores"]["bm25Scores"][0]["metadataKey"], "title");
        // Four documents, three containing ember, field lengths 1, 1, 2, 3.
        let idf = (1.0_f64 + 1.5 / 3.5).ln();
        let bm25 = idf * 2.0 * 2.2 / (2.0 + 1.2 * (0.25 + 0.75 * 2.0 / 1.75));
        assert!((scored["scores"]["bm25Scores"][0]["score"].as_f64().unwrap() - bm25).abs() < 1e-6);

        assert_eq!(keys(&hybrid_result), ["y-both", "a-text"]);
        let both = &hybrid_result["vectors"][0];
        assert_eq!(both["distance"], 1.0);
        assert_eq!(both["scores"]["vectorDistance"], 1.0);
        assert!((both["scores"]["fused"].as_f64().unwrap() - 2.0 / 62.0).abs() < 1e-7);
        let far = &hybrid_result["vectors"][1];
        assert!(far.get("distance").is_none());
        assert!(far["scores"].get("vectorDistance").is_none());
        assert!((far["scores"]["fused"].as_f64().unwrap() - 1.0 / 61.0).abs() < 1e-7);

        for query in [&text, &hybrid] {
            let mut projected = query.clone();
            projected.as_object_mut().unwrap().remove("returnScores");
            projected["returnMetadata"] = json!(true);
            let output = ok(&fixture, "QueryVectors", projected.clone()).await;
            assert_eq!(
                keys(&output),
                if query == &text {
                    keys(&text_result)
                } else {
                    keys(&hybrid_result)
                }
            );
            assert!(
                output["vectors"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .all(|r| r.get("scores").is_none() && r["metadata"]["group"] == "included")
            );
            projected["returnScores"] = json!(false);
            assert_eq!(ok(&fixture, "QueryVectors", projected).await, output);
        }

        hybrid["queryTexts"][0]["text"] = json!("stone");
        hybrid["returnDistance"] = json!(false);
        let changed = ok(&fixture, "QueryVectors", hybrid.clone()).await;
        assert_eq!(keys(&changed), ["z-near", "y-both"]);
        assert!(changed["vectors"][0].get("distance").is_none());
        assert_eq!(changed["vectors"][0]["scores"]["vectorDistance"], 0.0);
        assert!(changed["vectors"][1]["scores"].get("bm25Scores").is_none());
        hybrid.as_object_mut().unwrap().remove("queryTexts");
        let vector = ok(&fixture, "QueryVectors", hybrid.clone()).await;
        assert_eq!(keys(&vector), ["z-near", "y-both"]);
        assert!(
            vector["vectors"]
                .as_array()
                .unwrap()
                .iter()
                .all(|r| r.get("scores").is_none())
        );

        text["queryTexts"] = json!([{"metadataKey":"body","text":"run"},{"metadataKey":"title","text":"ember"}]);
        let multi = ok(&fixture, "QueryVectors", text.clone()).await;
        assert_eq!(keys(&multi), ["a-text", "y-both"]);
        let scores = multi["vectors"][0]["scores"]["bm25Scores"].as_array().unwrap();
        assert_eq!(
            scores.iter().map(|s| s["metadataKey"].as_str().unwrap()).collect::<Vec<_>>(),
            ["body", "title"]
        );
        let index_info = ok(&fixture, "GetIndex", json!({"indexArn":index})).await;
        assert_eq!(index_info["index"]["indexMode"], "ENHANCED");
        assert_eq!(
            index_info["index"]["metadataConfiguration"]["textSearchConfigurations"],
            json!([
            {"metadataKey":"body","language":"en","status":"ACTIVE"},{"metadataKey":"title","status":"ACTIVE"}])
        );

        for invalid in [
            json!([{"metadataKey":"missing","text":"ember"}]),
            json!([{"metadataKey":"body","text":"a"},{"metadataKey":"body","text":"b"}]),
        ] {
            let mut body = text.clone();
            body["queryTexts"] = invalid;
            let (status, response) = signed_socket(&fixture, "QueryVectors", body).await;
            assert_eq!(status, http::StatusCode::BAD_REQUEST);
            assert_eq!(response["__type"], "ValidationException");
        }
        ok(
            &fixture,
            "PutVectors",
            json!({"indexArn":index,"vectors":[record("a-text",30,"stone",json!("walk"),"included")]}),
        )
        .await;
        assert_eq!(keys(&ok(&fixture, "QueryVectors", text.clone()).await), ["y-both"]);
        ok(&fixture, "DeleteVectors", json!({"indexArn":index,"keys":["y-both"]})).await;
        assert!(keys(&ok(&fixture, "QueryVectors", text.clone()).await).is_empty());

        fixture
            .set_statements(json!([{"Effect":"Allow","Action":"s3vectors:QueryVectors","Resource":"*"}]))
            .await;
        hybrid.as_object_mut().unwrap().remove("filter");
        ok(&fixture, "QueryVectors", hybrid).await;
        text.as_object_mut().unwrap().remove("filter");
        for vector in [None, Some(json!({"float32":[0]}))] {
            if let Some(v) = vector {
                text["queryVector"] = v;
            }
            let (status, output) = signed_socket(&fixture, "QueryVectors", text.clone()).await;
            assert_eq!(status, http::StatusCode::FORBIDDEN);
            assert_eq!(output["__type"], "AccessDeniedException");
        }
    });
}

#[test]
#[serial_test::serial]
fn signed_query_vectors_text_pages_keep_ranks_scores_and_metadata() {
    run_large_stack_test("vector-text-pages", || async {
        let fixture = Fixture::new().await;
        let index = create(&fixture).await;
        let records: Vec<_> = (0..102_u16)
            .map(|i| record(&format!("row-{i:03}"), i, "fern", json!("garden garden"), "before"))
            .collect();
        ok(&fixture, "PutVectors", json!({"indexArn":index,"vectors":records})).await;
        let mut query = json!({"indexArn":index,"topK":102,"queryTexts":[{"metadataKey":"title","text":"fern"},{"metadataKey":"body","text":"garden"}],
            "queryVector":{"float32":[0]},"returnMetadata":true,"returnScores":true});
        let first = ok(&fixture, "QueryVectors", query.clone()).await;
        assert_eq!(keys(&first).len(), 100);
        assert_eq!(keys(&first)[99], "row-099");
        let bm25 = first["vectors"][0]["scores"]["bm25Scores"].clone();
        assert_eq!(bm25[0]["metadataKey"], "body");
        assert_eq!(bm25[1]["metadataKey"], "title");
        assert_ne!(bm25[0]["score"], bm25[1]["score"]);
        query["nextToken"] = first["nextToken"].clone();
        ok(
            &fixture,
            "UpdateMetadataConfiguration",
            json!({"indexArn":index,"delete":{"textSearchConfigurations":[{"metadataKey":"body"}]}}),
        )
        .await;
        let mut fresh = query.clone();
        fresh.as_object_mut().unwrap().remove("nextToken");
        assert_eq!(signed_socket(&fixture, "QueryVectors", fresh).await.0, http::StatusCode::BAD_REQUEST);
        ok(&fixture, "DeleteVectors", json!({"indexArn":index,"keys":["row-100"]})).await;
        ok(
            &fixture,
            "PutVectors",
            json!({"indexArn":index,"vectors":[record("row-101",0,"other",json!(""),"after")]}),
        )
        .await;
        query["queryTexts"].as_array_mut().unwrap().reverse();
        let page = ok(&fixture, "QueryVectors", query.clone()).await;
        assert_eq!(keys(&page), ["row-100", "row-101"]);
        assert!(page.get("nextToken").is_none());
        for (i, row) in page["vectors"].as_array().unwrap().iter().enumerate() {
            assert_eq!(row["metadata"]["group"], "before");
            assert_eq!(row["scores"]["bm25Scores"], bm25);
            assert_eq!(row["scores"]["vectorDistance"].as_f64(), Some(100.0 + i as f64));
            assert!((row["scores"]["fused"].as_f64().unwrap() - 2.0 / (161.0 + i as f64)).abs() < 1e-7);
        }
        fixture
            .set_statements(json!([{"Effect":"Allow","Action":"s3vectors:QueryVectors","Resource":"*"}]))
            .await;
        assert_eq!(
            signed_socket(&fixture, "QueryVectors", query.clone()).await.0,
            http::StatusCode::FORBIDDEN
        );
        fixture
            .set_statements(json!([{"Effect":"Allow","Action":"s3vectors:*","Resource":"*"}]))
            .await;
        for (key, changed) in [
            ("queryTexts", json!([{"metadataKey":"title","text":"other"}])),
            ("returnScores", json!(false)),
        ] {
            let mut other = query.clone();
            other[key] = changed;
            assert_eq!(signed_socket(&fixture, "QueryVectors", other).await.0, http::StatusCode::BAD_REQUEST);
        }
    });
}

#[test]
#[serial_test::serial]
fn signed_query_vectors_text_adds_relevance_across_fields() {
    run_large_stack_test("vector-text-multiple-fields", || async {
        let fixture = Fixture::new().await;
        let bucket = format!("text-{}", Uuid::new_v4().simple());
        ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName":bucket})).await;
        let index = ok(&fixture, "CreateIndex", json!({
            "vectorBucketName":bucket, "indexName":"places", "dimension":1, "dataType":"float32", "distanceMetric":"euclidean",
            "metadataConfiguration":{"textSearchConfigurations":[{"metadataKey":"title"},{"metadataKey":"body"}]}
        })).await;
        let index = &index["indexArn"];
        ok(
            &fixture,
            "PutVectors",
            json!({"indexArn":index,"vectors":[
                record("title-only",0,"river river river",json!("noise"),"places"),
                record("body-only",0,"noise",json!("river river river"),"places"),
                record("both",0,"river",json!("river"),"places")
            ]}),
        )
        .await;
        let title = json!({"metadataKey":"title","text":"river"});
        let body = json!({"metadataKey":"body","text":"river"});
        for (fields, expected) in [
            (json!([title]), vec!["title-only", "both"]),
            (json!([body]), vec!["body-only", "both"]),
            (json!([title, body]), vec!["both", "body-only", "title-only"]),
        ] {
            let result = ok(&fixture, "QueryVectors", json!({"indexArn":index,"topK":3,"queryTexts":fields})).await;
            assert_eq!(keys(&result), expected);
        }
    });
}

mod update;
