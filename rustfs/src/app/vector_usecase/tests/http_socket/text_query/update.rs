// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

const UPDATE: &str = "UpdateMetadataConfiguration";

async fn fields(fixture: &Fixture, index: &Value) -> Value {
    ok(fixture, "GetIndex", json!({"indexArn":index})).await["index"]["metadataConfiguration"]["textSearchConfigurations"].clone()
}

fn text(index: &Value, word: &str) -> Value {
    json!({"indexArn":index, "queryTexts":[{"metadataKey":"body","text":word}], "topK":10, "returnScores":true, "returnMetadata":true})
}

async fn rejected(fixture: &Fixture, operation: &str, request: Value, status: http::StatusCode, code: &str) {
    let (actual, error) = signed_socket(fixture, operation, request).await;
    assert_eq!(actual, status, "{operation}: {error}");
    assert_eq!(error["__type"], code, "{operation}: {error}");
}

async fn create_plain(fixture: &Fixture, bucket: &str, name: &str) -> Value {
    ok(
        fixture,
        "CreateIndex",
        json!({
            "vectorBucketName":bucket, "indexName":name, "dataType":"float32", "dimension":1, "distanceMetric":"euclidean",
            "metadataConfiguration":{"nonFilterableMetadataKeys":["body"]}
        }),
    )
    .await["indexArn"]
        .clone()
}

#[test]
#[serial_test::serial]
fn signed_update_metadata_recovers_after_writes_and_matches_fresh_index() {
    run_large_stack_test("vector-text-recovery", || async {
        let fixture = Fixture::new().await;
        let bucket = format!("text-{}", Uuid::new_v4().simple());
        ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName":bucket})).await;
        let index = create_plain(&fixture, &bucket, "papers").await;
        let arn = index.as_str().unwrap();
        let c = record("C", 3, "garden", json!(["fern", "running"]), "included");
        ok(
            &fixture,
            "PutVectors",
            json!({"indexArn":index, "vectors":[
                record("A",1,"notes",json!("amber"),"included"),
                record("B",2,"notes",json!("ochre"),"included"), c
            ]}),
        )
        .await;
        let add = json!({"vectorBucketName":bucket, "indexName":"papers", "add":{"textSearchConfigurations":[{"metadataKey":"body","language":"en"}]}});
        assert_eq!(ok(&fixture, UPDATE, add.clone()).await, json!({"indexArn":index}));
        let building = json!([{"metadataKey":"body","language":"en","status":"BUILDING"}]);
        assert_eq!(fields(&fixture, &index).await, building);
        fixture.text_build_batch(arn).await;
        assert_eq!(fields(&fixture, &index).await, building);
        let remove = json!({"indexArn":index, "delete":{"textSearchConfigurations":[{"metadataKey":"body"}]}});
        for change in [add, remove.clone()] {
            rejected(&fixture, UPDATE, change, http::StatusCode::CONFLICT, "ConflictException").await;
        }
        let vector = json!({"indexArn":index,"queryVector":{"float32":[1]},"topK":1});
        assert_eq!(keys(&ok(&fixture, "QueryVectors", vector).await), ["A"]);
        let query = text(&index, "amber");
        let mut hybrid = query.clone();
        hybrid["queryVector"] = json!({"float32":[1]});
        for input in [query, hybrid] {
            rejected(&fixture, "QueryVectors", input, http::StatusCode::BAD_REQUEST, "ValidationException").await;
        }
        let a = record("A", 1, "notes", json!("cedar"), "included");
        let d = record("D", 4, "garden", json!("amber"), "included");
        ok(&fixture, "PutVectors", json!({"indexArn":index, "vectors":[a,d]})).await;
        ok(&fixture, "DeleteVectors", json!({"indexArn":index,"keys":["B"]})).await;
        fixture.text_build_batch(arn).await;
        assert_eq!(
            fields(&fixture, &index).await,
            json!([{"metadataKey":"body","language":"en","status":"ACTIVE"}])
        );
        let reference = create(&fixture).await;
        ok(&fixture, "PutVectors", json!({"indexArn":reference, "vectors":[a,c,d]})).await;
        for (word, expected) in [
            ("amber", vec!["D"]),
            ("cedar", vec!["A"]),
            ("fern", vec!["C"]),
            ("run", vec!["C"]),
            ("ochre", vec![]),
        ] {
            let actual = ok(&fixture, "QueryVectors", text(&index, word)).await;
            assert_eq!(keys(&actual), expected);
            assert_eq!(actual, ok(&fixture, "QueryVectors", text(&reference, word)).await);
        }

        let add_more =
            json!({"indexArn":index, "add":{"textSearchConfigurations":[{"metadataKey":"title"},{"metadataKey":"absent"}]}});
        ok(&fixture, UPDATE, add_more).await;
        let mut combined = text(&index, "amber fern");
        assert_eq!(keys(&ok(&fixture, "QueryVectors", text(&index, "fern")).await), ["C"]);
        combined["queryTexts"]
            .as_array_mut()
            .unwrap()
            .push(json!({"metadataKey":"title","text":"garden"}));
        rejected(
            &fixture,
            "QueryVectors",
            combined.clone(),
            http::StatusCode::BAD_REQUEST,
            "ValidationException",
        )
        .await;
        combined["queryVector"] = json!({"float32":[2]});
        rejected(
            &fixture,
            "QueryVectors",
            combined.clone(),
            http::StatusCode::BAD_REQUEST,
            "ValidationException",
        )
        .await;
        fixture.text_build_batch(arn).await;
        fixture.text_build_batch(arn).await;
        for hybrid in [true, false] {
            if !hybrid {
                combined.as_object_mut().unwrap().remove("queryVector");
            }
            let mut control = combined.clone();
            control["indexArn"] = reference.clone();
            let result = ok(&fixture, "QueryVectors", combined.clone()).await;
            assert_eq!(result, ok(&fixture, "QueryVectors", control).await);
            let mut projected = combined.clone();
            projected["returnScores"] = json!(false);
            assert_eq!(keys(&ok(&fixture, "QueryVectors", projected).await), keys(&result));
        }
        ok(&fixture, UPDATE, remove).await;
        rejected(
            &fixture,
            "QueryVectors",
            text(&index, "cedar"),
            http::StatusCode::BAD_REQUEST,
            "ValidationException",
        )
        .await;
        let read = ok(&fixture, "GetVectors", json!({"indexArn":index,"keys":["A","B"],"returnMetadata":true})).await;
        assert_eq!(keys(&read), ["A"]);
        assert_eq!(read["vectors"][0]["metadata"]["body"], "cedar");
        ok(
            &fixture,
            UPDATE,
            json!({"indexArn":index,"delete":{"textSearchConfigurations":[{"metadataKey":"title"},{"metadataKey":"absent"}]}}),
        )
        .await;
        let info = ok(&fixture, "GetIndex", json!({"indexArn":index})).await;
        let metadata = &info["index"]["metadataConfiguration"];
        assert_eq!(metadata["nonFilterableMetadataKeys"], json!(["body"]));
        assert!(metadata.get("textSearchConfigurations").is_none());
        ok(
            &fixture,
            "PutVectors",
            json!({"indexArn":index,"vectors":[record("E",5,"notes",json!(12),"included")]}),
        )
        .await;
        ok(
            &fixture,
            UPDATE,
            json!({"indexArn":index,"add":{"textSearchConfigurations":[{"metadataKey":"body"}]}}),
        )
        .await;
        fixture.text_build_batch(arn).await;
        fixture.text_build_batch(arn).await;
        assert_eq!(keys(&ok(&fixture, "QueryVectors", text(&index, "running")).await), ["C"]);
        assert!(keys(&ok(&fixture, "QueryVectors", text(&index, "run")).await).is_empty());
    });
}

#[test]
#[serial_test::serial]
fn signed_update_metadata_enforces_index_permissions_and_atomic_changes() {
    run_large_stack_test("vector-text-permissions", || async {
        let fixture = Fixture::new().await;
        let bucket = format!("text-{}", Uuid::new_v4().simple());
        ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName":bucket})).await;
        let index = create_plain(&fixture, &bucket, "papers").await;
        let other = create_plain(&fixture, &bucket, "other").await;
        let add = json!({"indexArn":index,"add":{"textSearchConfigurations":[{"metadataKey":"body"}]}});
        let action = "s3vectors:UpdateMetadataConfiguration";
        let policy = json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Deny","Action":action,"Resource":index,"Principal":"*"
        }]});
        ok(
            &fixture,
            "PutVectorBucketPolicy",
            json!({"vectorBucketName":bucket,"policy":policy.to_string()}),
        )
        .await;
        rejected(&fixture, UPDATE, add.clone(), http::StatusCode::FORBIDDEN, "AccessDeniedException").await;
        ok(&fixture, "DeleteVectorBucketPolicy", json!({"vectorBucketName":bucket})).await;
        for statements in [
            json!([{"Effect":"Allow","Action":"s3vectors:GetIndex","Resource":"*"}]),
            json!([{"Effect":"Allow","Action":action,"Resource":other}]),
            json!([{"Effect":"Allow","Action":"s3vectors:*","Resource":"*"},{"Effect":"Deny","Action":action,"Resource":index}]),
        ] {
            fixture.set_statements(statements).await;
            rejected(&fixture, UPDATE, add.clone(), http::StatusCode::FORBIDDEN, "AccessDeniedException").await;
        }
        fixture
            .set_statements(json!([{"Effect":"Allow","Action":action,"Resource":index}]))
            .await;
        assert_eq!(ok(&fixture, UPDATE, add.clone()).await, json!({"indexArn":index}));
        fixture
            .set_statements(json!([{"Effect":"Allow","Action":"s3vectors:*","Resource":"*"}]))
            .await;
        let original = json!([{"metadataKey":"body","status":"ACTIVE"}]);
        assert_eq!(fields(&fixture, &index).await, original);
        let many: Vec<_> = (0..10).map(|i| json!({"metadataKey":format!("extra{i}")})).collect();
        for change in [
            add,
            json!({"indexArn":index,"add":{"textSearchConfigurations":[{"metadataKey":"title"},{"metadataKey":"body","language":"en"}]}}),
            json!({"indexArn":index,"delete":{"textSearchConfigurations":[{"metadataKey":"body"},{"metadataKey":"missing"}]}}),
            json!({"indexArn":index,"add":{"textSearchConfigurations":many}}),
        ] {
            rejected(&fixture, UPDATE, change, http::StatusCode::BAD_REQUEST, "ValidationException").await;
            assert_eq!(fields(&fixture, &index).await, original);
        }
        ok(&fixture, UPDATE, json!({"indexArn":index,"add":{"textSearchConfigurations":many[..9]}})).await;
        assert_eq!(fields(&fixture, &index).await.as_array().unwrap().len(), 10);
    });
}

#[test]
#[serial_test::serial]
fn signed_update_metadata_preserves_vector_only_tokens_across_text_builds() {
    run_large_stack_test("vector-text-vector-pages", || async {
        let fixture = Fixture::new().await;
        let bucket = format!("text-{}", Uuid::new_v4().simple());
        ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName":bucket})).await;
        let index = create_plain(&fixture, &bucket, "papers").await;
        let records: Vec<_> = (0..102_u16)
            .map(|i| record(&format!("row-{i:03}"), i, "fern", json!("original"), "before"))
            .collect();
        ok(&fixture, "PutVectors", json!({"indexArn":index,"vectors":records})).await;
        let mut query =
            json!({"indexArn":index,"topK":102,"queryVector":{"float32":[0]},"returnMetadata":true,"returnDistance":true});
        let first = ok(&fixture, "QueryVectors", query.clone()).await;
        assert_eq!(keys(&first).len(), 100);
        query["nextToken"] = first["nextToken"].clone();
        ok(
            &fixture,
            UPDATE,
            json!({"indexArn":index,"add":{"textSearchConfigurations":[{"metadataKey":"body"}]}}),
        )
        .await;
        ok(&fixture, "DeleteVectors", json!({"indexArn":index,"keys":["row-100","row-101"]})).await;
        // Keep replacing the same key while all 100 source rows are indexed.
        // Each successful batch must shrink the remaining work or publish ACTIVE.
        let arn = index.as_str().unwrap();
        let mut pass = 0_u16;
        while fields(&fixture, &index).await[0]["status"] == "BUILDING" {
            assert!(pass <= 100, "each batch must make progress");
            let row = record("writer", pass, "fern", json!(format!("cedar{pass}")), "after");
            tokio::join!(
                fixture.text_build_batch(arn),
                ok(&fixture, "PutVectors", json!({"indexArn":index,"vectors":[row]}))
            );
            pass += 1;
        }
        assert!(pass >= 2);
        assert_eq!(fields(&fixture, &index).await[0]["status"], "ACTIVE");
        let last = format!("cedar{}", pass - 1);
        assert_eq!(keys(&ok(&fixture, "QueryVectors", text(&index, &last)).await), ["writer"]);
        assert!(keys(&ok(&fixture, "QueryVectors", text(&index, "cedar0")).await).is_empty());
        let page = ok(&fixture, "QueryVectors", query.clone()).await;
        assert_eq!(keys(&page), ["row-100", "row-101"]);
        assert_eq!(page["vectors"][0]["distance"], 100.0);
        assert_eq!(page["vectors"][1]["metadata"]["body"], "original");
        query["queryVector"]["float32"] = json!([1]);
        rejected(&fixture, "QueryVectors", query, http::StatusCode::BAD_REQUEST, "ValidationException").await;
    });
}

#[test]
#[serial_test::serial]
fn signed_update_metadata_skips_old_worker_after_recreating_an_index() {
    use crate::table_catalog::{VectorMaintenanceNotEligible, VectorMaintenanceWorkerResult};

    run_large_stack_test("vector-text-recreate", || async {
        let fixture = Fixture::new().await;
        let bucket = format!("text-{}", Uuid::new_v4().simple());
        ok(&fixture, "CreateVectorBucket", json!({"vectorBucketName":bucket})).await;
        let index = create_plain(&fixture, &bucket, "papers").await;
        let arn = index.as_str().unwrap();
        let start = async |word: &str| {
            let row = record("A", 1, "notes", json!(word), "included");
            ok(&fixture, "PutVectors", json!({"indexArn":index, "vectors":[row]})).await;
            ok(
                &fixture,
                UPDATE,
                json!({"indexArn":index,"add":{"textSearchConfigurations":[{"metadataKey":"body"}]}}),
            )
            .await;
            fixture.index_entry(arn).await
        };
        let (catalog, old) = start("amber").await;
        ok(&fixture, "DeleteIndex", json!({"indexArn":index})).await;
        assert_eq!(create_plain(&fixture, &bucket, "papers").await, index);
        let (_, replacement) = start("cedar").await;
        assert_ne!(old.head().resource_identity(), replacement.head().resource_identity());
        let result = maintenance::run_text_build_batch(fixture.app.clone(), catalog, &old)
            .await
            .unwrap();
        assert!(
            matches!(
                result,
                VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::ResourceChanged)
            ),
            "{result:?}"
        );
        let (_, current) = fixture.index_entry(arn).await;
        assert_eq!(current.head().version_token(), replacement.head().version_token());
        fixture.text_build_batch(arn).await;
        fixture.text_build_batch(arn).await;
        assert_eq!(keys(&ok(&fixture, "QueryVectors", text(&index, "cedar")).await), ["A"]);
        assert!(keys(&ok(&fixture, "QueryVectors", text(&index, "amber")).await).is_empty());
    });
}
