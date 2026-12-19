// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

async fn signed_socket(fixture: &Fixture, operation: &str, input: Value) -> (http::StatusCode, Value) {
    super::compat_harness::signed_tcp_socket_call(fixture, operation, input).await
}

#[test]
#[serial_test::serial]
fn signed_vector_socket_uses_real_iam_catalog_and_managed_storage() {
    run_large_stack_test("vector-app-signed-socket", || async {
        let fixture = Fixture::new().await;
        let bucket = format!("vectors-{}", Uuid::new_v4().simple());
        let audit = crate::storage::helper::MutationCompletionProbe::install(&bucket);
        let (status, output) = signed_socket(&fixture, "CreateVectorBucket", json!({"vectorBucketName":bucket})).await;
        assert_eq!(status, http::StatusCode::OK, "{output}");
        assert_eq!(
            output["vectorBucketArn"],
            format!("arn:aws:s3vectors:{}::bucket/{bucket}", fixture.service.region)
        );
        let (status, output) = signed_socket(&fixture, "CreateIndex", json!({"vectorBucketName":bucket,"indexName":"index.one","dataType":"float32","dimension":2,"distanceMetric":"euclidean"})).await;
        assert_eq!(status, http::StatusCode::OK, "{output}");
        let (status, output) = signed_socket(
            &fixture,
            "PutVectors",
            json!({"vectorBucketName":bucket,"indexName":"index.one","vectors":[{"key":"one","data":{"float32":[1.0,2.0]}}]}),
        )
        .await;
        assert_eq!(status, http::StatusCode::OK, "{output}");
        let read = json!({"vectorBucketName":bucket,"indexName":"index.one","keys":["one"],"returnData":true});
        let (status, output) = signed_socket(&fixture, "GetVectors", read.clone()).await;
        assert_eq!(status, http::StatusCode::OK, "{output}");
        assert_eq!(output["vectors"][0]["data"]["float32"], json!([1.0, 2.0]));
        fixture
            .set_statements(json!([
                {"Effect":"Allow","Action":"s3vectors:*","Resource":"*"},
                {"Effect":"Deny","Action":"s3vectors:GetVectors","Resource":"*"}
            ]))
            .await;
        let (status, output) = signed_socket(&fixture, "GetVectors", read).await;
        assert_eq!(status, http::StatusCode::FORBIDDEN);
        assert_eq!(output["__type"], "AccessDeniedException");
        audit.wait_for(5, 0).await;
        let audits = audit.audits.lock().unwrap();
        let vector_audits: Vec<_> = audits
            .iter()
            .filter(|entry| entry.api.name.as_deref() == Some("GetVectors"))
            .collect();
        assert_eq!(vector_audits.len(), 2);
        assert!(
            vector_audits
                .iter()
                .all(|entry| entry.access_key.as_deref() == Some(fixture.credentials.access_key.as_str()))
        );
        let values: Vec<_> = vector_audits
            .into_iter()
            .map(|entry| serde_json::to_value(entry).unwrap())
            .collect();
        assert!(values.iter().any(|entry| entry["api"]["status_code"] == 200));
        assert!(values.iter().any(|entry| entry["api"]["status_code"] == 403));
    });
}

mod text_query;
