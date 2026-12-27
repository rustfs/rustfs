// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::app::vector_access_tests::issue_real_session;
use crate::storage_api::server::http::access::{AccessMarkers, VerifiedSignature};
use http::StatusCode;

const INDEX: &str = "items.v1";
const SIGNED: VerifiedSignature = VerifiedSignature {
    sigv4: true,
    presigned: false,
};

fn preview(
    slot: Arc<ServerContextSlot>,
    region: &str,
    credentials: &Credentials,
    bucket: &str,
    signature: VerifiedSignature,
) -> RequestEnvelope {
    admin_vector_read(slot, region, credentials, bucket, signature, ("CheckVectorKeys", "checkKeys"))
}

fn admin_vector_read(
    slot: Arc<ServerContextSlot>,
    region: &str,
    credentials: &Credentials,
    bucket: &str,
    signature: VerifiedSignature,
    (operation, action): (&str, &str),
) -> RequestEnvelope {
    let mut extensions = http::Extensions::new();
    extensions.insert(slot);
    extensions.insert(crate::app::storage_api::vector_usecase::RequestContext::fallback());
    AccessMarkers::new(operation, signature).install(&mut extensions);
    RequestEnvelope::from_parts(
        RequestHead {
            method: http::Method::POST,
            uri: format!("/rustfs/admin/v5/vectorBuckets/{bucket}/indexes/{INDEX}/vectors:{action}")
                .parse()
                .unwrap(),
            headers: http::HeaderMap::new(),
            credentials: Some(RequestCredentials::without_secret_key(
                credentials.access_key.clone(),
                (!credentials.session_token.is_empty()).then(|| credentials.session_token.clone()),
            )),
            region: Some(region.into()),
            service: Some("s3".into()),
        },
        extensions,
    )
}

#[test]
#[serial_test::serial]
fn admin_key_check_batches_under_current_index_and_bucket_permissions() {
    temp_env::with_var(rustfs_config::ENV_S3VECTORS_ENABLE, Some("true"), || {
        run_large_stack_test("admin-vector-key-check", || async {
            let fixture = Fixture::new().await;
            let bucket = format!("vectors-{}", Uuid::new_v4().simple());
            fixture
                .execute(Request::CreateVectorBucket(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket, "tags": {"team": "search"}
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            fixture
                .execute(Request::CreateIndex(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket, "indexName": INDEX, "dataType": "float32",
                        "dimension": 2, "distanceMetric": "euclidean", "tags": {"view": "public"}
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            let special = " /+%2F雪";
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket, "indexName": INDEX, "vectors": [
                            {"key":"key-499", "data":{"float32":[1.0, 2.0]}},
                            {"key":special, "data":{"float32":[3.0, 4.0]}, "metadata":{"sensitive":"private"}},
                            {"key":"key-100", "data":{"float32":[5.0, 6.0]}}
                        ]
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            let region = &fixture.service.region;
            let bucket_arn = format!("arn:aws:s3vectors:{region}::bucket/{bucket}");
            let arn = format!("{bucket_arn}/index/{INDEX}");
            fixture
                .set_statements(json!([
                    {"Effect":"Allow","Action":"s3vectors:GetVectors","Resource":arn,"Condition":{"StringEquals":{
                        "s3vectors:VectorBucketTag/team":"search","aws:ResourceTag/view":"public"
                    }}},
                    {"Effect":"Allow","Action":"s3vectors:PutVectorBucketPolicy","Resource":bucket_arn},
                    {"Effect":"Deny","Action":"s3:*","Resource":"*"}
                ]))
                .await;
            let session = issue_real_session(
                &fixture.app,
                &fixture.credentials,
                Some(json!({
                    "Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3vectors:GetVectors","Resource":arn}]
                })),
            )
            .await;
            let req = preview(fixture.service.server.clone(), region, &session, &bucket, SIGNED);
            let empty_slot = preview(ServerContextSlot::new(), region, &session, &bucket, SIGNED);
            assert_eq!(
                check_vector_keys(&empty_slot, &bucket, INDEX, vec![special.into()])
                    .await
                    .unwrap_err()
                    .status_code(),
                Some(StatusCode::SERVICE_UNAVAILABLE)
            );
            let audit = crate::storage::helper::MutationCompletionProbe::install(&bucket);
            for count in [1, 100, 101, 500] {
                let mut keys: Vec<_> = (0..count).map(|i| format!("key-{i}")).collect();
                keys[0] = special.into();
                let present = check_vector_keys(&req, &bucket, INDEX, keys).await.expect("key-only read");
                assert_eq!(present, (0..count).map(|i| matches!(i, 0 | 100 | 499)).collect::<Vec<_>>());
            }
            {
                let entries = audit.audits.lock().unwrap();
                let entries: Vec<_> = entries
                    .iter()
                    .filter(|entry| entry.api.name.as_deref() == Some("GetVectors"))
                    .collect();
                assert_eq!(entries.len(), 4);
                assert!(entries.iter().all(|entry| entry.api.status_code == Some(200)
                    && entry.access_key.as_deref() == Some(session.access_key.as_str())));
            }
            let policy = json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Deny","Principal":"*","Action":"s3vectors:GetVectors","Resource":arn}
            ]});
            fixture
                .execute(Request::PutVectorBucketPolicy(
                    serde_json::from_value(json!({
                        "vectorBucketName":bucket,"policy":policy.to_string()
                    }))
                    .unwrap(),
                ))
                .await
                .expect("deny access at the vector bucket");
            for key in [special, "never-stored"] {
                let denied = check_vector_keys(&req, &bucket, INDEX, vec![key.into()]).await.unwrap_err();
                assert_eq!(denied.status_code(), Some(StatusCode::FORBIDDEN));
            }
        });
    });
}

#[test]
#[serial_test::serial]
fn admin_key_check_requires_a_live_signed_operation_and_service() {
    temp_env::with_var(rustfs_config::ENV_S3VECTORS_ENABLE, Some("false"), || {
        run_large_stack_test("admin-vector-key-check-scope", || async {
            let fixture = Fixture::new().await;
            let service = &fixture.service;
            let make = |slot, signature| preview(slot, &service.region, &fixture.credentials, "vectors", signature);
            let refusal = async |req: RequestEnvelope| {
                check_vector_keys(&req, "vectors", INDEX, vec!["key".into()])
                    .await
                    .unwrap_err()
                    .status_code()
            };
            for signature in [
                VerifiedSignature::default(),
                VerifiedSignature {
                    sigv4: true,
                    presigned: true,
                },
            ] {
                assert_eq!(refusal(make(service.server.clone(), signature)).await, Some(StatusCode::FORBIDDEN));
            }
            let mut wrong = make(service.server.clone(), SIGNED);
            *wrong.uri_mut() = "/rustfs/admin/v5/vectorBuckets/other/indexes/items.v1/vectors:checkKeys"
                .parse()
                .unwrap();
            assert_eq!(refusal(wrong).await, Some(StatusCode::FORBIDDEN));
            assert_eq!(refusal(make(service.server.clone(), SIGNED)).await, Some(StatusCode::SERVICE_UNAVAILABLE));
        });
    });
}

#[test]
#[serial_test::serial]
fn admin_query_by_key_requires_both_actions_before_lookup_and_again_on_resume() {
    temp_env::with_var(rustfs_config::ENV_S3VECTORS_ENABLE, Some("true"), || {
        run_large_stack_test("admin-query-by-key", || async {
            let fixture = Fixture::new().await;
            let bucket = format!("vectors-{}", Uuid::new_v4().simple());
            let region = &fixture.service.region;
            let arn = format!("arn:aws:s3vectors:{region}::bucket/{bucket}/index/{INDEX}");
            let key = "雪 /+%2F";
            fixture
                .execute(Request::CreateVectorBucket(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket, "tags": {"team": "search"}
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            fixture
                .execute(Request::CreateIndex(
                    serde_json::from_value(json!({
                        "vectorBucketName":bucket, "indexName":INDEX, "dimension":2, "dataType":"float32",
                        "distanceMetric":"euclidean", "tags":{"view":"public"},
                        "metadataConfiguration":{"textSearchConfigurations":[{"metadataKey":"title"}]}
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            fixture
                .execute(Request::PutVectors(
                    serde_json::from_value(json!({
                        "indexArn":arn, "vectors":[
                            {"key":key, "data":{"float32":[1.0,2.0]}, "metadata":{"title":"private","group":"source"}},
                            {"key":"near", "data":{"float32":[1.0,3.0]}, "metadata":{"title":"ember","group":"included"}},
                            {"key":"far", "data":{"float32":[9.0,3.0]}, "metadata":{"title":"ember","group":"included"}}
                        ]
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            let query = QueryByKey {
                key: key.into(),
                top_k: 3,
                filter: None,
                text: None,
                return_metadata: false,
            };
            let make = |credentials: &Credentials| {
                admin_vector_read(
                    fixture.service.server.clone(),
                    region,
                    credentials,
                    &bucket,
                    SIGNED,
                    ("QueryVectorsByKey", "queryByKey"),
                )
            };
            let req = make(&fixture.credentials);
            for action in ["s3vectors:GetVectors", "s3vectors:QueryVectors"] {
                let session = issue_real_session(
                    &fixture.app,
                    &fixture.credentials,
                    Some(json!({
                        "Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":action,"Resource":arn}]
                    })),
                )
                .await;
                let limited = make(&session);
                for literal in [key, "missing"] {
                    let attempt = QueryByKey {
                        key: literal.to_owned(),
                        ..query.clone()
                    };
                    assert!(matches!(query_vectors_by_key(&limited,&bucket,INDEX,attempt,1,None).await,
                        Err(QueryByKeyError::Request(error)) if error.status_code() == Some(StatusCode::FORBIDDEN)));
                }
            }
            let wrong = preview(fixture.service.server.clone(), region, &fixture.credentials, &bucket, SIGNED);
            assert!(matches!(query_vectors_by_key(&wrong, &bucket, INDEX, query.clone(), 1, None).await,
                Err(QueryByKeyError::Request(error)) if error.status_code() == Some(StatusCode::FORBIDDEN)));
            let missing = QueryByKey {
                key: "missing".into(),
                ..query.clone()
            };
            assert!(matches!(query_vectors_by_key(&req,&bucket,INDEX,missing,1,None).await,
                Err(QueryByKeyError::Request(error)) if error.status_code() == Some(StatusCode::NOT_FOUND)));

            fixture
                .execute(Request::UpdateMetadataConfiguration(
                    serde_json::from_value(json!({
                        "indexArn":arn, "add":{"textSearchConfigurations":[{"metadataKey":"group"}]}
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            let building = QueryByKey {
                text: Some(TextClause {
                    metadata_key: "group".into(),
                    text: "included".into(),
                }),
                ..query.clone()
            };
            assert!(matches!(query_vectors_by_key(&req, &bucket, INDEX, building, 2, None).await,
                Err(QueryByKeyError::Request(error)) if error.status_code() == Some(StatusCode::BAD_REQUEST)));
            fixture
                .set_statements(json!([{
                    "Effect":"Allow","Action":["s3vectors:GetVectors","s3vectors:QueryVectors"],"Resource":arn,
                    "Condition":{"StringEquals":{"s3vectors:VectorBucketTag/team":"search","aws:ResourceTag/view":"public"}}
                }]))
                .await;
            let first = query_vectors_by_key(&req, &bucket, INDEX, query.clone(), 1, None)
                .await
                .unwrap();
            assert_eq!(
                serde_json::to_value(&first).unwrap(),
                json!({
                    "matches":[{"key":key,"distance":0.0}],"distanceMetric":"euclidean"
                })
            );
            let cursor = first.next.unwrap();
            let change = QueryByKey {
                return_metadata: true,
                ..query.clone()
            };
            assert!(matches!(
                query_vectors_by_key(&req, &bucket, INDEX, change, 2, Some(cursor.clone())).await,
                Err(QueryByKeyError::InvalidPageToken)
            ));
            let mut hybrid = QueryByKey {
                filter: Some(json!({"group":"included"})),
                text: Some(TextClause {
                    metadata_key: "title".into(),
                    text: "ember".into(),
                }),
                return_metadata: true,
                ..query.clone()
            };
            let hybrid_cursor = query_vectors_by_key(&req, &bucket, INDEX, hybrid.clone(), 1, None)
                .await
                .expect("first hybrid page")
                .next
                .expect("second hybrid page");
            let held = fixture.app.vector_numeric_proof_cache().saturate_text_query_budget_for_test();
            let missing = QueryByKey {
                key: "missing".into(),
                ..hybrid.clone()
            };
            // Admission must happen before the source lookup, including when a cursor reruns the search.
            for (attempt, resume) in [(missing, None), (hybrid.clone(), Some(hybrid_cursor.clone()))] {
                assert!(matches!(
                    query_vectors_by_key(&req, &bucket, INDEX, attempt, 1, resume).await,
                    Err(QueryByKeyError::Request(error)) if error.status_code() == Some(StatusCode::SERVICE_UNAVAILABLE)
                ));
            }
            query_vectors_by_key(&req, &bucket, INDEX, query.clone(), 1, None)
                .await
                .expect("vector-only requests use no text capacity");
            drop(held);
            let resumed = query_vectors_by_key(&req, &bucket, INDEX, hybrid.clone(), 1, Some(hybrid_cursor))
                .await
                .expect("same hybrid cursor can resume after capacity returns");
            assert_eq!(resumed.matches.len(), 1);
            assert!(resumed.next.is_none());
            let page = query_vectors_by_key(&req, &bucket, INDEX, hybrid.clone(), 2, None)
                .await
                .unwrap();
            let rows = serde_json::to_value(&page.matches).unwrap();
            assert_eq!(rows.as_array().unwrap().len(), 2);
            for row in rows.as_array().unwrap() {
                assert!(matches!(row["key"].as_str(), Some("near" | "far")));
                assert_eq!(row["metadata"]["group"], "included");
                assert!(row["bm25"].is_number() && row["fused"].is_number() && row["distance"].is_number());
                assert!(row.get("data").is_none());
            }
            hybrid.text.as_mut().unwrap().metadata_key = "unconfigured".into();
            assert!(matches!(query_vectors_by_key(&req,&bucket,INDEX,hybrid,2,None).await,
                Err(QueryByKeyError::Request(error)) if error.status_code() == Some(StatusCode::BAD_REQUEST)));

            fixture
                .set_statements(json!([{"Effect":"Allow","Action":"s3vectors:QueryVectors","Resource":arn}]))
                .await;
            assert!(matches!(query_vectors_by_key(&req,&bucket,INDEX,query,2,Some(cursor)).await,
                Err(QueryByKeyError::Request(error)) if error.status_code() == Some(StatusCode::FORBIDDEN)));
        });
    });
}
