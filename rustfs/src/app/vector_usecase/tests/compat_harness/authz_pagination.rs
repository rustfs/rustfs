// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Authorization matrix (query-only vs query+read, list-only vs list+read), mid-pagination
//! permission revocation, and continuation-token parameter change / tampering compatibility tests.

use super::dual_target::CompatTarget;
use super::{Fixture, SdkServer, cleanup_iam, restore_permissions, run_large_stack_test};
use crate::app::vector_access_tests::issue_real_session;
use aws_sdk_s3vectors::{
    error::ProvideErrorMetadata as _,
    types::{DataType, DistanceMetric, VectorData},
};
use futures_util::FutureExt as _;
use serde_json::{Value, json};
use std::panic::AssertUnwindSafe;
use uuid::Uuid;

macro_rules! assert_sdk_refused {
    ($result:expr, $status:literal, $code:literal) => {{
        let err = $result.expect_err("SDK call must fail");
        assert_eq!(err.as_service_error().expect("service error").code(), Some($code));
        assert_eq!(err.raw_response().expect("HTTP response").status().as_u16(), $status);
    }};
}

macro_rules! assert_wire_refused {
    ($outcome:expr, $status:expr, $code:literal) => {{
        let out = $outcome;
        assert_eq!(out.status, $status, "unexpected status: {:?}", out.json);
        assert_eq!(out.error_code(), Some($code), "unexpected error code: {:?}", out.json);
    }};
}

#[test]
#[serial_test::serial]
fn vector_compat_authz_query_only_vs_read_and_mid_pagination_revocation() {
    run_large_stack_test("vector-compat-authz-revocation", || async {
        let fixture = Fixture::new().await;
        let server = SdkServer::new(&fixture).await;
        let admin_sdk = &server.client;
        let admin_wire = server.wire_client(&fixture.credentials);
        let iam = fixture.app.iam().handle();
        let mut temp_sessions = Vec::new();

        let prefix = format!("authz-pr09-{}", &Uuid::new_v4().simple().to_string()[..10]);
        let bucket_a = format!("{prefix}-a");
        let bucket_b = format!("{prefix}-b");

        let result = AssertUnwindSafe(async {
            let bkt_a = admin_sdk
                .create_vector_bucket()
                .vector_bucket_name(&bucket_a)
                .send()
                .await
                .unwrap();
            let bucket_a_arn = bkt_a.vector_bucket_arn().unwrap().to_owned();
            admin_sdk
                .create_vector_bucket()
                .vector_bucket_name(&bucket_b)
                .send()
                .await
                .unwrap();

            let created_idx = admin_wire
                .call(
                    "CreateIndex",
                    json!({
                        "vectorBucketName": bucket_a,
                        "indexName": "idx.main",
                        "dataType": "float32",
                        "dimension": 2,
                        "distanceMetric": "euclidean",
                        "metadataConfiguration": {
                            "nonFilterableMetadataKeys": ["secret_blob"],
                            "textSearchConfigurations": [{ "metadataKey": "title" }]
                        }
                    }),
                )
                .await;
            assert_eq!(created_idx.status, http::StatusCode::OK);
            let index_arn = created_idx.json["indexArn"].as_str().unwrap().to_owned();

            admin_sdk
                .create_index()
                .vector_bucket_name(&bucket_a)
                .index_name("idx.second")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();

            // Insert 110 vectors so both QueryVectors (>100) and ListVectors paginate cleanly.
            let rows: Vec<Value> = (0..110_u16)
                .map(|i| {
                    json!({
                        "key": format!("k-{i:03}"),
                        "data": { "float32": [f32::from(i), 0.0] },
                        "metadata": {
                            "group": if i % 2 == 0 { "even" } else { "odd" },
                            "title": "nebula",
                            "secret_blob": format!("payload-{i:03}")
                        }
                    })
                })
                .collect();
            let put = admin_wire
                .call("PutVectors", json!({ "indexArn": index_arn, "vectors": rows }))
                .await;
            assert_eq!(put.status, http::StatusCode::OK);

            // -----------------------------------------------------------------
            // Part 1: Query-only STS session (`s3vectors:QueryVectors` WITHOUT `GetVectors`)
            // -----------------------------------------------------------------
            let query_only_creds = issue_real_session(
                &fixture.app,
                &fixture.credentials,
                Some(json!({
                    "Version": "2012-10-17",
                    "Statement": [
                        { "Effect": "Allow", "Action": ["s3vectors:QueryVectors"], "Resource": index_arn },
                        { "Effect": "Deny", "Action": "s3:*", "Resource": "*" }
                    ]
                })),
            )
            .await;
            temp_sessions.push(query_only_creds.access_key.clone());
            let qo_sdk = server.client_as(&query_only_creds);
            let qo_wire = server.wire_client(&query_only_creds);

            // Multi-page vector-only query with returnMetadata omitted & false succeeds (200 OK)!
            let qo_p1 = qo_sdk
                .query_vectors()
                .index_arn(&index_arn)
                .top_k(110)
                .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                .return_distance(true)
                .send()
                .await
                .expect("query-only vector query page 1");
            assert_eq!(qo_p1.vectors().len(), 100);
            assert!(
                qo_p1
                    .vectors()
                    .iter()
                    .all(|v| v.metadata().is_none() && v.distance().is_some())
            );
            let qo_tok = qo_p1.next_token().expect("query-only continuation token");
            let qo_p2 = qo_sdk
                .query_vectors()
                .index_arn(&index_arn)
                .top_k(110)
                .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                .return_distance(true)
                .next_token(qo_tok)
                .send()
                .await
                .expect("query-only vector query page 2");
            assert_eq!(qo_p2.vectors().len(), 10);
            assert!(qo_p2.next_token().is_none());

            // Requesting returnMetadata=true, filter, or queryTexts without GetVectors -> 403 AccessDeniedException!
            assert_sdk_refused!(
                qo_sdk
                    .query_vectors()
                    .index_arn(&index_arn)
                    .top_k(5)
                    .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                    .return_metadata(true)
                    .send()
                    .await,
                403,
                "AccessDeniedException"
            );
            assert_wire_refused!(
                qo_wire
                    .call(
                        "QueryVectors",
                        json!({
                            "indexArn": index_arn,
                            "topK": 5,
                            "queryVector": { "float32": [0.0, 0.0] },
                            "filter": { "group": "even" }
                        }),
                    )
                    .await,
                http::StatusCode::FORBIDDEN,
                "AccessDeniedException"
            );
            for hybrid_vec in [None, Some(json!({ "float32": [0.0, 0.0] }))] {
                let mut req = json!({
                    "indexArn": index_arn,
                    "topK": 5,
                    "queryTexts": [{ "metadataKey": "title", "text": "nebula" }]
                });
                if let Some(v) = hybrid_vec {
                    req["queryVector"] = v;
                }
                assert_wire_refused!(
                    qo_wire.call("QueryVectors", req).await,
                    http::StatusCode::FORBIDDEN,
                    "AccessDeniedException"
                );
            }

            // -----------------------------------------------------------------
            // Part 2: List-only STS session (`s3vectors:ListVectors` WITHOUT `GetVectors`)
            // -----------------------------------------------------------------
            let list_only_creds = issue_real_session(
                &fixture.app,
                &fixture.credentials,
                Some(json!({
                    "Version": "2012-10-17",
                    "Statement": [
                        { "Effect": "Allow", "Action": ["s3vectors:ListVectors"], "Resource": index_arn },
                        { "Effect": "Deny", "Action": "s3:*", "Resource": "*" }
                    ]
                })),
            )
            .await;
            temp_sessions.push(list_only_creds.access_key.clone());
            let lo_sdk = server.client_as(&list_only_creds);

            let lo_p1 = lo_sdk
                .list_vectors()
                .index_arn(&index_arn)
                .max_results(60)
                .send()
                .await
                .expect("list-only key listing page 1");
            assert_eq!(lo_p1.vectors().len(), 60);
            assert!(lo_p1.vectors().iter().all(|v| v.data().is_none() && v.metadata().is_none()));
            let lo_p2 = lo_sdk
                .list_vectors()
                .index_arn(&index_arn)
                .max_results(60)
                .next_token(lo_p1.next_token().unwrap())
                .send()
                .await
                .expect("list-only key listing page 2");
            assert_eq!(lo_p2.vectors().len(), 50);
            assert!(lo_p2.next_token().is_none());

            for (rd, rm) in [(true, false), (false, true), (true, true)] {
                assert_sdk_refused!(
                    lo_sdk
                        .list_vectors()
                        .index_arn(&index_arn)
                        .return_data(rd)
                        .return_metadata(rm)
                        .send()
                        .await,
                    403,
                    "AccessDeniedException"
                );
            }

            // -----------------------------------------------------------------
            // Part 3: Query + Read STS session (`QueryVectors` + `ListVectors` + `GetVectors`)
            // -----------------------------------------------------------------
            let query_read_creds = issue_real_session(
                &fixture.app,
                &fixture.credentials,
                Some(json!({
                    "Version": "2012-10-17",
                    "Statement": [
                        {
                            "Effect": "Allow",
                            "Action": ["s3vectors:QueryVectors", "s3vectors:ListVectors", "s3vectors:GetVectors"],
                            "Resource": index_arn
                        },
                        { "Effect": "Deny", "Action": "s3:*", "Resource": "*" }
                    ]
                })),
            )
            .await;
            temp_sessions.push(query_read_creds.access_key.clone());
            let qr_wire = server.wire_client(&query_read_creds);
            let qr_hybrid = qr_wire
                .call(
                    "QueryVectors",
                    json!({
                        "indexArn": index_arn,
                        "topK": 5,
                        "queryVector": { "float32": [0.0, 0.0] },
                        "queryTexts": [{ "metadataKey": "title", "text": "nebula" }],
                        "filter": { "group": "even" },
                        "returnMetadata": true,
                        "returnDistance": true,
                        "returnScores": true
                    }),
                )
                .await;
            assert_eq!(qr_hybrid.status, http::StatusCode::OK);
            assert_eq!(qr_hybrid.json["vectors"].as_array().unwrap().len(), 5);

            // -----------------------------------------------------------------
            // Part 4: Mid-Pagination Permission Revocation across ALL 4 Paginated Operations
            // -----------------------------------------------------------------
            // Issue page-1 tokens for all 4 paginated operations under full permissions.
            let q_page1 = admin_sdk
                .query_vectors()
                .index_arn(&index_arn)
                .top_k(110)
                .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                .return_metadata(true)
                .send()
                .await
                .unwrap();
            let q_tok = q_page1.next_token().unwrap().to_owned();

            let lv_page1 = admin_sdk
                .list_vectors()
                .index_arn(&index_arn)
                .max_results(25)
                .return_data(true)
                .return_metadata(true)
                .send()
                .await
                .unwrap();
            let lv_tok = lv_page1.next_token().unwrap().to_owned();

            let li_page1 = admin_sdk
                .list_indexes()
                .vector_bucket_name(&bucket_a)
                .max_results(1)
                .send()
                .await
                .unwrap();
            let li_tok = li_page1.next_token().unwrap().to_owned();

            let lb_page1 = admin_sdk
                .list_vector_buckets()
                .prefix(&prefix)
                .max_results(1)
                .send()
                .await
                .unwrap();
            let lb_tok = lb_page1.next_token().unwrap().to_owned();

            // 4a. Revoke ONLY supplementary `s3vectors:GetVectors` before Page 2 ->
            //     QueryVectors(returnMetadata=true) and ListVectors(returnData=true, returnMetadata=true) MUST fail 403!
            fixture
                .set_statements(json!([
                    { "Effect": "Allow", "Action": "s3vectors:*", "Resource": "*" },
                    { "Effect": "Deny", "Action": "s3vectors:GetVectors", "Resource": "*" },
                    { "Effect": "Deny", "Action": "s3:*", "Resource": "*" }
                ]))
                .await;
            assert_sdk_refused!(
                admin_sdk
                    .query_vectors()
                    .index_arn(&index_arn)
                    .top_k(110)
                    .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                    .return_metadata(true)
                    .next_token(&q_tok)
                    .send()
                    .await,
                403,
                "AccessDeniedException"
            );
            assert_sdk_refused!(
                admin_sdk
                    .list_vectors()
                    .index_arn(&index_arn)
                    .max_results(25)
                    .return_data(true)
                    .return_metadata(true)
                    .next_token(&lv_tok)
                    .send()
                    .await,
                403,
                "AccessDeniedException"
            );

            // 4b. Revoke primary actions before Page 2 -> each continuation fails 403!
            fixture
                .set_statements(json!([
                    { "Effect": "Allow", "Action": "s3vectors:GetVectors", "Resource": "*" },
                    { "Effect": "Deny", "Action": "s3:*", "Resource": "*" }
                ]))
                .await;
            assert_sdk_refused!(
                admin_sdk
                    .query_vectors()
                    .index_arn(&index_arn)
                    .top_k(110)
                    .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                    .return_metadata(true)
                    .next_token(&q_tok)
                    .send()
                    .await,
                403,
                "AccessDeniedException"
            );
            assert_sdk_refused!(
                admin_sdk
                    .list_vectors()
                    .index_arn(&index_arn)
                    .max_results(25)
                    .return_data(true)
                    .return_metadata(true)
                    .next_token(&lv_tok)
                    .send()
                    .await,
                403,
                "AccessDeniedException"
            );
            assert_sdk_refused!(
                admin_sdk
                    .list_indexes()
                    .vector_bucket_name(&bucket_a)
                    .max_results(1)
                    .next_token(&li_tok)
                    .send()
                    .await,
                403,
                "AccessDeniedException"
            );
            assert_sdk_refused!(
                admin_sdk
                    .list_vector_buckets()
                    .prefix(&prefix)
                    .max_results(1)
                    .next_token(&lb_tok)
                    .send()
                    .await,
                403,
                "AccessDeniedException"
            );

            // 4c. Restore IAM permissions, attach Bucket Policy Deny on QueryVectors -> Page 2 still denied 403!
            restore_permissions(&fixture).await;
            let deny_bkt_policy = json!({
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Deny",
                    "Principal": "*",
                    "Action": "s3vectors:QueryVectors",
                    "Resource": index_arn
                }]
            })
            .to_string();
            admin_sdk
                .put_vector_bucket_policy()
                .vector_bucket_arn(&bucket_a_arn)
                .policy(&deny_bkt_policy)
                .send()
                .await
                .unwrap();
            assert_sdk_refused!(
                admin_sdk
                    .query_vectors()
                    .index_arn(&index_arn)
                    .top_k(110)
                    .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                    .return_metadata(true)
                    .next_token(&q_tok)
                    .send()
                    .await,
                403,
                "AccessDeniedException"
            );
            admin_sdk
                .delete_vector_bucket_policy()
                .vector_bucket_arn(&bucket_a_arn)
                .send()
                .await
                .unwrap();

            // 4d. After permissions are restored, all 4 continuation tokens resume cleanly from their exact page-2 offsets!
            let q_page2 = admin_sdk
                .query_vectors()
                .index_arn(&index_arn)
                .top_k(110)
                .query_vector(VectorData::Float32(vec![0.0, 0.0]))
                .return_metadata(true)
                .next_token(&q_tok)
                .send()
                .await
                .expect("QueryVectors resumes after permission restoration");
            assert_eq!(q_page2.vectors().len(), 10);
            assert!(q_page2.next_token().is_none());

            let lv_page2 = admin_sdk
                .list_vectors()
                .index_arn(&index_arn)
                .max_results(100)
                .return_data(true)
                .return_metadata(true)
                .next_token(&lv_tok)
                .send()
                .await
                .expect("ListVectors resumes with increased maxResults after permission restoration");
            assert_eq!(lv_page2.vectors().len(), 85);
            assert!(lv_page2.next_token().is_none());

            let li_page2 = admin_sdk
                .list_indexes()
                .vector_bucket_name(&bucket_a)
                .max_results(10)
                .next_token(&li_tok)
                .send()
                .await
                .expect("ListIndexes resumes after permission restoration");
            assert_eq!(li_page2.indexes().len(), 1);
            assert!(li_page2.next_token().is_none());

            let lb_page2 = admin_sdk
                .list_vector_buckets()
                .prefix(&prefix)
                .max_results(10)
                .next_token(&lb_tok)
                .send()
                .await
                .expect("ListVectorBuckets resumes after permission restoration");
            assert_eq!(lb_page2.vector_buckets().len(), 1);
            assert!(lb_page2.next_token().is_none());

            // Cleanup (bucket_b had zero indexes so DeleteVectorBucket returns 200 OK; bucket_a retired indexes).
            for idx_name in ["idx.main", "idx.second"] {
                admin_sdk
                    .delete_index()
                    .vector_bucket_name(&bucket_a)
                    .index_name(idx_name)
                    .send()
                    .await
                    .unwrap();
            }
            admin_sdk
                .delete_vector_bucket()
                .vector_bucket_name(&bucket_b)
                .send()
                .await
                .unwrap();
        })
        .catch_unwind()
        .await;

        server.finish().await;
        for sess in temp_sessions {
            iam.delete_temp_account(&sess, false).await.unwrap();
        }
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_compat_pagination_token_parameter_changes_and_tampering_matrix() {
    run_large_stack_test("vector-compat-token-parameter-matrix", || async {
        let target = CompatTarget::new_rustfs_local().await;
        let prefix = format!("tokmat-{}", &Uuid::new_v4().simple().to_string()[..10]);
        let bucket_1 = format!("{prefix}-b1");
        let bucket_2 = format!("{prefix}-b2");

        let result = AssertUnwindSafe(async {
            let b1 = target
                .sdk
                .create_vector_bucket()
                .vector_bucket_name(&bucket_1)
                .send()
                .await
                .unwrap();
            let b1_arn = b1.vector_bucket_arn().unwrap().to_owned();
            target
                .sdk
                .create_vector_bucket()
                .vector_bucket_name(&bucket_2)
                .send()
                .await
                .unwrap();

            let idx1 = target
                .wire
                .call(
                    "CreateIndex",
                    json!({
                        "vectorBucketName": bucket_1,
                        "indexName": "idx.alpha",
                        "dataType": "float32",
                        "dimension": 2,
                        "distanceMetric": "euclidean",
                        "metadataConfiguration": {
                            "textSearchConfigurations": [{ "metadataKey": "title" }]
                        }
                    }),
                )
                .await;
            let idx1_arn = idx1.json["indexArn"].as_str().unwrap().to_owned();

            let idx2 = target
                .sdk
                .create_index()
                .vector_bucket_name(&bucket_1)
                .index_name("idx.beta")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();
            let idx2_arn = idx2.index_arn().unwrap().to_owned();

            let records: Vec<Value> = (0..108_u16)
                .map(|i| {
                    json!({
                        "key": format!("item-{i:03}"),
                        "data": { "float32": [f32::from(i), 1.0] },
                        "metadata": { "group": "g1", "title": "comet" }
                    })
                })
                .collect();
            let put = target
                .wire
                .call("PutVectors", json!({ "indexArn": idx1_arn, "vectors": records }))
                .await;
            assert_eq!(put.status, http::StatusCode::OK);

            // Optional secondary caller (STS session on local RustFS) for cross-principal token binding checks.
            let mut extra_session = None;
            let other_caller_sdk = if let Some(local) = &target.local {
                let sess = issue_real_session(
                    &local.fixture.app,
                    &local.fixture.credentials,
                    Some(json!({
                        "Version": "2012-10-17",
                        "Statement": [{ "Effect": "Allow", "Action": "s3vectors:*", "Resource": "*" }]
                    })),
                )
                .await;
                extra_session = Some(sess.access_key.clone());
                Some(local.server.client_as(&sess))
            } else {
                None
            };

            // -----------------------------------------------------------------
            // 1. ListVectorBuckets: maxResults change ALLOWED; prefix mismatch / cross-caller REJECTED (400)
            // -----------------------------------------------------------------
            let lb_p1 = target
                .sdk
                .list_vector_buckets()
                .prefix(&prefix)
                .max_results(1)
                .send()
                .await
                .unwrap();
            let lb_tok = lb_p1.next_token().unwrap().to_owned();

            // Prefix changed / omitted -> 400 ValidationException
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vector_buckets()
                    .prefix(format!("{prefix}-b"))
                    .max_results(1)
                    .next_token(&lb_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vector_buckets()
                    .max_results(1)
                    .next_token(&lb_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            if let Some(other_sdk) = &other_caller_sdk {
                assert_sdk_refused!(
                    other_sdk
                        .list_vector_buckets()
                        .prefix(&prefix)
                        .max_results(1)
                        .next_token(&lb_tok)
                        .send()
                        .await,
                    400,
                    "ValidationException"
                );
            }
            // Changing maxResults (1 -> 20) with original prefix -> ALLOWED (200 OK)!
            let lb_p2 = target
                .sdk
                .list_vector_buckets()
                .prefix(&prefix)
                .max_results(20)
                .next_token(&lb_tok)
                .send()
                .await
                .expect("ListVectorBuckets allows maxResults change on continuation");
            assert_eq!(lb_p2.vector_buckets().len(), 1);
            assert!(lb_p2.next_token().is_none());

            // -----------------------------------------------------------------
            // 2. ListIndexes: maxResults & name/ARN selector switch ALLOWED; prefix / cross-bucket / cross-caller REJECTED (400)
            // -----------------------------------------------------------------
            let li_p1 = target
                .sdk
                .list_indexes()
                .vector_bucket_name(&bucket_1)
                .prefix("idx.")
                .max_results(1)
                .send()
                .await
                .unwrap();
            let li_tok = li_p1.next_token().unwrap().to_owned();

            // Prefix changed / omitted -> 400 ValidationException
            assert_sdk_refused!(
                target
                    .sdk
                    .list_indexes()
                    .vector_bucket_name(&bucket_1)
                    .prefix("idx.b")
                    .next_token(&li_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            assert_sdk_refused!(
                target
                    .sdk
                    .list_indexes()
                    .vector_bucket_name(&bucket_1)
                    .next_token(&li_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            // Cross-bucket replay -> 400 ValidationException
            assert_sdk_refused!(
                target
                    .sdk
                    .list_indexes()
                    .vector_bucket_name(&bucket_2)
                    .prefix("idx.")
                    .next_token(&li_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            if let Some(other_sdk) = &other_caller_sdk {
                assert_sdk_refused!(
                    other_sdk
                        .list_indexes()
                        .vector_bucket_name(&bucket_1)
                        .prefix("idx.")
                        .next_token(&li_tok)
                        .send()
                        .await,
                    400,
                    "ValidationException"
                );
            }
            // Switching from vectorBucketName to vectorBucketArn + changing maxResults (1 -> 10) -> ALLOWED (200 OK)!
            let li_p2 = target
                .sdk
                .list_indexes()
                .vector_bucket_arn(&b1_arn)
                .prefix("idx.")
                .max_results(10)
                .next_token(&li_tok)
                .send()
                .await
                .expect("ListIndexes allows maxResults change & ARN selector for same bucket");
            assert_eq!(li_p2.indexes().len(), 1);
            assert_eq!(li_p2.indexes()[0].index_name(), "idx.beta");

            // -----------------------------------------------------------------
            // 3. ListVectors: maxResults & name/ARN selector switch ALLOWED;
            //    segmentCount / segmentIndex / returnData / returnMetadata / cross-index / tampered token REJECTED (400)
            // -----------------------------------------------------------------
            let lv_p1 = target
                .sdk
                .list_vectors()
                .vector_bucket_name(&bucket_1)
                .index_name("idx.alpha")
                .segment_count(2)
                .segment_index(0)
                .return_data(true)
                .return_metadata(false)
                .max_results(10)
                .send()
                .await
                .unwrap();
            let lv_tok = lv_p1.next_token().unwrap().to_owned();

            // Segment mismatches
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vectors()
                    .index_arn(&idx1_arn)
                    .segment_count(4)
                    .segment_index(0)
                    .return_data(true)
                    .return_metadata(false)
                    .next_token(&lv_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vectors()
                    .index_arn(&idx1_arn)
                    .segment_count(2)
                    .segment_index(1)
                    .return_data(true)
                    .return_metadata(false)
                    .next_token(&lv_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vectors()
                    .index_arn(&idx1_arn)
                    .return_data(true)
                    .return_metadata(false)
                    .next_token(&lv_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            // Projection mismatches
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vectors()
                    .index_arn(&idx1_arn)
                    .segment_count(2)
                    .segment_index(0)
                    .return_data(false)
                    .return_metadata(false)
                    .next_token(&lv_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vectors()
                    .index_arn(&idx1_arn)
                    .segment_count(2)
                    .segment_index(0)
                    .return_data(true)
                    .return_metadata(true)
                    .next_token(&lv_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            // Cross-index, cross-operation, cross-caller, and signature tampering
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vectors()
                    .index_arn(&idx2_arn)
                    .segment_count(2)
                    .segment_index(0)
                    .return_data(true)
                    .return_metadata(false)
                    .next_token(&lv_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            assert_sdk_refused!(
                target
                    .sdk
                    .query_vectors()
                    .index_arn(&idx1_arn)
                    .top_k(108)
                    .query_vector(VectorData::Float32(vec![0.0, 1.0]))
                    .next_token(&lv_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            let mut tampered_tok = lv_tok.clone();
            let tail = if tampered_tok.ends_with('A') { 'B' } else { 'A' };
            tampered_tok.pop();
            tampered_tok.push(tail);
            assert_sdk_refused!(
                target
                    .sdk
                    .list_vectors()
                    .index_arn(&idx1_arn)
                    .segment_count(2)
                    .segment_index(0)
                    .return_data(true)
                    .return_metadata(false)
                    .next_token(&tampered_tok)
                    .send()
                    .await,
                400,
                "ValidationException"
            );
            if let Some(other_sdk) = &other_caller_sdk {
                assert_sdk_refused!(
                    other_sdk
                        .list_vectors()
                        .index_arn(&idx1_arn)
                        .segment_count(2)
                        .segment_index(0)
                        .return_data(true)
                        .return_metadata(false)
                        .next_token(&lv_tok)
                        .send()
                        .await,
                    400,
                    "ValidationException"
                );
            }

            // Switching selector to indexArn + changing maxResults (10 -> 200) -> ALLOWED (200 OK)!
            let lv_p2 = target
                .sdk
                .list_vectors()
                .index_arn(&idx1_arn)
                .segment_count(2)
                .segment_index(0)
                .return_data(true)
                .return_metadata(false)
                .max_results(200)
                .next_token(&lv_tok)
                .send()
                .await
                .expect("ListVectors allows maxResults change and indexArn selector switch");
            assert_eq!(lv_p1.vectors().len() + lv_p2.vectors().len(), 54);
            assert!(lv_p2.next_token().is_none());

            // -----------------------------------------------------------------
            // 4. QueryVectors: selector switch ALLOWED; topK / queryVector / filter / queryTexts / projections REJECTED (400)
            // -----------------------------------------------------------------
            let q_base = json!({
                "vectorBucketName": bucket_1,
                "indexName": "idx.alpha",
                "topK": 108,
                "queryVector": { "float32": [0.0, 1.0] },
                "queryTexts": [{ "metadataKey": "title", "text": "comet" }],
                "filter": { "group": "g1" },
                "returnMetadata": true,
                "returnDistance": true,
                "returnScores": true
            });
            let q_p1 = target.wire.call("QueryVectors", q_base.clone()).await;
            assert_eq!(q_p1.status, http::StatusCode::OK);
            let q_tok = q_p1.json["nextToken"].as_str().unwrap().to_owned();

            for (field, mutated) in [
                ("topK", json!(107)),
                ("queryVector", json!({ "float32": [1.0, 1.0] })),
                ("queryTexts", json!([{ "metadataKey": "title", "text": "other" }])),
                ("filter", json!({ "group": "other" })),
                ("returnMetadata", json!(false)),
                ("returnDistance", json!(false)),
                ("returnScores", json!(false)),
            ] {
                let mut bad = q_base.clone();
                bad["nextToken"] = Value::String(q_tok.clone());
                bad[field] = mutated;
                assert_wire_refused!(
                    target.wire.call("QueryVectors", bad).await,
                    http::StatusCode::BAD_REQUEST,
                    "ValidationException"
                );
            }
            // Cross-operation replay (QueryVectors token sent to ListVectors) -> 400 ValidationException
            assert_sdk_refused!(
                target.sdk.list_vectors().index_arn(&idx1_arn).next_token(&q_tok).send().await,
                400,
                "ValidationException"
            );

            // Switching from (vectorBucketName, indexName) to indexArn with identical query parameters -> ALLOWED (200 OK)!
            let mut q_p2_req = q_base;
            q_p2_req.as_object_mut().unwrap().remove("vectorBucketName");
            q_p2_req.as_object_mut().unwrap().remove("indexName");
            q_p2_req["indexArn"] = Value::String(idx1_arn.clone());
            q_p2_req["nextToken"] = Value::String(q_tok);
            let q_p2 = target.wire.call("QueryVectors", q_p2_req).await;
            assert_eq!(q_p2.status, http::StatusCode::OK);
            assert_eq!(q_p2.json["vectors"].as_array().unwrap().len(), 8);
            assert!(q_p2.json.get("nextToken").is_none());

            // Cleanup
            if let (Some(local), Some(sess)) = (&target.local, extra_session) {
                local
                    .fixture
                    .app
                    .iam()
                    .handle()
                    .delete_temp_account(&sess, false)
                    .await
                    .unwrap();
            }
            for arn in [&idx1_arn, &idx2_arn] {
                target.sdk.delete_index().index_arn(arn).send().await.unwrap();
            }
            target
                .sdk
                .delete_vector_bucket()
                .vector_bucket_name(&bucket_2)
                .send()
                .await
                .unwrap();
            target.cleanup_retired_index_bucket(&bucket_1).await;
        })
        .catch_unwind()
        .await;

        target.shutdown().await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }

        // When live AWS + secondary query-only credentials are supplied, verify live AWS query-only enforcement too.
        if let Some(aws_target) = CompatTarget::from_live_aws_env() {
            let _optional_kms = aws_target.live_kms_key_arn();
            if let Some(qo_wire) = aws_target.live_query_only_wire() {
                aws_target
                    .with_resources(async |owned| {
                        let aws_bkt = format!("aws-qo-{}", &Uuid::new_v4().simple().to_string()[..10]);
                        let created_bkt = aws_target
                            .wire
                            .call("CreateVectorBucket", json!({ "vectorBucketName": aws_bkt }))
                            .await;
                        assert_eq!(created_bkt.status, http::StatusCode::OK);
                        owned.bucket_created(&aws_bkt);
                        let created_idx = aws_target
                            .wire
                            .call(
                                "CreateIndex",
                                json!({
                                    "vectorBucketName": aws_bkt,
                                    "indexName": "idx.qo",
                                    "dataType": "float32",
                                    "dimension": 2,
                                    "distanceMetric": "euclidean"
                                }),
                            )
                            .await;
                        assert_eq!(created_idx.status, http::StatusCode::OK);
                        owned.index_created(&aws_bkt, "idx.qo");
                        let aws_idx_arn = created_idx.json["indexArn"].as_str().unwrap().to_owned();
                        let put = aws_target
                            .wire
                            .call(
                                "PutVectors",
                                json!({
                                    "indexArn": aws_idx_arn,
                                    "vectors": [{ "key": "v1", "data": { "float32": [1.0, 0.0] }, "metadata": { "g": "a" } }]
                                }),
                            )
                            .await;
                        assert_eq!(put.status, http::StatusCode::OK);
                        let ok_qo = qo_wire
                            .call(
                                "QueryVectors",
                                json!({ "indexArn": aws_idx_arn, "topK": 1, "queryVector": { "float32": [1.0, 0.0] } }),
                            )
                            .await;
                        assert_eq!(ok_qo.status, http::StatusCode::OK);
                        assert_wire_refused!(
                            qo_wire
                                .call(
                                    "QueryVectors",
                                    json!({
                                        "indexArn": aws_idx_arn,
                                        "topK": 1,
                                        "queryVector": { "float32": [1.0, 0.0] },
                                        "returnMetadata": true
                                    }),
                                )
                                .await,
                            http::StatusCode::FORBIDDEN,
                            "AccessDeniedException"
                        );
                    })
                    .await;
            }
            aws_target.shutdown().await;
        }
    });
}
