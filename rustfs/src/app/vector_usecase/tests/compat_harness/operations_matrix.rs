// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Full 22-operation S3 Vectors dual-target compatibility suite (`botocore` `d35cf006`, `2025-07-15`).
//!
//! Exercises identical operations, deterministic vectors/text corpus, optional-field omission rules,
//! error status/codes, policies, resource tags, encryption inheritance, text build states,
//! BM25/hybrid RRF ranking & `returnScores` invariance, and independent pagination traversals
//! against `RustFsLocal` and (when env-configured) `AwsLive`, comparing normalized results side-by-side.

use super::cleanup::CreatedResources;
use super::datasets::{DEFERRED_LOGGING_OPERATIONS, PinnedCompatManifest};
use super::dual_target::{CompatTarget, PaginatedTraversal, normalize_wire_response_for_comparison, traverse_paginated_wire};
use super::{SdkServer, cleanup_iam, run_large_stack_test};
use crate::app::vector_usecase::tests::sdk_acceptance;
use crate::vector::protocol::Operation;
use aws_sdk_s3vectors::{
    error::ProvideErrorMetadata as _,
    types::{
        DataType, DistanceMetric, EncryptionConfiguration, IndexMode, MetadataConfigurationDelete, QueryText, SseType,
        TextSearchConfigurationKey, VectorData,
    },
};
use futures_util::FutureExt as _;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
};
use uuid::Uuid;

#[derive(Clone, Debug)]
pub(crate) struct DualComparisonSnapshot {
    pub(crate) normalized_steps: BTreeMap<String, Value>,
    pub(crate) traversals: BTreeMap<String, Vec<String>>,
    pub(crate) executed_operations: BTreeSet<String>,
}

macro_rules! assert_wire_error {
    ($outcome:expr, $expected_status:expr, $expected_code:literal) => {{
        let out = $outcome;
        assert_eq!(
            out.status, $expected_status,
            "expected status {}, got {}: {:?}",
            $expected_status, out.status, out.json
        );
        assert_eq!(
            out.error_code(),
            Some($expected_code),
            "expected error code {}, got {:?}: {:?}",
            $expected_code,
            out.error_code(),
            out.json
        );
    }};
}

macro_rules! assert_sdk_err {
    ($result:expr, $expected_status:literal, $expected_code:literal) => {{
        let err = $result.expect_err("expected SDK error");
        assert_eq!(err.as_service_error().expect("typed service error").code(), Some($expected_code));
        assert_eq!(err.raw_response().expect("raw HTTP response").status().as_u16(), $expected_status);
    }};
}

fn canonicalize_dynamic_names(value: &Value, prefix: &str) -> Value {
    match value {
        Value::String(s) => Value::String(s.replace(prefix, "<RUN_PREFIX>")),
        Value::Array(items) => Value::Array(items.iter().map(|i| canonicalize_dynamic_names(i, prefix)).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(k, v)| (k.replace(prefix, "<RUN_PREFIX>"), canonicalize_dynamic_names(v, prefix)))
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Executes all 22 registered S3 Vectors operations against `target` using a unique `run_prefix`
/// and returns normalized step snapshots + pagination traversals for cross-target comparison.
pub(crate) async fn execute_22_operation_suite(target: &CompatTarget, run_prefix: &str) -> DualComparisonSnapshot {
    target
        .with_resources(async |owned| run_operations(target, run_prefix, owned).await)
        .await
}

async fn run_operations(target: &CompatTarget, run_prefix: &str, owned: &mut CreatedResources) -> DualComparisonSnapshot {
    let mut normalized_steps = BTreeMap::new();
    let mut traversals = BTreeMap::new();
    let mut executed = BTreeSet::new();

    let record_step = |steps: &mut BTreeMap<String, Value>, step_name: &str, _op: &str, body: &Value| {
        let norm = normalize_wire_response_for_comparison(body, true);
        let scrubbed = canonicalize_dynamic_names(&norm, run_prefix);
        steps.insert(step_name.to_owned(), scrubbed);
    };

    let bucket_main = format!("{run_prefix}-main");
    let bucket_sibling = format!("{run_prefix}-sib");

    // 1. CreateVectorBucket (with tags, default encryption omitted) + sibling bucket (tags omitted)
    let created_main = target
        .sdk
        .create_vector_bucket()
        .vector_bucket_name(&bucket_main)
        .tags("env", "compat")
        .tags("team/role", "vector qa")
        .send()
        .await
        .expect("SDK CreateVectorBucket main");
    owned.bucket_created(&bucket_main);
    let bucket_main_arn = created_main.vector_bucket_arn().expect("vectorBucketArn").to_owned();
    target.assert_bucket_arn(&bucket_main_arn, &bucket_main);
    executed.insert("CreateVectorBucket".to_owned());

    // Duplicate CreateVectorBucket -> 409 ConflictException; invalid name -> 400 ValidationException
    assert_sdk_err!(
        target
            .sdk
            .create_vector_bucket()
            .vector_bucket_name(&bucket_main)
            .send()
            .await,
        409,
        "ConflictException"
    );
    assert_sdk_err!(
        target
            .sdk
            .create_vector_bucket()
            .vector_bucket_name("Invalid_Bucket_Name")
            .send()
            .await,
        400,
        "ValidationException"
    );

    let created_sib = target
        .wire
        .call("CreateVectorBucket", json!({ "vectorBucketName": bucket_sibling }))
        .await;
    assert_eq!(created_sib.status, http::StatusCode::OK, "{:?}", created_sib.json);
    owned.bucket_created(&bucket_sibling);
    let bucket_sib_arn = created_sib.json["vectorBucketArn"].as_str().unwrap().to_owned();
    target.assert_bucket_arn(&bucket_sib_arn, &bucket_sibling);
    record_step(&mut normalized_steps, "01_create_sibling_bucket", "CreateVectorBucket", &created_sib.json);

    // 2. GetVectorBucket (by name & ARN; verify defaultIndexMode == ENHANCED & target-expected default encryption)
    let get_bkt_wire = target
        .wire
        .call("GetVectorBucket", json!({ "vectorBucketName": bucket_main }))
        .await;
    assert_eq!(get_bkt_wire.status, http::StatusCode::OK);
    assert_eq!(get_bkt_wire.json["vectorBucket"]["defaultIndexMode"], "ENHANCED");
    target.assert_omitted_encryption_wire(get_bkt_wire.json["vectorBucket"].get("encryptionConfiguration"));
    record_step(&mut normalized_steps, "02_get_vector_bucket", "GetVectorBucket", &get_bkt_wire.json);

    let get_bkt_sdk = target
        .sdk
        .get_vector_bucket()
        .vector_bucket_arn(&bucket_main_arn)
        .send()
        .await
        .expect("SDK GetVectorBucket by ARN");
    assert_eq!(get_bkt_sdk.vector_bucket().unwrap().vector_bucket_name(), bucket_main);
    assert_eq!(get_bkt_sdk.vector_bucket().unwrap().default_index_mode(), Some(&IndexMode::Enhanced));
    assert_sdk_err!(
        target
            .sdk
            .get_vector_bucket()
            .vector_bucket_name(format!("{run_prefix}-missing"))
            .send()
            .await,
        404,
        "NotFoundException"
    );
    executed.insert("GetVectorBucket".to_owned());

    // 3. ListVectorBuckets (independent pagination token traversal with maxResults=1 + prefix)
    let PaginatedTraversal {
        pages: bkt_pages,
        items: bkt_items,
    } = traverse_paginated_wire(
        &target.wire,
        "ListVectorBuckets",
        json!({ "prefix": run_prefix, "maxResults": 1 }),
        "vectorBuckets",
        "vectorBucketName",
    )
    .await;
    assert_eq!(bkt_items.len(), 2);
    assert_eq!(bkt_pages.len(), 2);
    assert!(bkt_pages[0].has_next_token && !bkt_pages[1].has_next_token);
    let listed_bucket_names: Vec<String> = bkt_items
        .iter()
        .map(|b| {
            canonicalize_dynamic_names(&b["vectorBucketName"], run_prefix)
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    traversals.insert("ListVectorBuckets".to_owned(), listed_bucket_names);
    let sdk_bkt_list = target
        .sdk
        .list_vector_buckets()
        .prefix(run_prefix)
        .send()
        .await
        .expect("SDK ListVectorBuckets with omitted maxResults/nextToken");
    assert_eq!(sdk_bkt_list.vector_buckets().len(), 2);
    executed.insert("ListVectorBuckets".to_owned());

    // 4. PutVectorBucketDefaultIndexMode (ENHANCED succeeds; CLASSIC returns 400 ValidationException on RustFS)
    target
        .sdk
        .put_vector_bucket_default_index_mode()
        .vector_bucket_name(&bucket_main)
        .default_index_mode(IndexMode::Enhanced)
        .send()
        .await
        .expect("SDK PutVectorBucketDefaultIndexMode ENHANCED");
    if target.kind.is_rustfs() {
        assert_sdk_err!(
            target
                .sdk
                .put_vector_bucket_default_index_mode()
                .vector_bucket_name(&bucket_main)
                .default_index_mode(IndexMode::Classic)
                .send()
                .await,
            400,
            "ValidationException"
        );
    }
    executed.insert("PutVectorBucketDefaultIndexMode".to_owned());

    // 5-7. GetVectorBucketPolicy (404 before put) -> PutVectorBucketPolicy -> GetVectorBucketPolicy -> DeleteVectorBucketPolicy
    assert_sdk_err!(
        target
            .sdk
            .get_vector_bucket_policy()
            .vector_bucket_name(&bucket_main)
            .send()
            .await,
        404,
        "NotFoundException"
    );
    assert_sdk_err!(
        target
            .sdk
            .put_vector_bucket_policy()
            .vector_bucket_name(&bucket_main)
            .policy("{invalid-json")
            .send()
            .await,
        400,
        "ValidationException"
    );
    let policy_doc = json!({
        "Version": "2012-10-17",
        "Statement": [{
            "Sid": "DenyNonExistentIndexGet",
            "Effect": "Deny",
            "Principal": "*",
            "Action": "s3vectors:GetVectors",
            "Resource": format!("{bucket_main_arn}/index/never.created")
        }]
    })
    .to_string();
    target
        .sdk
        .put_vector_bucket_policy()
        .vector_bucket_name(&bucket_main)
        .policy(&policy_doc)
        .send()
        .await
        .expect("SDK PutVectorBucketPolicy");
    let got_policy = target
        .wire
        .call("GetVectorBucketPolicy", json!({ "vectorBucketArn": bucket_main_arn }))
        .await;
    assert_eq!(got_policy.status, http::StatusCode::OK);
    assert_eq!(
        serde_json::from_str::<Value>(got_policy.json["policy"].as_str().unwrap()).unwrap(),
        serde_json::from_str::<Value>(&policy_doc).unwrap()
    );
    record_step(&mut normalized_steps, "05_get_bucket_policy", "GetVectorBucketPolicy", &got_policy.json);
    target
        .sdk
        .delete_vector_bucket_policy()
        .vector_bucket_name(&bucket_main)
        .send()
        .await
        .expect("SDK DeleteVectorBucketPolicy");
    assert_sdk_err!(
        target
            .sdk
            .get_vector_bucket_policy()
            .vector_bucket_name(&bucket_main)
            .send()
            .await,
        404,
        "NotFoundException"
    );
    executed.insert("PutVectorBucketPolicy".to_owned());
    executed.insert("GetVectorBucketPolicy".to_owned());
    executed.insert("DeleteVectorBucketPolicy".to_owned());

    // 8-10. TagResource / ListTagsForResource / UntagResource on Bucket ARN (both SDK and SigV4 wire)
    let tag_out = target
        .wire
        .call(
            "TagResource",
            json!({
                "resourceArn": bucket_main_arn,
                "tags": { "stage": "dual", "temp+key": "v1" }
            }),
        )
        .await;
    assert_eq!(tag_out.status, http::StatusCode::OK);
    let listed_tags = target
        .sdk
        .list_tags_for_resource()
        .resource_arn(&bucket_main_arn)
        .send()
        .await
        .expect("SDK ListTagsForResource");
    assert_eq!(listed_tags.tags().len(), 4);
    assert_eq!(listed_tags.tags()["team/role"], "vector qa");
    assert_eq!(listed_tags.tags()["temp+key"], "v1");

    let untag_out = target
        .wire
        .call(
            "UntagResource",
            json!({
                "resourceArn": bucket_main_arn,
                "tagKeys": ["temp+key", "team/role"]
            }),
        )
        .await;
    assert_eq!(untag_out.status, http::StatusCode::OK);
    let after_untag = target
        .wire
        .call("ListTagsForResource", json!({ "resourceArn": bucket_main_arn }))
        .await;
    assert_eq!(after_untag.status, http::StatusCode::OK);
    assert_eq!(after_untag.json["tags"], json!({ "env": "compat", "stage": "dual" }));
    record_step(
        &mut normalized_steps,
        "08_bucket_tags_after_untag",
        "ListTagsForResource",
        &after_untag.json,
    );
    executed.insert("TagResource".to_owned());
    executed.insert("ListTagsForResource".to_owned());
    executed.insert("UntagResource".to_owned());

    // 11. CreateIndex:
    //   - `idx.plain`: minimal index omitting metadataConfiguration, encryptionConfiguration, and tags
    //   - `idx.search`: index with nonFilterableMetadataKeys + initial textSearchConfigurations + tags
    //   - `idx.paging`: index for > 100-row QueryVectors & ListVectors independent pagination traversal
    let plain_sdk = target
        .sdk
        .create_index()
        .vector_bucket_name(&bucket_main)
        .index_name("idx.plain")
        .data_type(DataType::Float32)
        .dimension(3)
        .distance_metric(DistanceMetric::Cosine)
        .send()
        .await
        .expect("SDK CreateIndex plain");
    owned.index_created(&bucket_main, "idx.plain");
    let plain_arn = plain_sdk.index_arn().unwrap().to_owned();
    target.assert_index_arn(&plain_arn, &bucket_main, "idx.plain");

    let search_wire = target
        .wire
        .call(
            "CreateIndex",
            json!({
                "vectorBucketArn": bucket_main_arn,
                "indexName": "idx.search",
                "dataType": "float32",
                "dimension": 2,
                "distanceMetric": "euclidean",
                "metadataConfiguration": {
                    "nonFilterableMetadataKeys": ["raw_note"],
                    "textSearchConfigurations": [
                        { "metadataKey": "title" }
                    ]
                },
                "tags": { "kind": "hybrid" }
            }),
        )
        .await;
    assert_eq!(search_wire.status, http::StatusCode::OK, "{:?}", search_wire.json);
    owned.index_created(&bucket_main, "idx.search");
    let search_arn = search_wire.json["indexArn"].as_str().unwrap().to_owned();
    target.assert_index_arn(&search_arn, &bucket_main, "idx.search");

    let paging_sdk = target
        .sdk
        .create_index()
        .vector_bucket_name(&bucket_main)
        .index_name("idx.paging")
        .data_type(DataType::Float32)
        .dimension(2)
        .distance_metric(DistanceMetric::Euclidean)
        .send()
        .await
        .expect("SDK CreateIndex paging");
    owned.index_created(&bucket_main, "idx.paging");
    let paging_arn = paging_sdk.index_arn().unwrap().to_owned();
    assert_sdk_err!(
        target
            .sdk
            .create_index()
            .vector_bucket_name(&bucket_main)
            .index_name("idx.plain")
            .data_type(DataType::Float32)
            .dimension(3)
            .distance_metric(DistanceMetric::Cosine)
            .send()
            .await,
        409,
        "ConflictException"
    );
    executed.insert("CreateIndex".to_owned());

    // 12. GetIndex (verify metadataConfiguration omission on idx.plain vs textSearchConfigurations on idx.search)
    let plain_info = target.wire.call("GetIndex", json!({ "indexArn": plain_arn })).await;
    assert_eq!(plain_info.status, http::StatusCode::OK);
    assert!(
        plain_info.json["index"].get("metadataConfiguration").is_none(),
        "metadataConfiguration must be omitted when empty: {:?}",
        plain_info.json
    );
    assert_eq!(plain_info.json["index"]["indexMode"], "ENHANCED");
    target.assert_omitted_encryption_wire(plain_info.json["index"].get("encryptionConfiguration"));
    record_step(&mut normalized_steps, "12_get_plain_index", "GetIndex", &plain_info.json);

    let search_info = target
        .wire
        .call("GetIndex", json!({ "vectorBucketName": bucket_main, "indexName": "idx.search" }))
        .await;
    assert_eq!(search_info.status, http::StatusCode::OK);
    assert_eq!(
        search_info.json["index"]["metadataConfiguration"]["textSearchConfigurations"],
        json!([{ "metadataKey": "title", "status": "ACTIVE" }])
    );
    record_step(&mut normalized_steps, "12_get_search_index", "GetIndex", &search_info.json);
    executed.insert("GetIndex".to_owned());

    // Tag operations on Index ARN as well
    target
        .sdk
        .tag_resource()
        .resource_arn(&search_arn)
        .tags("owner", "pr09")
        .send()
        .await
        .expect("SDK TagResource on index");
    assert_eq!(
        target
            .sdk
            .list_tags_for_resource()
            .resource_arn(&search_arn)
            .send()
            .await
            .unwrap()
            .tags()["owner"],
        "pr09"
    );
    target
        .sdk
        .untag_resource()
        .resource_arn(&search_arn)
        .tag_keys("owner")
        .send()
        .await
        .expect("SDK UntagResource on index");

    // 13. ListIndexes (independent pagination traversal with maxResults=2 and prefix="idx.")
    let PaginatedTraversal {
        pages: idx_pages,
        items: idx_items,
    } = traverse_paginated_wire(
        &target.wire,
        "ListIndexes",
        json!({ "vectorBucketName": bucket_main, "prefix": "idx.", "maxResults": 2 }),
        "indexes",
        "indexName",
    )
    .await;
    assert_eq!(idx_pages.len(), 2);
    assert_eq!(idx_items.len(), 3);
    let listed_index_names: Vec<String> = idx_items
        .iter()
        .map(|item| item["indexName"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(listed_index_names, vec!["idx.paging", "idx.plain", "idx.search"]);
    traversals.insert("ListIndexes".to_owned(), listed_index_names);
    executed.insert("ListIndexes".to_owned());

    // 14. UpdateIndexMode (ENHANCED -> 200 OK; CLASSIC -> 400 ValidationException on RustFS)
    target
        .sdk
        .update_index_mode()
        .index_arn(&search_arn)
        .index_mode(IndexMode::Enhanced)
        .send()
        .await
        .expect("SDK UpdateIndexMode ENHANCED");
    if target.kind.is_rustfs() {
        assert_sdk_err!(
            target
                .sdk
                .update_index_mode()
                .index_arn(&search_arn)
                .index_mode(IndexMode::Classic)
                .send()
                .await,
            400,
            "ValidationException"
        );
    }
    executed.insert("UpdateIndexMode".to_owned());

    // 15. PutVectors (including record omitting metadata, filterable + non-filterable + text fields, and validation errors)
    let put_out = target
        .wire
        .call(
            "PutVectors",
            json!({
                "indexArn": search_arn,
                "vectors": [
                    {
                        "key": "doc-z-near",
                        "data": { "float32": [0.0, 0.0] },
                        "metadata": { "group": "keep", "title": "quartz", "body": "silent stone", "raw_note": "n1" }
                    },
                    {
                        "key": "doc-hybrid",
                        "data": { "float32": [1.0, 0.0] },
                        "metadata": { "group": "keep", "title": "aurora", "body": "aurora Borealis running", "raw_note": "n2" }
                    },
                    {
                        "key": "doc-a-text",
                        "data": { "float32": [25.0, 0.0] },
                        "metadata": { "group": "keep", "title": "aurora aurora", "body": ["running", "fast"], "raw_note": "n3" }
                    },
                    {
                        "key": "doc-bare",
                        "data": { "float32": [50.0, 0.0] }
                    }
                ]
            }),
        )
        .await;
    assert_eq!(put_out.status, http::StatusCode::OK);
    assert_wire_error!(
        target
            .wire
            .call(
                "PutVectors",
                json!({
                    "indexArn": search_arn,
                    "vectors": [{ "key": "bad-dim", "data": { "float32": [1.0, 2.0, 3.0] } }]
                }),
            )
            .await,
        http::StatusCode::BAD_REQUEST,
        "ValidationException"
    );
    executed.insert("PutVectors".to_owned());

    // 16. GetVectors (verify returnData / returnMetadata omission vs true, and missing-key omission)
    let get_omitted = target
        .wire
        .call(
            "GetVectors",
            json!({ "indexArn": search_arn, "keys": ["doc-hybrid", "doc-bare", "doc-nonexistent"] }),
        )
        .await;
    assert_eq!(get_omitted.status, http::StatusCode::OK);
    let omitted_vecs = get_omitted.json["vectors"].as_array().unwrap();
    assert_eq!(omitted_vecs.len(), 2);
    assert!(
        omitted_vecs
            .iter()
            .all(|v| v.get("data").is_none() && v.get("metadata").is_none()),
        "omitted returnData/returnMetadata must omit data & metadata fields: {:?}",
        omitted_vecs
    );

    let get_full = target
        .wire
        .call(
            "GetVectors",
            json!({
                "indexArn": search_arn,
                "keys": ["doc-hybrid", "doc-bare"],
                "returnData": true,
                "returnMetadata": true
            }),
        )
        .await;
    assert_eq!(get_full.status, http::StatusCode::OK);
    let full_vecs = get_full.json["vectors"].as_array().unwrap();
    let bare_vec = full_vecs.iter().find(|v| v["key"] == "doc-bare").unwrap();
    assert_eq!(bare_vec["data"]["float32"], json!([50.0, 0.0]));
    assert!(bare_vec.get("metadata").is_none(), "vector stored without metadata must omit metadata");
    let hybrid_vec = full_vecs.iter().find(|v| v["key"] == "doc-hybrid").unwrap();
    assert_eq!(hybrid_vec["metadata"]["raw_note"], "n2");
    executed.insert("GetVectors".to_owned());

    // 17. UpdateMetadataConfiguration (BUILDING -> ConflictException / ValidationException -> ACTIVE -> Delete preserves metadata)
    let add_body_search = target
        .wire
        .call(
            "UpdateMetadataConfiguration",
            json!({
                "indexArn": search_arn,
                "add": {
                    "textSearchConfigurations": [
                        { "metadataKey": "body", "language": "en" }
                    ]
                }
            }),
        )
        .await;
    assert_eq!(add_body_search.status, http::StatusCode::OK, "{:?}", add_body_search.json);
    target.assert_index_arn(add_body_search.json["indexArn"].as_str().unwrap(), &bucket_main, "idx.search");
    record_step(
        &mut normalized_steps,
        "17_update_metadata_add",
        "UpdateMetadataConfiguration",
        &add_body_search.json,
    );

    if target.kind.is_rustfs() {
        // Before driving the local text build worker, `body` must be in BUILDING state!
        let during_build = target.wire.call("GetIndex", json!({ "indexArn": search_arn })).await;
        let configs = during_build.json["index"]["metadataConfiguration"]["textSearchConfigurations"]
            .as_array()
            .unwrap();
        let body_cfg = configs.iter().find(|c| c["metadataKey"] == "body").unwrap();
        assert_eq!(body_cfg["status"], "BUILDING");
        // Concurrent UpdateMetadataConfiguration while BUILDING -> 409 ConflictException
        assert_wire_error!(
            target
                .wire
                .call(
                    "UpdateMetadataConfiguration",
                    json!({
                        "indexArn": search_arn,
                        "delete": { "textSearchConfigurations": [{ "metadataKey": "title" }] }
                    }),
                )
                .await,
            http::StatusCode::CONFLICT,
            "ConflictException"
        );
        // Querying BUILDING field `body` -> 400 ValidationException, while ACTIVE `title` still serves 200 OK!
        assert_wire_error!(
            target
                .wire
                .call(
                    "QueryVectors",
                    json!({
                        "indexArn": search_arn,
                        "topK": 3,
                        "queryTexts": [{ "metadataKey": "body", "text": "running" }]
                    }),
                )
                .await,
            http::StatusCode::BAD_REQUEST,
            "ValidationException"
        );
        let active_title_query = target
            .wire
            .call(
                "QueryVectors",
                json!({
                    "indexArn": search_arn,
                    "topK": 3,
                    "queryTexts": [{ "metadataKey": "title", "text": "aurora" }]
                }),
            )
            .await;
        assert_eq!(active_title_query.status, http::StatusCode::OK);
    }

    target.drive_text_build_to_active(&search_arn).await;
    executed.insert("UpdateMetadataConfiguration".to_owned());

    // 18. QueryVectors: vector-only, BM25 text-only, hybrid RRF, returnScores invariance, CLASSIC rejection, and >100-row pagination
    if target.kind.is_rustfs() {
        assert_wire_error!(
            target
                .wire
                .call(
                    "QueryVectors",
                    json!({
                        "indexArn": search_arn,
                        "topK": 2,
                        "queryVector": { "float32": [0.0, 0.0] },
                        "queryMode": "CLASSIC"
                    }),
                )
                .await,
            http::StatusCode::BAD_REQUEST,
            "ValidationException"
        );
    }

    let text_with_scores = target
        .wire
        .call(
            "QueryVectors",
            json!({
                "indexArn": search_arn,
                "topK": 3,
                "queryTexts": [
                    { "metadataKey": "title", "text": "AURORA" },
                    { "metadataKey": "body", "text": "run" }
                ],
                "filter": { "group": "keep" },
                "returnScores": true,
                "returnMetadata": true
            }),
        )
        .await;
    assert_eq!(text_with_scores.status, http::StatusCode::OK, "{:?}", text_with_scores.json);
    let text_keys_scored: Vec<&str> = text_with_scores.json["vectors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["key"].as_str().unwrap())
        .collect();
    assert_eq!(text_keys_scored, vec!["doc-a-text", "doc-hybrid"]);
    assert!(text_with_scores.json["vectors"][0]["scores"]["bm25Scores"].is_array());
    record_step(&mut normalized_steps, "18_query_text_scored", "QueryVectors", &text_with_scores.json);

    // Toggling returnScores (omitted & false) preserves exact ranking order and omits `scores` field
    for omitted in [true, false] {
        let mut req = json!({
            "indexArn": search_arn,
            "topK": 3,
            "queryTexts": [
                { "metadataKey": "title", "text": "AURORA" },
                { "metadataKey": "body", "text": "run" }
            ],
            "filter": { "group": "keep" }
        });
        if !omitted {
            req["returnScores"] = json!(false);
        }
        let unscored = target.wire.call("QueryVectors", req).await;
        assert_eq!(unscored.status, http::StatusCode::OK);
        let unscored_keys: Vec<&str> = unscored.json["vectors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["key"].as_str().unwrap())
            .collect();
        assert_eq!(unscored_keys, text_keys_scored, "returnScores toggle must not alter ranking");
        assert!(
            unscored.json["vectors"]
                .as_array()
                .unwrap()
                .iter()
                .all(|v| v.get("scores").is_none()),
            "scores must be omitted when returnScores is omitted/false"
        );
    }

    // Hybrid query (queryVector + queryTexts) -> RRF fused ranking
    let hybrid_scored = target
        .wire
        .call(
            "QueryVectors",
            json!({
                "indexArn": search_arn,
                "topK": 2,
                "queryVector": { "float32": [0.0, 0.0] },
                "queryTexts": [{ "metadataKey": "title", "text": "aurora" }],
                "filter": { "group": "keep" },
                "returnDistance": true,
                "returnScores": true
            }),
        )
        .await;
    assert_eq!(hybrid_scored.status, http::StatusCode::OK);
    let hybrid_keys: Vec<&str> = hybrid_scored.json["vectors"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["key"].as_str().unwrap())
        .collect();
    assert_eq!(hybrid_keys, vec!["doc-hybrid", "doc-a-text"]);
    assert!(hybrid_scored.json["vectors"][0]["scores"]["fused"].as_f64().unwrap() > 0.0);
    record_step(&mut normalized_steps, "18_query_hybrid_scored", "QueryVectors", &hybrid_scored.json);

    // Also verify typed aws-sdk-s3vectors deserialization of hybrid `QueryVectors` (`query_texts` + `return_scores`)
    // and typed `UpdateMetadataConfiguration` (`MetadataConfigurationDelete`).
    let sdk_hybrid = target
        .sdk
        .query_vectors()
        .index_arn(&search_arn)
        .top_k(2)
        .query_vector(VectorData::Float32(vec![0.0, 0.0]))
        .query_texts(QueryText::builder().metadata_key("title").text("aurora").build().unwrap())
        .return_distance(true)
        .return_scores(true)
        .send()
        .await
        .expect("SDK hybrid QueryVectors with return_scores");
    assert_eq!(sdk_hybrid.vectors()[0].key(), "doc-hybrid");
    assert!(sdk_hybrid.vectors()[0].scores().unwrap().fused().unwrap() > 0.0);

    // Delete textSearchConfiguration for `body` via typed SDK and verify original metadata on `doc-hybrid` is retained!
    let sdk_deleted_cfg = target
        .sdk
        .update_metadata_configuration()
        .index_arn(&search_arn)
        .delete(
            MetadataConfigurationDelete::builder()
                .text_search_configurations(TextSearchConfigurationKey::builder().metadata_key("body").build().unwrap())
                .build(),
        )
        .send()
        .await
        .expect("SDK UpdateMetadataConfiguration delete");
    target.assert_index_arn(sdk_deleted_cfg.index_arn().unwrap(), &bucket_main, "idx.search");
    let retained_meta = target
        .wire
        .call(
            "GetVectors",
            json!({ "indexArn": search_arn, "keys": ["doc-hybrid"], "returnMetadata": true }),
        )
        .await;
    assert_eq!(retained_meta.json["vectors"][0]["metadata"]["body"], "aurora Borealis running");

    // Populate 115 deterministic rows in `idx.paging` and compare independent token traversals for ListVectors & QueryVectors
    let paging_vectors: Vec<Value> = (0..115_u16)
        .map(|i| {
            json!({
                "key": format!("p-{i:03}"),
                "data": { "float32": [f32::from(i), 1.0] },
                "metadata": { "bucket": if i % 2 == 0 { "even" } else { "odd" } }
            })
        })
        .collect();
    let put_paging = target
        .wire
        .call("PutVectors", json!({ "indexArn": paging_arn, "vectors": paging_vectors }))
        .await;
    assert_eq!(put_paging.status, http::StatusCode::OK);

    // 19. ListVectors independent pagination traversal (maxResults=40 -> 3 pages: 40, 40, 35)
    let list_trav = traverse_paginated_wire(
        &target.wire,
        "ListVectors",
        json!({ "indexArn": paging_arn, "maxResults": 40 }),
        "vectors",
        "key",
    )
    .await;
    assert_eq!(list_trav.items.len(), 115);
    assert_eq!(list_trav.pages.len(), 3);
    let mut sorted_listed_keys: Vec<String> = list_trav
        .items
        .iter()
        .map(|v| v["key"].as_str().unwrap().to_owned())
        .collect();
    sorted_listed_keys.sort();
    traversals.insert("ListVectors".to_owned(), sorted_listed_keys);
    executed.insert("ListVectors".to_owned());

    // QueryVectors independent pagination traversal (topK=115 -> 2 pages: 100, 15)
    let query_trav = traverse_paginated_wire(
        &target.wire,
        "QueryVectors",
        json!({
            "indexArn": paging_arn,
            "topK": 115,
            "queryVector": { "float32": [0.0, 1.0] },
            "returnDistance": true
        }),
        "vectors",
        "key",
    )
    .await;
    assert_eq!(query_trav.items.len(), 115);
    assert_eq!(query_trav.pages.len(), 2);
    assert_eq!(query_trav.pages[0].item_count, 100);
    assert_eq!(query_trav.pages[1].item_count, 15);
    let queried_keys: Vec<String> = query_trav
        .items
        .iter()
        .map(|v| v["key"].as_str().unwrap().to_owned())
        .collect();
    let expected_ranked: Vec<String> = (0..115_u16).map(|i| format!("p-{i:03}")).collect();
    assert_eq!(queried_keys, expected_ranked);
    traversals.insert("QueryVectors".to_owned(), queried_keys);
    executed.insert("QueryVectors".to_owned());

    // 20. DeleteVectors (delete existing + absent key idempotently)
    target
        .sdk
        .delete_vectors()
        .index_arn(&search_arn)
        .keys("doc-z-near")
        .keys("doc-bare")
        .keys("doc-never-existed")
        .send()
        .await
        .expect("SDK DeleteVectors");
    let remaining = target.sdk.list_vectors().index_arn(&search_arn).send().await.unwrap();
    let remaining_keys: BTreeSet<&str> = remaining.vectors().iter().map(|v| v.key()).collect();
    assert_eq!(remaining_keys, BTreeSet::from(["doc-hybrid", "doc-a-text"]));
    executed.insert("DeleteVectors".to_owned());

    // 21 & 22. DeleteVectorBucket refuses non-empty bucket with 409 ConflictException -> DeleteIndex -> DeleteVectorBucket 200 OK
    assert_sdk_err!(
        target
            .sdk
            .delete_vector_bucket()
            .vector_bucket_name(&bucket_main)
            .send()
            .await,
        409,
        "ConflictException"
    );
    for (name, arn) in [
        ("idx.plain", &plain_arn),
        ("idx.search", &search_arn),
        ("idx.paging", &paging_arn),
    ] {
        target
            .sdk
            .delete_index()
            .index_arn(arn)
            .send()
            .await
            .expect("SDK DeleteIndex");
        owned.index_deleted(&bucket_main, name);
        assert_sdk_err!(target.sdk.get_index().index_arn(arn).send().await, 404, "NotFoundException");
    }
    executed.insert("DeleteIndex".to_owned());

    // Empty bucket (`bucket_sibling`) deletes immediately with 200 OK -> subsequent GetVectorBucket returns 404.
    target
        .sdk
        .delete_vector_bucket()
        .vector_bucket_name(&bucket_sibling)
        .send()
        .await
        .expect("SDK DeleteVectorBucket on empty sibling bucket");
    owned.bucket_deleted(&bucket_sibling);
    assert_sdk_err!(
        target
            .sdk
            .get_vector_bucket()
            .vector_bucket_name(&bucket_sibling)
            .send()
            .await,
        404,
        "NotFoundException"
    );
    target.delete_empty_bucket(&bucket_main).await;
    owned.bucket_deleted(&bucket_main);
    assert_sdk_err!(
        target.sdk.get_vector_bucket().vector_bucket_name(&bucket_main).send().await,
        404,
        "NotFoundException"
    );

    if target.kind.is_rustfs() {
        let replacement = target
            .sdk
            .create_vector_bucket()
            .vector_bucket_name(&bucket_main)
            .send()
            .await
            .expect("reuse the name immediately after deleting the last index and bucket");
        owned.bucket_created(&bucket_main);
        assert_eq!(replacement.vector_bucket_arn(), Some(bucket_main_arn.as_str()));
        let tags = target
            .sdk
            .list_tags_for_resource()
            .resource_arn(&bucket_main_arn)
            .send()
            .await
            .expect("list tags on the replacement bucket");
        assert!(tags.tags().is_empty(), "the replacement inherited the original bucket's tags");
    }
    executed.insert("DeleteVectorBucket".to_owned());

    assert_eq!(
        executed.len(),
        Operation::ALL.len(),
        "every one of the 22 registered S3 Vectors operations must be exercised"
    );

    DualComparisonSnapshot {
        normalized_steps,
        traversals,
        executed_operations: executed,
    }
}

#[test]
#[serial_test::serial]
fn vector_compat_22_operations_dual_target_suite_and_deferred_ops_contract() {
    run_large_stack_test("vector-compat-22-ops-dual", || async {
        // Verify pinned manifest matches Operation::ALL (22 active + 2 deferred = 24 botocore d35cf006 ops).
        let manifest = PinnedCompatManifest::current();
        assert_eq!(manifest.active_operations.len(), 22);
        assert_eq!(manifest.deferred_operations.len(), 2);
        for op in Operation::ALL {
            assert!(manifest.active_operations.contains(&op.name().to_owned()));
        }

        let local_a = CompatTarget::new_rustfs_local().await;
        let local_b = CompatTarget::new_rustfs_local().await;
        let result = AssertUnwindSafe(async {
            // Verify the 2 deferred logging operations do NOT dispatch as active S3 Vectors routes on RustFS:
            // signing with `s3vectors` reaches VectorDispatch, which refuses unmodeled paths rather than routing to S3.
            for deferred in DEFERRED_LOGGING_OPERATIONS {
                let probe = local_a
                    .wire
                    .call(deferred, json!({ "vectorBucketName": "probe-bucket" }))
                    .await;
                assert_ne!(
                    probe.status,
                    http::StatusCode::OK,
                    "deferred operation {deferred} must not succeed as an active route"
                );
            }

            let prefix_a = format!("compat22a-{}", &Uuid::new_v4().simple().to_string()[..10]);
            let snap_a = execute_22_operation_suite(&local_a, &prefix_a).await;

            // If live AWS is configured, compare RustFsLocal directly against AwsLive;
            // otherwise, compare two independent targets (`local_a` vs `local_b`) with independent tokens & prefixes
            // so the dual-target normalizer and traversal comparator are continuously verified in offline CI!
            if let Some(aws_target) = CompatTarget::from_live_aws_env() {
                let prefix_aws = format!("compat22aws-{}", &Uuid::new_v4().simple().to_string()[..10]);
                let snap_aws = execute_22_operation_suite(&aws_target, &prefix_aws).await;
                assert_eq!(snap_a.executed_operations, snap_aws.executed_operations);
                assert_eq!(snap_a.traversals, snap_aws.traversals);
                assert_eq!(snap_a.normalized_steps, snap_aws.normalized_steps);
                aws_target.shutdown().await;
            } else {
                let prefix_b = format!("compat22b-{}", &Uuid::new_v4().simple().to_string()[..10]);
                let snap_b = execute_22_operation_suite(&local_b, &prefix_b).await;
                assert_eq!(snap_a.executed_operations, snap_b.executed_operations);
                assert_eq!(snap_a.traversals, snap_b.traversals);
                assert_eq!(snap_a.normalized_steps, snap_b.normalized_steps);
            }
        })
        .catch_unwind()
        .await;
        local_a.shutdown().await;
        local_b.shutdown().await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_compat_python_drivers_against_local_endpoint() {
    run_large_stack_test("vector-compat-python-cli-runner", || async {
        let target = CompatTarget::new_rustfs_local().await;
        let result = AssertUnwindSafe(async {
            let local = target.local.as_ref().expect("local RustFS target");
            let endpoint = local.server.endpoint_url.clone();
            let region = target.region.clone();
            let access_key = local.fixture.credentials.access_key.clone();
            let secret_key = local.fixture.credentials.secret_key.clone();
            let script = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .parent()
                .expect("workspace root")
                .join("scripts/test/s3vectors_dual_compat.py");
            assert!(script.is_file(), "missing Python compat runner at {}", script.display());

            let has_boto3 = std::process::Command::new("python3")
                .args([
                    "-c",
                    "import boto3\nraise SystemExit('s3vectors' not in boto3.Session().get_available_services())",
                ])
                .output()
                .is_ok_and(|out| out.status.success());
            let has_aws_cli = std::process::Command::new("aws")
                .arg("--version")
                .output()
                .is_ok_and(|out| out.status.success());
            let mut drivers = vec!["sigv4"];
            if has_boto3 {
                drivers.push("boto3");
            }
            if has_aws_cli {
                drivers.push("aws-cli");
            }

            for driver in drivers {
                let script_path = script.clone();
                let ep = endpoint.clone();
                let reg = region.clone();
                let ak = access_key.clone();
                let sk = secret_key.clone();
                let drv = driver.to_owned();
                let output = tokio::task::spawn_blocking(move || {
                    std::process::Command::new("python3")
                        .arg(&script_path)
                        .args([
                            "--target",
                            "rustfs",
                            "--driver",
                            &drv,
                            "--rustfs-endpoint",
                            &ep,
                            "--rustfs-region",
                            &reg,
                            "--rustfs-access-key",
                            &ak,
                            "--rustfs-secret-key",
                            &sk,
                            "--list-vectors-profile",
                            "1mib",
                        ])
                        .output()
                        .expect("spawn python3 s3vectors_dual_compat.py")
                })
                .await
                .unwrap();
                assert!(
                    output.status.success(),
                    "python3 s3vectors_dual_compat.py --driver {driver} failed:\nstdout={}\nstderr={}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                let parsed: Value = serde_json::from_slice(&output.stdout).expect("valid JSON report from Python runner");
                assert_eq!(parsed["targets"]["rustfs"]["driver"]["driver"], driver);
                assert_eq!(
                    parsed["targets"]["rustfs"]["suite"]["executed_operations"]
                        .as_array()
                        .unwrap()
                        .len(),
                    22
                );
                assert_eq!(parsed["targets"]["rustfs"]["list_vectors_samples"].as_array().unwrap().len(), 5);
            }
        })
        .catch_unwind()
        .await;
        target.shutdown().await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_compat_encryption_inheritance_matrix_across_unencrypted_aes256_and_kms() {
    run_large_stack_test("vector-compat-encryption-inheritance", || async {
        let prefix = format!("enc-inherit-{}", &Uuid::new_v4().simple().to_string()[..10]);

        // Part A: Unencrypted inheritance + explicit aws:kms override + aws:kms bucket inheritance.
        let kms_fixture = sdk_acceptance::encryption::EncryptionFixture::new(false).await;
        let server = SdkServer::new(&kms_fixture.request).await;
        let client = &server.client;
        let result = AssertUnwindSafe(async {
            let kms_cfg = EncryptionConfiguration::builder()
                .sse_type(SseType::AwsKms)
                .kms_key_arn(&kms_fixture.key_arn)
                .build();

            let b_plain = format!("{prefix}-plain");
            client
                .create_vector_bucket()
                .vector_bucket_name(&b_plain)
                .send()
                .await
                .unwrap();
            assert!(
                client
                    .get_vector_bucket()
                    .vector_bucket_name(&b_plain)
                    .send()
                    .await
                    .unwrap()
                    .vector_bucket()
                    .unwrap()
                    .encryption_configuration()
                    .is_none()
            );
            let idx_inherit_none = client
                .create_index()
                .vector_bucket_name(&b_plain)
                .index_name("inherit.none")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();
            assert!(
                client
                    .get_index()
                    .index_arn(idx_inherit_none.index_arn().unwrap())
                    .send()
                    .await
                    .unwrap()
                    .index()
                    .unwrap()
                    .encryption_configuration()
                    .is_none()
            );
            let idx_override_kms = client
                .create_index()
                .vector_bucket_name(&b_plain)
                .index_name("override.kms")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .encryption_configuration(kms_cfg.clone())
                .send()
                .await
                .unwrap();
            assert_eq!(
                client
                    .get_index()
                    .index_arn(idx_override_kms.index_arn().unwrap())
                    .send()
                    .await
                    .unwrap()
                    .index()
                    .unwrap()
                    .encryption_configuration(),
                Some(&kms_cfg)
            );

            let b_kms = format!("{prefix}-kms");
            client
                .create_vector_bucket()
                .vector_bucket_name(&b_kms)
                .encryption_configuration(kms_cfg.clone())
                .send()
                .await
                .unwrap();
            let idx_inherit_kms = client
                .create_index()
                .vector_bucket_name(&b_kms)
                .index_name("inherit.kms")
                .data_type(DataType::Float32)
                .dimension(2)
                .distance_metric(DistanceMetric::Euclidean)
                .send()
                .await
                .unwrap();
            assert_eq!(
                client
                    .get_index()
                    .index_arn(idx_inherit_kms.index_arn().unwrap())
                    .send()
                    .await
                    .unwrap()
                    .index()
                    .unwrap()
                    .encryption_configuration(),
                Some(&kms_cfg)
            );

            for arn in [
                idx_inherit_none.index_arn().unwrap(),
                idx_override_kms.index_arn().unwrap(),
                idx_inherit_kms.index_arn().unwrap(),
            ] {
                client.delete_index().index_arn(arn).send().await.unwrap();
            }
        })
        .catch_unwind()
        .await;
        server.finish().await;
        cleanup_iam(&kms_fixture.request).await;
        kms_fixture.manager.stop().await.unwrap();
        drop(kms_fixture);
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }

        // Part B: AES256 bucket inheritance (`EncryptionFixture::new(true)` configures ambient `"default"` SSE-S3 key).
        let aes_fixture = sdk_acceptance::encryption::EncryptionFixture::new(true).await;
        let aes_server = SdkServer::new(&aes_fixture.request).await;
        let aes_wire = aes_server.wire_client(&aes_fixture.request.credentials);
        let aes_client = &aes_server.client;
        let result_aes = AssertUnwindSafe(async {
            let aes_cfg = EncryptionConfiguration::builder().sse_type(SseType::Aes256).build();
            let b_aes = format!("{prefix}-aes");
            aes_client
                .create_vector_bucket()
                .vector_bucket_name(&b_aes)
                .encryption_configuration(aes_cfg)
                .send()
                .await
                .unwrap();
            let idx_inherit_aes = aes_wire
                .call(
                    "CreateIndex",
                    json!({
                        "vectorBucketName": b_aes,
                        "indexName": "inherit.aes",
                        "dataType": "float32",
                        "dimension": 2,
                        "distanceMetric": "cosine"
                    }),
                )
                .await;
            assert_eq!(idx_inherit_aes.status, http::StatusCode::OK);
            let got_aes = aes_wire
                .call("GetIndex", json!({ "indexArn": idx_inherit_aes.json["indexArn"] }))
                .await;
            assert_eq!(got_aes.json["index"]["encryptionConfiguration"], json!({ "sseType": "AES256" }));
            aes_client
                .delete_index()
                .index_arn(idx_inherit_aes.json["indexArn"].as_str().unwrap())
                .send()
                .await
                .unwrap();
        })
        .catch_unwind()
        .await;
        aes_server.finish().await;
        cleanup_iam(&aes_fixture.request).await;
        aes_fixture.manager.stop().await.unwrap();
        drop(aes_fixture);
        if let Err(panic) = result_aes {
            std::panic::resume_unwind(panic);
        }
    });
}
