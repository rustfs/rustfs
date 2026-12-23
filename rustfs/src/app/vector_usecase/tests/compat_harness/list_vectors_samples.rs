// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Deterministic `ListVectors` large-metadata pagination boundary generator, collector,
//! and structured evidence report for PR 10 (`rustfs/backlog#3557` lines 151-170).

use super::cleanup::CreatedResources;
use super::datasets::{
    DEFAULT_COMPAT_SEED, GeneratedVectorRecord, PinnedCompatManifest, generate_exact_serialized_size_record,
    generate_large_metadata_record,
};
use super::dual_target::{CompatTarget, TargetKind};
use super::run_large_stack_test;
use futures_util::FutureExt as _;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    panic::AssertUnwindSafe,
};
use uuid::Uuid;

pub(crate) const ONE_MIB_BYTES: usize = 1024 * 1024; // 1,048,576 B (current RustFS response JSON threshold)
pub(crate) const SIXTY_MB_DECIMAL_BYTES: usize = 60_000_000;
pub(crate) const SIXTY_MIB_BINARY_BYTES: usize = 60 * 1024 * 1024; // 62,914,560 B
pub(crate) const NON_FILTERABLE_BLOB_KEY: &str = "blob";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ListVectorsRequestSpec {
    pub(crate) max_results: Option<i32>,
    pub(crate) return_data: Option<bool>,
    pub(crate) return_metadata: Option<bool>,
    pub(crate) segment_count: Option<i32>,
    pub(crate) segment_index: Option<i32>,
}

impl ListVectorsRequestSpec {
    pub(crate) fn effective_return_data(self) -> bool {
        self.return_data.unwrap_or(false)
    }

    pub(crate) fn effective_return_metadata(self) -> bool {
        self.return_metadata.unwrap_or(false)
    }

    pub(crate) fn to_wire_json(self, index_arn: &str, next_token: Option<&str>) -> Value {
        let mut body = serde_json::Map::new();
        body.insert("indexArn".to_owned(), Value::String(index_arn.to_owned()));
        if let Some(max) = self.max_results {
            body.insert("maxResults".to_owned(), json!(max));
        }
        if let Some(rd) = self.return_data {
            body.insert("returnData".to_owned(), json!(rd));
        }
        if let Some(rm) = self.return_metadata {
            body.insert("returnMetadata".to_owned(), json!(rm));
        }
        if let Some(sc) = self.segment_count {
            body.insert("segmentCount".to_owned(), json!(sc));
        }
        if let Some(si) = self.segment_index {
            body.insert("segmentIndex".to_owned(), json!(si));
        }
        if let Some(tok) = next_token {
            body.insert("nextToken".to_owned(), Value::String(tok.to_owned()));
        }
        Value::Object(body)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ListVectorsPageSample {
    pub(crate) page_index: usize,
    pub(crate) requested_max_results: Option<i32>,
    pub(crate) item_count: usize,
    pub(crate) first_key: Option<String>,
    pub(crate) last_key: Option<String>,
    /// Sum of serialized `ListOutputVector` JSON bytes on this page.
    pub(crate) serialized_vectors_json_bytes: usize,
    /// Exact HTTP response body bytes on the wire (`{"vectors":[...],"nextToken":...}`).
    pub(crate) wire_response_body_bytes: usize,
    /// Sum of full stored logical bytes (`key + float32_data + full_metadata_json`) for returned keys.
    pub(crate) raw_logical_dataset_bytes: usize,
    /// Sum of raw column bytes for ONLY the projected columns (`key` + optional `data` + optional `metadata`).
    pub(crate) projected_raw_column_bytes: usize,
    pub(crate) has_next_token: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ListVectorsRunSample {
    pub(crate) case_id: String,
    pub(crate) dataset_id: String,
    pub(crate) request: ListVectorsRequestSpec,
    pub(crate) total_pages: usize,
    pub(crate) total_items: usize,
    pub(crate) unique_keys: usize,
    pub(crate) pages: Vec<ListVectorsPageSample>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SegmentedSweepSample {
    pub(crate) case_id: String,
    pub(crate) dataset_id: String,
    pub(crate) segment_count: i32,
    pub(crate) return_data: Option<bool>,
    pub(crate) return_metadata: Option<bool>,
    pub(crate) max_results: Option<i32>,
    pub(crate) segments: Vec<ListVectorsRunSample>,
    pub(crate) pairwise_disjoint: bool,
    pub(crate) union_matches_full_dataset: bool,
    pub(crate) total_unique_keys: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SixtyMbBoundaryCaseSpec {
    pub(crate) case_id: String,
    pub(crate) description: String,
    pub(crate) dimension: usize,
    pub(crate) record_count: usize,
    pub(crate) non_filterable_blob_bytes: usize,
    pub(crate) total_raw_logical_bytes: usize,
    pub(crate) request: ListVectorsRequestSpec,
    pub(crate) discriminating_question: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BehaviorClassification {
    pub(crate) local_verified: Vec<String>,
    pub(crate) aws_spec_documented: Vec<String>,
    pub(crate) pending_aws_live_confirmation_for_pr10: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ListVectorsBoundaryReport {
    pub(crate) manifest: PinnedCompatManifest,
    pub(crate) target: TargetKind,
    pub(crate) projection_matrix: Vec<ListVectorsRunSample>,
    pub(crate) single_byte_boundaries: Vec<ListVectorsRunSample>,
    pub(crate) max_results_and_dynamic: Vec<ListVectorsRunSample>,
    pub(crate) segmented_sweeps: Vec<SegmentedSweepSample>,
    pub(crate) pr10_sixty_mb_boundary_specs: Vec<SixtyMbBoundaryCaseSpec>,
    pub(crate) findings: BehaviorClassification,
}

async fn put_records_in_batches(target: &CompatTarget, index_arn: &str, records: &[GeneratedVectorRecord]) {
    // Keep each PutVectors batch well under the 20 MiB request body ceiling and 500-vector batch limit.
    let mut batch = Vec::new();
    let mut batch_bytes = 0_usize;
    for record in records {
        let wire = record.to_wire_json();
        let approx = serde_json::to_vec(&wire).unwrap().len();
        if !batch.is_empty() && (batch.len() >= 100 || batch_bytes + approx > 12 * 1024 * 1024) {
            let outcome = target
                .wire
                .call("PutVectors", json!({ "indexArn": index_arn, "vectors": batch }))
                .await;
            assert_eq!(outcome.status, http::StatusCode::OK, "PutVectors batch failed: {:?}", outcome.json);
            batch = Vec::new();
            batch_bytes = 0;
        }
        batch.push(wire);
        batch_bytes += approx;
    }
    if !batch.is_empty() {
        let outcome = target
            .wire
            .call("PutVectors", json!({ "indexArn": index_arn, "vectors": batch }))
            .await;
        assert_eq!(outcome.status, http::StatusCode::OK, "PutVectors final batch failed: {:?}", outcome.json);
    }
}

/// Executes a `ListVectors` traversal via BOTH `SigV4WireClient` and `aws_sdk_s3vectors::Client`,
/// asserting identical page splits, keys, and field presence, and returns full byte-level metrics.
pub(crate) async fn collect_list_vectors_sample(
    target: &CompatTarget,
    index_arn: &str,
    case_id: &str,
    dataset_id: &str,
    records_by_key: &BTreeMap<String, GeneratedVectorRecord>,
    spec: ListVectorsRequestSpec,
    dynamic_max_results_schedule: Option<&[i32]>,
) -> ListVectorsRunSample {
    let mut pages = Vec::new();
    let mut seen_keys = Vec::new();
    let mut wire_token: Option<String> = None;
    let mut sdk_token: Option<String> = None;
    let mut page_index = 0_usize;

    loop {
        let effective_spec = if let Some(schedule) = dynamic_max_results_schedule {
            let scheduled = schedule.get(page_index).copied().or(spec.max_results);
            ListVectorsRequestSpec {
                max_results: scheduled,
                ..spec
            }
        } else {
            spec
        };

        // 1. Wire SigV4 call (measures exact wire HTTP response bytes & serialized item bytes).
        let wire_req = effective_spec.to_wire_json(index_arn, wire_token.as_deref());
        let wire_out = target.wire.call("ListVectors", wire_req).await;
        assert_eq!(
            wire_out.status,
            http::StatusCode::OK,
            "wire ListVectors failed in {case_id} page {page_index}: {:?}",
            wire_out.json
        );
        let wire_vectors = wire_out.json["vectors"]
            .as_array()
            .expect("ListVectors response must contain vectors array");
        let next_wire = wire_out.json.get("nextToken").and_then(Value::as_str).map(str::to_owned);

        // 2. Rust AWS SDK call (verifies Smithy deserialization, optional field omission, and independent token parity).
        let mut sdk_call = target.sdk.list_vectors().index_arn(index_arn);
        if let Some(max) = effective_spec.max_results {
            sdk_call = sdk_call.max_results(max);
        }
        if let Some(rd) = effective_spec.return_data {
            sdk_call = sdk_call.return_data(rd);
        }
        if let Some(rm) = effective_spec.return_metadata {
            sdk_call = sdk_call.return_metadata(rm);
        }
        if let Some(sc) = effective_spec.segment_count {
            sdk_call = sdk_call.segment_count(sc);
        }
        if let Some(si) = effective_spec.segment_index {
            sdk_call = sdk_call.segment_index(si);
        }
        if let Some(tok) = &sdk_token {
            sdk_call = sdk_call.next_token(tok);
        }
        let sdk_out = sdk_call
            .send()
            .await
            .unwrap_or_else(|err| panic!("SDK ListVectors failed in {case_id} page {page_index}: {err:?}"));
        let sdk_vectors = sdk_out.vectors();
        assert_eq!(
            sdk_vectors.len(),
            wire_vectors.len(),
            "SDK vs Wire page length mismatch in {case_id} page {page_index}"
        );
        assert_eq!(
            sdk_out.next_token().is_some(),
            next_wire.is_some(),
            "SDK vs Wire nextToken presence mismatch in {case_id} page {page_index}"
        );

        let expect_data = effective_spec.effective_return_data();
        let expect_meta = effective_spec.effective_return_metadata();
        let mut serialized_vectors_json_bytes = 0_usize;
        let mut raw_logical_dataset_bytes = 0_usize;
        let mut projected_raw_column_bytes = 0_usize;

        for (wire_item, sdk_item) in wire_vectors.iter().zip(sdk_vectors.iter()) {
            let key = wire_item["key"].as_str().expect("wire vector key");
            assert_eq!(sdk_item.key(), key, "SDK vs Wire key order mismatch in {case_id}");
            assert_eq!(wire_item.get("data").is_some(), expect_data, "wire data omission rule in {case_id}");
            assert_eq!(sdk_item.data().is_some(), expect_data, "SDK data omission rule in {case_id}");
            assert_eq!(
                wire_item.get("metadata").is_some(),
                expect_meta,
                "wire metadata omission rule in {case_id}"
            );
            assert_eq!(sdk_item.metadata().is_some(), expect_meta, "SDK metadata omission rule in {case_id}");

            let source = records_by_key
                .get(key)
                .unwrap_or_else(|| panic!("returned unknown key {key} in {case_id}"));
            let measured_item_bytes = serde_json::to_vec(wire_item).unwrap().len();
            if target.kind.is_rustfs() {
                assert_eq!(
                    measured_item_bytes,
                    source.accounting.list_json_bytes(expect_data, expect_meta),
                    "wire ListOutputVector byte size must match pre-computed accounting for {key}"
                );
            }
            serialized_vectors_json_bytes += measured_item_bytes;
            raw_logical_dataset_bytes += source.accounting.raw_logical_record_bytes;
            projected_raw_column_bytes += source.accounting.projected_raw_column_bytes(expect_data, expect_meta);
            seen_keys.push(key.to_owned());
        }

        pages.push(ListVectorsPageSample {
            page_index,
            requested_max_results: effective_spec.max_results,
            item_count: wire_vectors.len(),
            first_key: wire_vectors.first().and_then(|v| v["key"].as_str()).map(str::to_owned),
            last_key: wire_vectors.last().and_then(|v| v["key"].as_str()).map(str::to_owned),
            serialized_vectors_json_bytes,
            wire_response_body_bytes: wire_out.raw_body.len(),
            raw_logical_dataset_bytes,
            projected_raw_column_bytes,
            has_next_token: next_wire.is_some(),
        });

        page_index += 1;
        assert!(page_index <= 2_000, "ListVectors pagination did not terminate in {case_id}");
        match (next_wire, sdk_out.next_token().map(str::to_owned)) {
            (Some(w_tok), Some(s_tok)) => {
                wire_token = Some(w_tok);
                sdk_token = Some(s_tok);
            }
            (None, None) => break,
            _ => unreachable!("checked nextToken presence equality above"),
        }
    }

    let unique: BTreeSet<_> = seen_keys.iter().collect();
    assert_eq!(
        unique.len(),
        seen_keys.len(),
        "ListVectors returned duplicate keys across pages in {case_id}"
    );

    ListVectorsRunSample {
        case_id: case_id.to_owned(),
        dataset_id: dataset_id.to_owned(),
        request: spec,
        total_pages: pages.len(),
        total_items: seen_keys.len(),
        unique_keys: unique.len(),
        pages,
    }
}

/// Builds the deterministic 60 MB processed-dataset boundary specifications for PR 10.
pub(crate) fn build_pr10_sixty_mb_boundary_specs() -> Vec<SixtyMbBoundaryCaseSpec> {
    // The decimal length of seq and the tier string vary with the record number.
    // Index totals by record count so every probe uses the same deterministic prefix.
    let mut totals = vec![0_usize];
    let mut bytes = 0;
    while bytes <= SIXTY_MIB_BINARY_BYTES {
        let record = generate_large_metadata_record(DEFAULT_COMPAT_SEED, totals.len() - 1, 512, NON_FILTERABLE_BLOB_KEY, 96_000);
        bytes += record.accounting.raw_logical_record_bytes;
        totals.push(bytes);
    }
    let above_decimal = totals.partition_point(|total| *total <= SIXTY_MB_DECIMAL_BYTES);
    let below_decimal = above_decimal - 1;
    let above_binary = totals.len() - 1;

    vec![
        SixtyMbBoundaryCaseSpec {
            case_id: "60mb-key-only-below-decimal-60mb".to_owned(),
            description: "Key-only ListVectors (returnData=false, returnMetadata=false, maxResults=1000) just below 60,000,000 B raw dataset".to_owned(),
            dimension: 512,
            record_count: below_decimal,
            non_filterable_blob_bytes: 96_000,
            total_raw_logical_bytes: totals[below_decimal],
            request: ListVectorsRequestSpec {
                max_results: Some(1000),
                return_data: Some(false),
                return_metadata: Some(false),
                segment_count: None,
                segment_index: None,
            },
            discriminating_question: "Fits in 1 page (< 60 MB raw dataset and < 1000 maxResults) under both raw-dataset and projected-column metering".to_owned(),
        },
        SixtyMbBoundaryCaseSpec {
            case_id: "60mb-key-only-crosses-decimal-60mb".to_owned(),
            description: "Key-only ListVectors crossing 60,000,000 B raw logical dataset while projected key-only JSON is ~11 KB".to_owned(),
            dimension: 512,
            record_count: above_decimal,
            non_filterable_blob_bytes: 96_000,
            total_raw_logical_bytes: totals[above_decimal],
            request: ListVectorsRequestSpec {
                max_results: Some(1000),
                return_data: Some(false),
                return_metadata: Some(false),
                segment_count: None,
                segment_index: None,
            },
            discriminating_question: "Splits into 2 pages iff service meters full stored dataset against decimal 60,000,000 B even when returnMetadata=false".to_owned(),
        },
        SixtyMbBoundaryCaseSpec {
            case_id: "60mib-key-only-crosses-binary-60mib".to_owned(),
            description: "Key-only ListVectors crossing binary 60 MiB (62,914,560 B) raw logical dataset with maxResults=1000".to_owned(),
            dimension: 512,
            record_count: above_binary,
            non_filterable_blob_bytes: 96_000,
            total_raw_logical_bytes: totals[above_binary],
            request: ListVectorsRequestSpec {
                max_results: Some(1000),
                return_data: Some(false),
                return_metadata: Some(false),
                segment_count: None,
                segment_index: None,
            },
            discriminating_question: "Distinguishes binary 60 MiB (62,914,560 B) from decimal 60 MB (60,000,000 B) and projected-column vs full-row metering".to_owned(),
        },
        SixtyMbBoundaryCaseSpec {
            case_id: "60mib-full-projection-16-segments".to_owned(),
            description: "Full projection (returnData=true, returnMetadata=true) across 16 parallel segments (~3.75 MiB/segment, 60.06 MiB total)".to_owned(),
            dimension: 512,
            record_count: above_binary,
            non_filterable_blob_bytes: 96_000,
            total_raw_logical_bytes: totals[above_binary],
            request: ListVectorsRequestSpec {
                max_results: Some(1000),
                return_data: Some(true),
                return_metadata: Some(true),
                segment_count: Some(16),
                segment_index: Some(0),
            },
            discriminating_question: "Verifies 16-segment partition disjointness/completeness and per-segment vs whole-table 60 MB metering".to_owned(),
        },
    ]
}

/// Runs the complete `ListVectors` pagination boundary suite against `target` and returns the structured report.
pub(crate) async fn execute_list_vectors_boundary_suite(target: &CompatTarget) -> ListVectorsBoundaryReport {
    target
        .with_resources(async |owned| collect_boundary_report(target, owned).await)
        .await
}

async fn collect_boundary_report(target: &CompatTarget, owned: &mut CreatedResources) -> ListVectorsBoundaryReport {
    let bucket = format!("lv-samples-{}", &Uuid::new_v4().simple().to_string()[..16]);
    let created_bucket = target
        .wire
        .call("CreateVectorBucket", json!({ "vectorBucketName": bucket }))
        .await;
    assert_eq!(created_bucket.status, http::StatusCode::OK, "{:?}", created_bucket.json);

    owned.bucket_created(&bucket);

    let mut projection_matrix = Vec::new();
    let mut max_results_and_dynamic = Vec::new();
    let mut single_byte_boundaries = Vec::new();
    let mut segmented_sweeps = Vec::new();

    // -------------------------------------------------------------------------
    // 1. Dataset A (8 x 32 KiB < 1 MiB) & Dataset B (16 x 96 KiB > 1 MiB):
    //    All 4 boolean combinations of (returnData, returnMetadata) + omitted defaults.
    // -------------------------------------------------------------------------
    for (dataset_id, count, dim, blob_len) in [
        ("ds_8x32k_sub_1mib", 8_usize, 128_usize, 32_768_usize),
        ("ds_16x96k_over_1mib", 16, 256, 96_000),
    ] {
        let index_name = dataset_id.replace('_', ".");
        let created_index = target
            .wire
            .call(
                "CreateIndex",
                json!({
                    "vectorBucketName": bucket,
                    "indexName": index_name,
                    "dataType": "float32",
                    "dimension": dim,
                    "distanceMetric": "cosine",
                    "metadataConfiguration": {
                        "nonFilterableMetadataKeys": [NON_FILTERABLE_BLOB_KEY]
                    }
                }),
            )
            .await;
        assert_eq!(created_index.status, http::StatusCode::OK, "{:?}", created_index.json);
        owned.index_created(&bucket, &index_name);
        let index_arn = created_index.json["indexArn"].as_str().unwrap().to_owned();

        let records: Vec<GeneratedVectorRecord> = (0..count)
            .map(|i| generate_large_metadata_record(DEFAULT_COMPAT_SEED, i, dim, NON_FILTERABLE_BLOB_KEY, blob_len))
            .collect();
        put_records_in_batches(target, &index_arn, &records).await;
        let by_key: BTreeMap<String, GeneratedVectorRecord> = records.into_iter().map(|r| (r.key.clone(), r)).collect();

        let projection_cases = [
            ("defaults-omitted", None, None),
            ("false-false", Some(false), Some(false)),
            ("true-false", Some(true), Some(false)),
            ("false-true", Some(false), Some(true)),
            ("true-true", Some(true), Some(true)),
        ];
        for (label, return_data, return_metadata) in projection_cases {
            let case_id = format!("{dataset_id}::proj::{label}");
            let sample = collect_list_vectors_sample(
                target,
                &index_arn,
                &case_id,
                dataset_id,
                &by_key,
                ListVectorsRequestSpec {
                    max_results: Some(1000),
                    return_data,
                    return_metadata,
                    segment_count: None,
                    segment_index: None,
                },
                None,
            )
            .await;
            assert_eq!(sample.total_items, count);
            projection_matrix.push(sample);
        }

        if dataset_id == "ds_16x96k_over_1mib" {
            // 3. maxResults variations (1, 5, 8 exact divisor, omitted 500 default) + dynamic schedule [3, 9, 1000].
            for (label, max_results) in [
                ("max-1", Some(1)),
                ("max-5", Some(5)),
                ("max-8-exact-divisor", Some(8)),
                ("max-default-500", None),
            ] {
                let sample = collect_list_vectors_sample(
                    target,
                    &index_arn,
                    &format!("{dataset_id}::{label}"),
                    dataset_id,
                    &by_key,
                    ListVectorsRequestSpec {
                        max_results,
                        return_data: Some(true),
                        return_metadata: Some(true),
                        segment_count: None,
                        segment_index: None,
                    },
                    None,
                )
                .await;
                assert_eq!(sample.total_items, count);
                assert!(!sample.pages.last().unwrap().has_next_token, "terminal page must omit nextToken");
                max_results_and_dynamic.push(sample);
            }

            let dynamic_sample = collect_list_vectors_sample(
                target,
                &index_arn,
                "ds_16x96k_over_1mib::dynamic-max-results-3-9-1000",
                dataset_id,
                &by_key,
                ListVectorsRequestSpec {
                    max_results: Some(3),
                    return_data: Some(true),
                    return_metadata: Some(true),
                    segment_count: None,
                    segment_index: None,
                },
                Some(&[3, 9, 1000]),
            )
            .await;
            assert_eq!(dynamic_sample.total_items, count);
            max_results_and_dynamic.push(dynamic_sample);
        }

        let deleted = target.wire.call("DeleteIndex", json!({ "indexArn": index_arn })).await;
        assert_eq!(deleted.status, http::StatusCode::OK);
        owned.index_deleted(&bucket, &index_name);
    }

    // -------------------------------------------------------------------------
    // 2. Single-Byte Boundary Attribution around 1,048,576 B (1 MiB - 1, 1 MiB, 1 MiB + 1),
    //    both when record #15 is the terminal record (16 total) and when record #16 follows (17 total).
    // -------------------------------------------------------------------------
    for (boundary_label, sixteenth_bytes, has_trailing_17th) in [
        ("1mib-minus-1-terminal", 65_535_usize, false),
        ("1mib-exact-terminal", 65_536_usize, false),
        ("1mib-exact-with-trailing-record", 65_536_usize, true),
        ("1mib-plus-1-overflow", 65_537_usize, false),
    ] {
        let index_name = format!("bound.{}", boundary_label.replace('_', "-"));
        let created_index = target
            .wire
            .call(
                "CreateIndex",
                json!({
                    "vectorBucketName": bucket,
                    "indexName": index_name,
                    "dataType": "float32",
                    "dimension": 64,
                    "distanceMetric": "euclidean",
                    "metadataConfiguration": {
                        "nonFilterableMetadataKeys": [NON_FILTERABLE_BLOB_KEY]
                    }
                }),
            )
            .await;
        assert_eq!(created_index.status, http::StatusCode::OK);
        owned.index_created(&bucket, &index_name);
        let index_arn = created_index.json["indexArn"].as_str().unwrap().to_owned();

        let mut records: Vec<GeneratedVectorRecord> = (0..15)
            .map(|i| generate_exact_serialized_size_record(DEFAULT_COMPAT_SEED, i, 64, NON_FILTERABLE_BLOB_KEY, 65_536, false))
            .collect();
        records.push(generate_exact_serialized_size_record(
            DEFAULT_COMPAT_SEED,
            15,
            64,
            NON_FILTERABLE_BLOB_KEY,
            sixteenth_bytes,
            false,
        ));
        let first_16_bytes: usize = records.iter().map(|r| r.accounting.list_json_bytes(false, true)).sum();
        assert_eq!(first_16_bytes, 15 * 65_536 + sixteenth_bytes);
        if has_trailing_17th {
            records.push(generate_exact_serialized_size_record(
                DEFAULT_COMPAT_SEED,
                16,
                64,
                NON_FILTERABLE_BLOB_KEY,
                1_024,
                false,
            ));
        }
        let expected_total = records.len();
        put_records_in_batches(target, &index_arn, &records).await;
        let by_key: BTreeMap<String, GeneratedVectorRecord> = records.into_iter().map(|r| (r.key.clone(), r)).collect();

        let sample = collect_list_vectors_sample(
            target,
            &index_arn,
            &format!("boundary::{boundary_label}"),
            boundary_label,
            &by_key,
            ListVectorsRequestSpec {
                max_results: Some(1000),
                return_data: Some(false),
                return_metadata: Some(true),
                segment_count: None,
                segment_index: None,
            },
            None,
        )
        .await;
        assert_eq!(sample.total_items, expected_total);
        single_byte_boundaries.push(sample);

        let deleted = target.wire.call("DeleteIndex", json!({ "indexArn": index_arn })).await;
        assert_eq!(deleted.status, http::StatusCode::OK);
        owned.index_deleted(&bucket, &index_name);
    }

    // -------------------------------------------------------------------------
    // 4. Segmented Parallel Metering & Partition Completeness:
    //    36 x 96 KiB (~3.46 MiB metadata) swept across segmentCount = 1, 2, 4, and 16.
    // -------------------------------------------------------------------------
    {
        let dataset_id = "ds_36x96k_segmented";
        let index_name = "segmented.36x96k".to_owned();
        let created_index = target
            .wire
            .call(
                "CreateIndex",
                json!({
                    "vectorBucketName": bucket,
                    "indexName": index_name,
                    "dataType": "float32",
                    "dimension": 128,
                    "distanceMetric": "cosine",
                    "metadataConfiguration": {
                        "nonFilterableMetadataKeys": [NON_FILTERABLE_BLOB_KEY]
                    }
                }),
            )
            .await;
        assert_eq!(created_index.status, http::StatusCode::OK);
        owned.index_created(&bucket, &index_name);
        let index_arn = created_index.json["indexArn"].as_str().unwrap().to_owned();

        let records: Vec<GeneratedVectorRecord> = (0..36)
            .map(|i| generate_large_metadata_record(DEFAULT_COMPAT_SEED, i, 128, NON_FILTERABLE_BLOB_KEY, 96_000))
            .collect();
        let expected_all_keys: BTreeSet<String> = records.iter().map(|r| r.key.clone()).collect();
        put_records_in_batches(target, &index_arn, &records).await;
        let by_key: BTreeMap<String, GeneratedVectorRecord> = records.into_iter().map(|r| (r.key.clone(), r)).collect();

        for segment_count in [1_i32, 2, 4, 16] {
            let mut segment_runs = Vec::new();
            let mut union_keys = BTreeSet::new();
            let mut pairwise_disjoint = true;

            for segment_index in 0..segment_count {
                let case_id = format!("{dataset_id}::seg-{segment_index}-of-{segment_count}");
                let spec = ListVectorsRequestSpec {
                    max_results: Some(1000),
                    return_data: Some(false),
                    return_metadata: Some(true),
                    segment_count: Some(segment_count),
                    segment_index: Some(segment_index),
                };
                // Collect keys per segment via wire + SDK verified helper.
                let run = collect_list_vectors_sample(target, &index_arn, &case_id, dataset_id, &by_key, spec, None).await;
                // Re-collect exact key set for disjointness verification.
                let mut seg_token: Option<String> = None;
                loop {
                    let out = target
                        .wire
                        .call("ListVectors", spec.to_wire_json(&index_arn, seg_token.as_deref()))
                        .await;
                    assert_eq!(out.status, http::StatusCode::OK);
                    for item in out.json["vectors"].as_array().unwrap() {
                        let k = item["key"].as_str().unwrap().to_owned();
                        if !union_keys.insert(k) {
                            pairwise_disjoint = false;
                        }
                    }
                    match out.json.get("nextToken").and_then(Value::as_str) {
                        Some(t) => seg_token = Some(t.to_owned()),
                        None => break,
                    }
                }
                segment_runs.push(run);
            }

            let union_matches = union_keys == expected_all_keys;
            assert!(pairwise_disjoint, "segments for segmentCount={segment_count} overlapped");
            assert!(union_matches, "union of {segment_count} segments ({}) != full 36 keys", union_keys.len());

            segmented_sweeps.push(SegmentedSweepSample {
                case_id: format!("{dataset_id}::sweep-{segment_count}-segments"),
                dataset_id: dataset_id.to_owned(),
                segment_count,
                return_data: Some(false),
                return_metadata: Some(true),
                max_results: Some(1000),
                segments: segment_runs,
                pairwise_disjoint,
                union_matches_full_dataset: union_matches,
                total_unique_keys: union_keys.len(),
            });
        }

        let deleted = target.wire.call("DeleteIndex", json!({ "indexArn": index_arn })).await;
        assert_eq!(deleted.status, http::StatusCode::OK);
        owned.index_deleted(&bucket, &index_name);
    }

    let findings = BehaviorClassification {
        local_verified: vec![
            "RustFS meters cumulative raw projected column bytes (`key` UTF-8 + projected `float32` vector + projected raw metadata JSON) against 62,914,560 B (`60 MiB` = `60 * 1024 * 1024`) per page without per-row JSON re-serialization (`rustfs/src/vector/service.rs`).".to_owned(),
            "Pages exceeding 1 MiB (`ds_16x96k_over_1mib` ~1.55 MB and `ds_36x96k_segmented` ~3.46 MB) no longer split prematurely at 1 MiB: all 4 `(returnData, returnMetadata)` combinations return on 1 page when <= `maxResults` and <= 60 MiB.".to_owned(),
            "On-demand column projection omits unprojected vector and metadata columns from both storage reads and page metering, and inclusive boundary attribution (`next_bytes <= 62,914,560`) keeps exact-budget terminal pages free of trailing `nextToken` while deferring `60 MiB + 1` rows to the next page.".to_owned(),
            "Single-record > 60 MiB overflow is unreachable for valid S3 Vectors records because max key (<= 4,096 B) + max 4,096 float32 dimension + max 102,400 B total metadata is < 160 KiB.".to_owned(),
            "Dynamic maxResults changes across continuation pages (e.g. 3 -> 9 -> 1000) are accepted, while changing segmentCount, segmentIndex, returnData, or returnMetadata with nextToken is rejected with 400 ValidationException.".to_owned(),
            "Parallel segmented sweeps (segmentCount = 1, 2, 4, 16) meter bytes per-segment (skipped sibling-segment rows are not charged), produce pairwise disjoint key sets, match the exact 36-key dataset union, and emit no trailing nextToken on terminal pages.".to_owned(),
        ],
        aws_spec_documented: vec![
            "Botocore 2025-07-15 (d35cf006) ListVectorsInput.maxResults specifies a default of 500 (1..=1000) and stops early with a nextToken if the processed dataset size exceeds 60 MB before reaching maxResults, with segmentCount (1..=16) and segmentIndex (0..segmentCount).".to_owned(),
            "Issue #3557 PR 10 enforces bounded-memory 60 MiB processed-dataset metering (`ListVectorsMemoryBudget` + bounded 16-row metadata Arrow batches) while preserving column projection, segment stride, dynamic maxResults, and snapshot isolation.".to_owned(),
        ],
        pending_aws_live_confirmation_for_pr10: vec![
            "60 MB threshold unit on live AWS: decimal 60,000,000 B (612 records) vs binary 60 MiB / 62,914,560 B (642 records) — probed by `pr10_sixty_mb_boundary_specs` cases 2 & 3.".to_owned(),
            "Key-only projection (`returnData=false, returnMetadata=false, maxResults=1000`) over > 60 MB raw stored metadata on live AWS: whether unprojected metadata/vector columns count toward the 60 MB processed-dataset budget or only projected columns + response payload cap apply.".to_owned(),
            "16-segment (`segmentCount=16`) scan over > 60 MB total index (~3.75 MiB/segment): whether live AWS charges 60 MB per segment output/take or across underlying table scan.".to_owned(),
        ],
    };

    ListVectorsBoundaryReport {
        manifest: PinnedCompatManifest::current(),
        target: target.kind.clone(),
        projection_matrix,
        single_byte_boundaries,
        max_results_and_dynamic,
        segmented_sweeps,
        pr10_sixty_mb_boundary_specs: build_pr10_sixty_mb_boundary_specs(),
        findings,
    }
}

fn assert_run_sample_matches_committed(expected: &ListVectorsRunSample, actual: &ListVectorsRunSample) {
    assert_eq!(expected.case_id, actual.case_id);
    assert_eq!(expected.dataset_id, actual.dataset_id);
    assert_eq!(expected.request, actual.request);
    assert_eq!(expected.total_pages, actual.total_pages);
    assert_eq!(expected.total_items, actual.total_items);
    assert_eq!(expected.unique_keys, actual.unique_keys);
    assert_eq!(expected.pages.len(), actual.pages.len());
    for (ep, ap) in expected.pages.iter().zip(&actual.pages) {
        assert_eq!(ep.page_index, ap.page_index);
        assert_eq!(ep.requested_max_results, ap.requested_max_results);
        assert_eq!(ep.item_count, ap.item_count);
        assert_eq!(ep.first_key, ap.first_key);
        assert_eq!(ep.last_key, ap.last_key);
        assert_eq!(ep.serialized_vectors_json_bytes, ap.serialized_vectors_json_bytes);
        assert_eq!(ep.raw_logical_dataset_bytes, ap.raw_logical_dataset_bytes);
        assert_eq!(ep.projected_raw_column_bytes, ap.projected_raw_column_bytes);
        assert_eq!(ep.has_next_token, ap.has_next_token);
    }
}

fn find_run<'a>(runs: &'a [ListVectorsRunSample], case_id: &str) -> &'a ListVectorsRunSample {
    runs.iter()
        .find(|r| r.case_id == case_id)
        .unwrap_or_else(|| panic!("missing ListVectors sample run {case_id}"))
}

#[test]
#[serial_test::serial]
fn vector_compat_list_vectors_boundary_samples_verify_metering_and_match_pr10_fixture() {
    run_large_stack_test("vector-compat-list-vectors-samples", || async {
        let target = CompatTarget::new_rustfs_local().await;
        let result = AssertUnwindSafe(async {
            let report = execute_list_vectors_boundary_suite(&target).await;

            // Verify Question 1: Under PR 10's 60 MiB processed-dataset rule, 16 x 96 KiB (> 1 MiB, < 60 MiB)
            // fits in 1 page across all projection flag combinations without premature 1 MiB splitting.
            for proj_case in [
                "ds_16x96k_over_1mib::proj::defaults-omitted",
                "ds_16x96k_over_1mib::proj::false-false",
                "ds_16x96k_over_1mib::proj::true-false",
                "ds_16x96k_over_1mib::proj::false-true",
                "ds_16x96k_over_1mib::proj::true-true",
            ] {
                let sample = find_run(&report.projection_matrix, proj_case);
                assert_eq!(sample.total_pages, 1, "{proj_case} must fit in 1 page under 60 MiB metering");
                assert_eq!(sample.pages[0].item_count, 16);
                assert_eq!(sample.pages[0].first_key.as_deref(), Some("vec-0000"));
                assert_eq!(sample.pages[0].last_key.as_deref(), Some("vec-0015"));
                assert!(!sample.pages[0].has_next_token);
                assert!(sample.pages[0].raw_logical_dataset_bytes > ONE_MIB_BYTES);
                assert!(sample.pages[0].projected_raw_column_bytes <= SIXTY_MIB_BINARY_BYTES);
            }
            for with_metadata in [
                "ds_16x96k_over_1mib::proj::false-true",
                "ds_16x96k_over_1mib::proj::true-true",
            ] {
                let sample = find_run(&report.projection_matrix, with_metadata);
                assert!(
                    sample.pages[0].serialized_vectors_json_bytes > ONE_MIB_BYTES,
                    "{with_metadata} must return > 1 MiB JSON in a single page"
                );
            }

            // Verify Question 2: Former 1 MiB single-byte probes (1,048,575 / 1,048,576 / 1,048,577 B)
            // all return in 1 page without splitting at 1 MiB.
            let minus_one = find_run(&report.single_byte_boundaries, "boundary::1mib-minus-1-terminal");
            assert_eq!(minus_one.total_pages, 1);
            assert_eq!(minus_one.pages[0].item_count, 16);
            assert_eq!(minus_one.pages[0].serialized_vectors_json_bytes, ONE_MIB_BYTES - 1);
            assert!(!minus_one.pages[0].has_next_token);

            let exact_terminal = find_run(&report.single_byte_boundaries, "boundary::1mib-exact-terminal");
            assert_eq!(exact_terminal.total_pages, 1);
            assert_eq!(exact_terminal.pages[0].item_count, 16);
            assert_eq!(exact_terminal.pages[0].serialized_vectors_json_bytes, ONE_MIB_BYTES);
            assert!(!exact_terminal.pages[0].has_next_token);

            let exact_trailing = find_run(&report.single_byte_boundaries, "boundary::1mib-exact-with-trailing-record");
            assert_eq!(exact_trailing.total_pages, 1);
            assert_eq!(exact_trailing.pages[0].item_count, 17);
            assert_eq!(exact_trailing.pages[0].last_key.as_deref(), Some("vec-0016"));
            assert_eq!(exact_trailing.pages[0].serialized_vectors_json_bytes, ONE_MIB_BYTES + 1_024);
            assert!(!exact_trailing.pages[0].has_next_token);

            let plus_one = find_run(&report.single_byte_boundaries, "boundary::1mib-plus-1-overflow");
            assert_eq!(plus_one.total_pages, 1);
            assert_eq!(plus_one.pages[0].item_count, 16);
            assert_eq!(plus_one.pages[0].last_key.as_deref(), Some("vec-0015"));
            assert_eq!(plus_one.pages[0].serialized_vectors_json_bytes, ONE_MIB_BYTES + 1);
            assert!(!plus_one.pages[0].has_next_token);

            // Verify Question 3: Default maxResults (500), dynamic maxResults [3, 9, 1000], & segmented sweeps (1, 2, 4, 16).
            let default_500 = find_run(&report.max_results_and_dynamic, "ds_16x96k_over_1mib::max-default-500");
            assert_eq!(default_500.total_pages, 1);
            assert_eq!(default_500.pages[0].item_count, 16);
            assert!(!default_500.pages[0].has_next_token);

            let dynamic = find_run(&report.max_results_and_dynamic, "ds_16x96k_over_1mib::dynamic-max-results-3-9-1000");
            let dynamic_counts: Vec<usize> = dynamic.pages.iter().map(|p| p.item_count).collect();
            assert_eq!(dynamic_counts, vec![3, 9, 4]);

            let sweep_1 = report.segmented_sweeps.iter().find(|s| s.segment_count == 1).unwrap();
            let sweep_1_pages: Vec<usize> = sweep_1.segments[0].pages.iter().map(|p| p.item_count).collect();
            assert_eq!(sweep_1_pages, vec![36]);

            let sweep_2 = report.segmented_sweeps.iter().find(|s| s.segment_count == 2).unwrap();
            assert!(
                sweep_2
                    .segments
                    .iter()
                    .all(|seg| seg.total_pages == 1 && seg.total_items == 18)
            );

            let sweep_4 = report.segmented_sweeps.iter().find(|s| s.segment_count == 4).unwrap();
            assert!(
                sweep_4
                    .segments
                    .iter()
                    .all(|seg| seg.total_pages == 1 && seg.total_items == 9)
            );

            let sweep_16 = report.segmented_sweeps.iter().find(|s| s.segment_count == 16).unwrap();
            assert_eq!(sweep_16.segments.len(), 16);
            assert!(sweep_16.pairwise_disjoint && sweep_16.union_matches_full_dataset);
            assert_eq!(sweep_16.total_unique_keys, 36);

            // Optional export or fixture verification.
            if let Ok(export_path) = std::env::var("RUSTFS_S3VECTORS_EXPORT_LIST_VECTORS_SAMPLES")
                && !export_path.is_empty()
            {
                let pretty = serde_json::to_string_pretty(&report).unwrap();
                std::fs::write(&export_path, format!("{pretty}\n")).expect("export ListVectors boundary sample JSON");
                return;
            }

            // Verify committed PR 10 fixture matches deterministic report across every section
            // (ignoring only volatile `wire_response_body_bytes` token length jitter if any).
            let fixture_bytes = include_bytes!("../fixtures/list_vectors_pagination_samples.json");
            let committed: ListVectorsBoundaryReport =
                serde_json::from_slice(fixture_bytes).expect("valid committed ListVectors boundary fixture JSON");
            assert_eq!(committed.manifest, report.manifest);
            assert_eq!(committed.target, report.target);
            assert_eq!(committed.pr10_sixty_mb_boundary_specs, report.pr10_sixty_mb_boundary_specs);
            assert_eq!(committed.findings, report.findings);

            assert_eq!(committed.projection_matrix.len(), report.projection_matrix.len());
            for (expected, actual) in committed.projection_matrix.iter().zip(&report.projection_matrix) {
                assert_run_sample_matches_committed(expected, actual);
            }

            assert_eq!(committed.single_byte_boundaries.len(), report.single_byte_boundaries.len());
            for (expected, actual) in committed.single_byte_boundaries.iter().zip(&report.single_byte_boundaries) {
                assert_run_sample_matches_committed(expected, actual);
            }

            assert_eq!(committed.max_results_and_dynamic.len(), report.max_results_and_dynamic.len());
            for (expected, actual) in committed.max_results_and_dynamic.iter().zip(&report.max_results_and_dynamic) {
                assert_run_sample_matches_committed(expected, actual);
            }

            assert_eq!(committed.segmented_sweeps.len(), report.segmented_sweeps.len());
            for (es, asw) in committed.segmented_sweeps.iter().zip(&report.segmented_sweeps) {
                assert_eq!(es.case_id, asw.case_id);
                assert_eq!(es.dataset_id, asw.dataset_id);
                assert_eq!(es.segment_count, asw.segment_count);
                assert_eq!(es.return_data, asw.return_data);
                assert_eq!(es.return_metadata, asw.return_metadata);
                assert_eq!(es.max_results, asw.max_results);
                assert_eq!(es.pairwise_disjoint, asw.pairwise_disjoint);
                assert_eq!(es.union_matches_full_dataset, asw.union_matches_full_dataset);
                assert_eq!(es.total_unique_keys, asw.total_unique_keys);
                assert_eq!(es.segments.len(), asw.segments.len());
                for (expected_seg, actual_seg) in es.segments.iter().zip(&asw.segments) {
                    assert_run_sample_matches_committed(expected_seg, actual_seg);
                }
            }

            // If live AWS target is enabled via env vars, run the exact same sample collector against live AWS too!
            if let Some(aws_target) = CompatTarget::from_live_aws_env() {
                let aws_report = execute_list_vectors_boundary_suite(&aws_target).await;
                assert_eq!(aws_report.projection_matrix.len(), report.projection_matrix.len());
                if let Ok(aws_path) = std::env::var("RUSTFS_S3VECTORS_COMPAT_AWS_SAMPLES_OUT")
                    && !aws_path.is_empty()
                {
                    let pretty = serde_json::to_string_pretty(&aws_report).unwrap();
                    std::fs::write(&aws_path, format!("{pretty}\n")).unwrap();
                }
                aws_target.shutdown().await;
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
fn vector_compat_list_vectors_sixty_mib_sdk_boundary_segments_and_cross_node_authz() {
    use super::{Fixture, SdkServer, cleanup_iam};
    use aws_sdk_s3vectors::{
        error::ProvideErrorMetadata as _,
        types::{DataType, DistanceMetric, MetadataConfiguration, PutInputVector, VectorData},
    };
    use aws_smithy_types::Document;
    use std::collections::HashMap;
    use std::time::Duration;

    run_large_stack_test("vector-compat-list-vectors-60mib-sdk", || async {
        let fixture = Fixture::new().await;
        let node_a = SdkServer::new(&fixture).await;
        let node_b = SdkServer::new(&fixture).await;
        let client_a = &node_a.client;
        let client_b = &node_b.client;
        let bucket = format!("lv-60mib-{}", &Uuid::new_v4().simple().to_string()[..16]);

        let result = AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(180), async {
                client_a
                    .create_vector_bucket()
                    .vector_bucket_name(&bucket)
                    .send()
                    .await
                    .expect("create vector bucket");
                let created = client_a
                    .create_index()
                    .vector_bucket_name(&bucket)
                    .index_name("sixty.mib")
                    .data_type(DataType::Float32)
                    .dimension(256)
                    .distance_metric(DistanceMetric::Euclidean)
                    .metadata_configuration(
                        MetadataConfiguration::builder()
                            .non_filterable_metadata_keys(NON_FILTERABLE_BLOB_KEY)
                            .build(),
                    )
                    .send()
                    .await
                    .expect("create 256-D index");
                let index_arn = created.index_arn().expect("indexArn").to_owned();

                // 8 B key (`vec-XXXX`) + `{"blob":"..."}` (11 B JSON overhead + blob_len) = 19 + blob_len.
                // Setting blob_len = 98,285 yields exact 98,304 B (96 KiB) per record for (returnData=false, returnMetadata=true),
                // so 640 * 98,304 == 62,914,560 == SIXTY_MIB_BINARY_BYTES!
                let vec_256: Vec<f32> = (0..256).map(|i| ((i + 1) as f32) * 0.00390625).collect();
                let base_blob = "b".repeat(98_285);
                let make_put = |key: String, payload: String| {
                    let mut map = HashMap::new();
                    map.insert(NON_FILTERABLE_BLOB_KEY.to_owned(), Document::String(payload));
                    PutInputVector::builder()
                        .key(key)
                        .data(VectorData::Float32(vec_256.clone()))
                        .metadata(Document::Object(map))
                        .build()
                        .expect("valid PutInputVector")
                };

                // Populate 640 records totaling 60 MiB + 1 (62,914,561 B): 639 * 98,304 + 98,305.
                for batch_start in (0..640_usize).step_by(64) {
                    let batch_end = (batch_start + 64).min(640);
                    let batch: Vec<_> = (batch_start..batch_end)
                        .map(|i| {
                            let payload = if i == 639 { "b".repeat(98_286) } else { base_blob.clone() };
                            make_put(format!("vec-{i:04}"), payload)
                        })
                        .collect();
                    client_a
                        .put_vectors()
                        .index_arn(&index_arn)
                        .set_vectors(Some(batch))
                        .send()
                        .await
                        .expect("put 64-record SDK batch");
                }

                // 1. AWS SDK ListVectors at 60 MiB + 1 across all 4 (returnData, returnMetadata) combinations:
                //    - (false, false) -> 1 page of 640 keys, nextToken = None
                //    - (true, false)  -> 1 page of 640 vectors, nextToken = None
                //    - (false, true)  -> 2 pages [639, 1], nextToken points to vec-0639
                //    - (true, true)   -> 2 pages [633, 7], nextToken points to vec-0633
                for (rd, rm, expected_p1, expected_p2_first) in [
                    (false, false, 640_usize, None),
                    (true, false, 640, None),
                    (false, true, 639, Some("vec-0639")),
                    (true, true, 633, Some("vec-0633")),
                ] {
                    let p1 = client_a
                        .list_vectors()
                        .index_arn(&index_arn)
                        .max_results(1000)
                        .return_data(rd)
                        .return_metadata(rm)
                        .send()
                        .await
                        .expect("SDK ListVectors page 1");
                    assert_eq!(p1.vectors().len(), expected_p1, "SDK ({rd}, {rm}) page 1 count");
                    assert!(
                        p1.vectors()
                            .iter()
                            .all(|v| v.data().is_some() == rd && v.metadata().is_some() == rm)
                    );
                    match expected_p2_first {
                        None => assert!(p1.next_token().is_none()),
                        Some(first_p2_key) => {
                            let tok = p1.next_token().expect("60 MiB overflow must emit nextToken").to_owned();
                            // Cross-node continuation on node_b while node_a concurrently mutates live head!
                            if (rd, rm) == (true, true) {
                                client_a
                                    .put_vectors()
                                    .index_arn(&index_arn)
                                    .vectors(make_put("vec-0999".to_owned(), "concurrent".to_owned()))
                                    .send()
                                    .await
                                    .expect("concurrent write during pagination");
                                client_a
                                    .delete_vectors()
                                    .index_arn(&index_arn)
                                    .keys("vec-0635")
                                    .send()
                                    .await
                                    .expect("concurrent delete during pagination");
                            }
                            let p2 = client_b
                                .list_vectors()
                                .index_arn(&index_arn)
                                .max_results(1000)
                                .return_data(rd)
                                .return_metadata(rm)
                                .next_token(&tok)
                                .send()
                                .await
                                .expect("SDK cross-node ListVectors page 2");
                            assert_eq!(p2.vectors().len(), 640 - expected_p1);
                            assert_eq!(p2.vectors()[0].key(), first_p2_key);
                            assert!(p2.next_token().is_none());
                            if (rd, rm) == (true, true) {
                                // Original snapshot preserved vec-0635 and excluded vec-0999; restore dataset to 640 rows.
                                let p2_keys: Vec<_> = p2.vectors().iter().map(|v| v.key()).collect();
                                assert!(p2_keys.contains(&"vec-0635") && !p2_keys.contains(&"vec-0999"));
                                client_a
                                    .delete_vectors()
                                    .index_arn(&index_arn)
                                    .keys("vec-0999")
                                    .send()
                                    .await
                                    .expect("cleanup vec-0999");
                                client_a
                                    .put_vectors()
                                    .index_arn(&index_arn)
                                    .vectors(make_put("vec-0635".to_owned(), base_blob.clone()))
                                    .send()
                                    .await
                                    .expect("restore vec-0635");
                            }
                        }
                    }
                }

                // 2. Exact 60 MiB terminal page over SDK omits trailing nextToken.
                client_a
                    .put_vectors()
                    .index_arn(&index_arn)
                    .vectors(make_put("vec-0639".to_owned(), base_blob.clone()))
                    .send()
                    .await
                    .expect("adjust vec-0639 to exact 60 MiB");
                let exact_sdk = client_b
                    .list_vectors()
                    .index_arn(&index_arn)
                    .max_results(1000)
                    .return_data(false)
                    .return_metadata(true)
                    .send()
                    .await
                    .expect("exact 60 MiB SDK call");
                assert_eq!(exact_sdk.vectors().len(), 640);
                assert!(exact_sdk.next_token().is_none());

                // 3. 16 parallel segments over AWS SDK: pairwise disjoint and complete union of 640 keys.
                let expected_keys: BTreeSet<String> = (0..640).map(|i| format!("vec-{i:04}")).collect();
                let mut union_keys = BTreeSet::new();
                for seg_idx in 0..16_i32 {
                    let seg_page = client_a
                        .list_vectors()
                        .index_arn(&index_arn)
                        .max_results(1000)
                        .segment_count(16)
                        .segment_index(seg_idx)
                        .return_data(false)
                        .return_metadata(true)
                        .send()
                        .await
                        .expect("SDK 16-segment call");
                    assert_eq!(seg_page.vectors().len(), 40);
                    assert!(seg_page.next_token().is_none());
                    for item in seg_page.vectors() {
                        assert!(union_keys.insert(item.key().to_owned()));
                    }
                }
                assert_eq!(union_keys, expected_keys);

                // 4. Mid-pagination `s3vectors:GetVectors` revocation returns 403 AccessDeniedException
                //    when continuing `returnMetadata=true`, while key-only `ListVectors` remains allowed.
                let rev_p1 = client_a
                    .list_vectors()
                    .index_arn(&index_arn)
                    .max_results(100)
                    .return_metadata(true)
                    .send()
                    .await
                    .expect("pre-revocation page 1");
                let rev_tok = rev_p1.next_token().expect("page 1 token").to_owned();
                fixture
                    .set_statements(json!([
                        { "Effect": "Allow", "Action": "s3vectors:ListVectors", "Resource": "*" },
                        { "Effect": "Deny", "Action": "s3vectors:GetVectors", "Resource": "*" }
                    ]))
                    .await;
                let denied_err = client_b
                    .list_vectors()
                    .index_arn(&index_arn)
                    .max_results(100)
                    .return_metadata(true)
                    .next_token(&rev_tok)
                    .send()
                    .await
                    .expect_err("continuing returnMetadata=true without GetVectors must fail 403");
                assert_eq!(denied_err.as_service_error().and_then(|e| e.code()), Some("AccessDeniedException"));
                assert_eq!(denied_err.raw_response().map(|r| r.status().as_u16()), Some(403));

                let key_only_ok = client_b
                    .list_vectors()
                    .index_arn(&index_arn)
                    .max_results(1000)
                    .return_data(false)
                    .return_metadata(false)
                    .send()
                    .await
                    .expect("key-only ListVectors without GetVectors must still succeed");
                assert_eq!(key_only_ok.vectors().len(), 640);
                assert!(key_only_ok.next_token().is_none());
            })
            .await
            .expect("60 MiB SDK suite timed out");
        })
        .catch_unwind()
        .await;

        node_a.finish().await;
        node_b.finish().await;
        cleanup_iam(&fixture).await;
        if let Err(panic) = result {
            std::panic::resume_unwind(panic);
        }
    });
}
