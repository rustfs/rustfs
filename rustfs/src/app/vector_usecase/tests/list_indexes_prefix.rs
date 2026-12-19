// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::app::storage_api::test::RUSTFS_META_BUCKET;
use crate::app::vector_usecase::bucket::{
    LIST_INDEXES_MAX_SCANNED_OBJECTS, ListIndexesScanObservation, observe_list_indexes_scan_for_test,
    with_list_indexes_scan_budget_for_test, with_list_indexes_scan_time_for_test,
};
use crate::table_catalog::{
    CatalogHead, EcStoreTableCatalogObjectBackend, TableCatalogEntryState, TableCatalogObjectBackend as _,
    TableCatalogPutPrecondition, TableEntry, VectorCatalogEntry, observe_ecstore_catalog_list_objects_page_for_test,
};
use futures::StreamExt as _;
use std::collections::BTreeSet;
use std::time::{Duration, Instant};

async fn create_vector_bucket(fixture: &Fixture, bucket: &str) {
    fixture
        .execute(Request::CreateVectorBucket(
            serde_json::from_value(json!({"vectorBucketName": bucket})).expect("valid CreateVectorBucket"),
        ))
        .await
        .expect("CreateVectorBucket succeeds");
}

fn create_index_request(bucket: &str, index: &str) -> Request {
    Request::CreateIndex(
        serde_json::from_value(json!({
            "vectorBucketName": bucket,
            "indexName": index,
            "dataType": "float32",
            "dimension": 2,
            "distanceMetric": "euclidean"
        }))
        .expect("valid CreateIndex"),
    )
}

fn delete_index_request(bucket: &str, index: &str) -> Request {
    Request::DeleteIndex(
        serde_json::from_value(json!({
            "vectorBucketName": bucket,
            "indexName": index
        }))
        .expect("valid DeleteIndex"),
    )
}

async fn resolve_bucket_handle(fixture: &Fixture, bucket: &str) -> BucketHandle {
    fixture
        .service
        .buckets()
        .resolve_bucket_handle(
            BucketKind::Vector,
            &AccountNamespaceId::try_new(String::new()).expect("empty account"),
            &fixture.service.region,
            &BucketPublicName::try_new(bucket.to_owned()).expect("valid bucket public name"),
        )
        .await
        .expect("resolve vector bucket handle")
}

fn clone_seeded_vector_entry(template_json: &str, template_table_id: &str, name: &str, state: TableCatalogEntryState) -> Vec<u8> {
    let next_table_id = Uuid::new_v4().to_string();
    let replaced = template_json.replace(template_table_id, &next_table_id);
    let mut entry: TableEntry = serde_json::from_str(&replaced).expect("deserialize cloned TableEntry");
    entry.version = 3;
    entry.vector_maintenance_binding = None;
    entry.table = name.to_owned();
    entry.state = state;
    CatalogHead::from_vector_entry(&entry).expect("cloned TableEntry satisfies CatalogHead::from_vector_entry");
    VectorCatalogEntry::from_entry(entry.clone()).expect("cloned TableEntry satisfies VectorCatalogEntry");
    serde_json::to_vec(&entry).expect("serialize cloned TableEntry")
}

async fn execute_observed_list_indexes(
    fixture: &Fixture,
    handle: &BucketHandle,
    bucket: &str,
    prefix: Option<&str>,
    max_results: Option<i32>,
    next_token: Option<&str>,
) -> (dto::ListIndexesOutput, ListIndexesScanObservation, Duration) {
    let mut payload = json!({ "vectorBucketName": bucket });
    if let Some(prefix) = prefix {
        payload["prefix"] = json!(prefix);
    }
    if let Some(max_results) = max_results {
        payload["maxResults"] = json!(max_results);
    }
    if let Some(next_token) = next_token {
        payload["nextToken"] = json!(next_token);
    }
    let request = Request::ListIndexes(serde_json::from_value(payload).expect("valid ListIndexesInput"));
    let started = Instant::now();
    let (result, observation) = observe_list_indexes_scan_for_test(handle, fixture.execute(request)).await;
    let elapsed = started.elapsed();
    let Response::ListIndexes(output) = result.expect("ListIndexes succeeds") else {
        panic!("expected ListIndexes response");
    };
    (output, observation, elapsed)
}

#[test]
#[serial_test::serial]
fn vector_list_indexes_10k_bucket_prefix_seek_read_pages_latency_and_completeness() {
    run_large_stack_test("vector-pr11-list-indexes-10k-prefix", || async {
        let fixture = Fixture::new().await;
        let bucket = format!("vectors-pr11-10k-{}", Uuid::new_v4().simple());
        create_vector_bucket(&fixture, &bucket).await;

        // Create the first committed index through the full `CreateIndex` pipeline to initialize
        // `TableBucketEntry`, `NamespaceEntry("indexes")`, and an authentic Vector `TableEntry`.
        fixture
            .execute(create_index_request(&bucket, "bg-0000"))
            .await
            .expect("create starter index bg-0000");

        let handle = resolve_bucket_handle(&fixture, &bucket).await;
        let storage_bucket = handle.storage_bucket_id().as_str().to_owned();
        let namespace = index_namespace().expect("indexes namespace");
        let paths = crate::table_catalog::test_support::vector_catalog_paths();
        let backend = EcStoreTableCatalogObjectBackend::new(fixture.app.object_store());

        let starter_path = paths.table_entry_path(&storage_bucket, &namespace, &CatalogName::parse("bg-0000").unwrap());
        let starter_obj = backend
            .read_object(RUSTFS_META_BUCKET, &starter_path)
            .await
            .expect("read starter TableEntry")
            .expect("starter TableEntry exists");
        let starter_entry: TableEntry = serde_json::from_slice(&starter_obj.data).expect("parse starter TableEntry");
        let template_table_id = starter_entry.table_id.clone();
        let template_json = String::from_utf8(starter_obj.data).expect("UTF-8 TableEntry JSON");

        // Build exact 10,000 active committed index names across five prefix cohorts:
        // - 7,399 background indexes (`bg-0000` .. `bg-7398`)
        // - 2,500 large match set (`large-0000` .. `large-2499`)
        // -    25 exact single-page set (`exact-00` .. `exact-24`)
        // -    75 multi-page set (`multi-00` .. `multi-74`)
        // -     1 directory-tail sparse match (`zzz-tail-9999`)
        // Total active committed indexes = 10,000.
        let mut expected_all_active = BTreeSet::new();
        expected_all_active.insert("bg-0000".to_owned());

        let mut active_to_seed = Vec::with_capacity(9_999);
        for i in 1..7_399 {
            let name = format!("bg-{i:04}");
            expected_all_active.insert(name.clone());
            active_to_seed.push(name);
        }
        let mut expected_large = BTreeSet::new();
        for i in 0..2_500 {
            let name = format!("large-{i:04}");
            expected_all_active.insert(name.clone());
            expected_large.insert(name.clone());
            active_to_seed.push(name);
        }
        let mut expected_exact = BTreeSet::new();
        for i in 0..25 {
            let name = format!("exact-{i:02}");
            expected_all_active.insert(name.clone());
            expected_exact.insert(name.clone());
            active_to_seed.push(name);
        }
        let mut expected_multi = BTreeSet::new();
        for i in 0..75 {
            let name = format!("multi-{i:02}");
            expected_all_active.insert(name.clone());
            expected_multi.insert(name.clone());
            active_to_seed.push(name);
        }
        let tail_name = "zzz-tail-9999".to_owned();
        expected_all_active.insert(tail_name.clone());
        active_to_seed.push(tail_name.clone());
        assert_eq!(expected_all_active.len(), 10_000);

        let seed_started = Instant::now();
        futures::stream::iter(active_to_seed.into_iter().map(|name| {
            let backend = backend.clone();
            let paths = paths.clone();
            let namespace = namespace.clone();
            let storage_bucket = storage_bucket.clone();
            let bytes = clone_seeded_vector_entry(&template_json, &template_table_id, &name, TableCatalogEntryState::Active);
            async move {
                let path = paths.table_entry_path(&storage_bucket, &namespace, &CatalogName::parse(&name).unwrap());
                backend
                    .put_object(RUSTFS_META_BUCKET, &path, bytes, TableCatalogPutPrecondition::IfAbsent)
                    .await
                    .expect("seed active 10k catalog entry");
            }
        }))
        .buffer_unordered(64)
        .collect::<Vec<_>>()
        .await;

        // Also seed non-active entries (`Deleting`, `Deleted`, and uncommitted `create-intent.json`)
        // inside the queried prefix ranges to prove only committed active indexes are returned.
        for (name, state) in [
            ("exact-90-deleting", TableCatalogEntryState::Deleting),
            ("exact-91-deleted", TableCatalogEntryState::Deleted),
            ("multi-90-deleting", TableCatalogEntryState::Deleting),
            ("multi-91-deleted", TableCatalogEntryState::Deleted),
            ("zzz-tail-0000-deleted", TableCatalogEntryState::Deleted),
            ("zzz-tail-0001-deleting", TableCatalogEntryState::Deleting),
        ] {
            let bytes = clone_seeded_vector_entry(&template_json, &template_table_id, name, state);
            let path = paths.table_entry_path(&storage_bucket, &namespace, &CatalogName::parse(name).unwrap());
            backend
                .put_object(RUSTFS_META_BUCKET, &path, bytes, TableCatalogPutPrecondition::IfAbsent)
                .await
                .expect("seed non-active table entry");
        }
        for uncommitted_name in ["exact-92-uncommitted", "multi-92-uncommitted", "zzz-tail-0002-uncommitted"] {
            let intent_path = format!(
                "{}{uncommitted_name}/create-intent.json",
                paths.table_entries_prefix(&storage_bucket, &namespace)
            );
            backend
                .put_object(
                    RUSTFS_META_BUCKET,
                    &intent_path,
                    b"{\"uncommitted\":true}".to_vec(),
                    TableCatalogPutPrecondition::IfAbsent,
                )
                .await
                .expect("seed uncommitted create-intent");
        }
        eprintln!(
            "[PR11 10k benchmark] seeded 10,000 active indexes + 9 non-active records in {:.2?}",
            seed_started.elapsed()
        );

        // (a) Zero matches in a 10,000-index bucket — even under a strict 32-object scan budget!
        let zero_started = Instant::now();
        let (zero_res, zero_obs) = observe_list_indexes_scan_for_test(
            &handle,
            with_list_indexes_scan_budget_for_test(
                &handle,
                16,
                32,
                fixture.execute(Request::ListIndexes(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket,
                        "prefix": "nomatch-",
                        "maxResults": 50
                    }))
                    .unwrap(),
                )),
            ),
        )
        .await;
        let zero_latency = zero_started.elapsed();
        let Response::ListIndexes(zero_out) = zero_res.expect("zero-match prefix never triggers 503") else {
            panic!("expected ListIndexes output");
        };
        assert!(zero_out.indexes.is_empty());
        assert!(zero_out.next_token.is_none());
        assert_eq!(zero_obs.catalog_pages_fetched, 1, "zero-match prefix must seek in 1 catalog page");
        assert_eq!(zero_obs.backend_list_calls, 1);
        assert_eq!(zero_obs.backend_raw_objects_scanned, 0);
        assert_eq!(zero_obs.catalog_entries_listed, 0);
        assert_eq!(zero_obs.indexes_opened, 0);
        eprintln!(
            "[PR11 10k benchmark] (a) zero-match (`nomatch-`): catalog_pages={}, raw_objects={}, entries_listed={}, first_page_latency={:.2?}",
            zero_obs.catalog_pages_fetched, zero_obs.backend_raw_objects_scanned, zero_obs.catalog_entries_listed, zero_latency
        );

        // Protocol-valid prefixes that cannot match any valid index name return empty in 1 catalog page
        // without issuing any backend object-list call.
        for non_index_prefix in [
            ".",
            "..",
            "../escape",
            "bg-0000/table-entry.json",
            "UPPER",
            "-dash",
            &format!("{}-", "a".repeat(62)),
        ] {
            let (out, obs, _) =
                execute_observed_list_indexes(&fixture, &handle, &bucket, Some(non_index_prefix), Some(10), None).await;
            assert!(out.indexes.is_empty(), "non-index prefix {non_index_prefix:?} must return empty");
            assert!(out.next_token.is_none());
            assert_eq!(obs.catalog_pages_fetched, 1);
            assert_eq!(obs.backend_list_calls, 0);
            assert_eq!(obs.backend_raw_objects_scanned, 0);
            assert_eq!(obs.catalog_entries_listed, 0);
        }

        // Dense small-page queries (`maxResults = 1`, both unfiltered and prefixed) keep backend
        // listings bounded to `<= 64` raw keys (1 backend call, 64 raw objects).
        let entries_prefix = paths.table_entries_prefix(&storage_bucket, &namespace);
        for (dense_prefix, expected_first) in [(None, "bg-0000"), (Some("large-"), "large-0000")] {
            let ((dense_out, dense_obs, _), backend_obs) = observe_ecstore_catalog_list_objects_page_for_test(
                RUSTFS_META_BUCKET,
                &entries_prefix,
                execute_observed_list_indexes(&fixture, &handle, &bucket, dense_prefix, Some(1), None),
            )
            .await;
            assert_eq!(dense_out.indexes.len(), 1);
            assert_eq!(dense_out.indexes[0].index_name, expected_first);
            assert!(dense_out.next_token.is_some());
            assert_eq!(backend_obs.list_calls, 1);
            assert!(
                backend_obs.raw_objects_listed <= 64,
                "dense maxResults=1 query must stay <= 64 raw backend keys, got {}",
                backend_obs.raw_objects_listed
            );
            assert_eq!(backend_obs.raw_objects_listed, 64);
            assert_eq!(backend_obs.requested_limits, vec![64]);
            assert_eq!(dense_obs.backend_list_calls, backend_obs.list_calls);
            assert_eq!(dense_obs.backend_raw_objects_scanned, backend_obs.raw_objects_listed);
        }

        // (b) Match only at the very end of the 10,000-entry directory (`zzz-tail-*`) —
        //     skips `zzz-tail-0000-deleted`, `zzz-tail-0001-pending`, `zzz-tail-0002-uncommitted`,
        //     returns `zzz-tail-9999` in 1 catalog page without scanning 9,999 preceding indexes!
        let tail_started = Instant::now();
        let (tail_res, tail_obs) = observe_list_indexes_scan_for_test(
            &handle,
            with_list_indexes_scan_budget_for_test(
                &handle,
                16,
                32,
                fixture.execute(Request::ListIndexes(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket,
                        "prefix": "zzz-tail-",
                        "maxResults": 50
                    }))
                    .unwrap(),
                )),
            ),
        )
        .await;
        let tail_latency = tail_started.elapsed();
        let Response::ListIndexes(tail_out) = tail_res.expect("tail-only prefix never triggers 503") else {
            panic!("expected ListIndexes output");
        };
        assert_eq!(
            tail_out
                .indexes
                .iter()
                .map(|item| item.index_name.as_str())
                .collect::<Vec<_>>(),
            vec!["zzz-tail-9999"]
        );
        assert!(tail_out.next_token.is_none());
        assert_eq!(tail_obs.catalog_pages_fetched, 1, "tail-only prefix must seek directly in 1 catalog page");
        assert_eq!(tail_obs.backend_list_calls, 1);
        assert_eq!(tail_obs.backend_raw_objects_scanned, 4);
        assert_eq!(tail_obs.catalog_entries_listed, 1);
        assert_eq!(tail_obs.indexes_opened, 1);
        eprintln!(
            "[PR11 10k benchmark] (b) tail-only (`zzz-tail-`): catalog_pages={}, entries_listed={}, first_page_latency={:.2?}",
            tail_obs.catalog_pages_fetched, tail_obs.catalog_entries_listed, tail_latency
        );

        // (d) Exact single-page match (`exact-*`, 25 active matches + 3 non-active records, maxResults = 25):
        //     returns all 25 active items in 1 response with `nextToken == None` and 1 catalog page!
        let (exact_out, exact_obs, exact_latency) =
            execute_observed_list_indexes(&fixture, &handle, &bucket, Some("exact-"), Some(25), None).await;
        assert_eq!(exact_out.indexes.len(), 25);
        assert!(
            exact_out.next_token.is_none(),
            "exact single-page match must not emit a trailing nextToken"
        );
        assert_eq!(exact_obs.catalog_pages_fetched, 1);
        assert_eq!(exact_obs.catalog_entries_listed, 25);
        let actual_exact: BTreeSet<_> = exact_out.indexes.into_iter().map(|item| item.index_name).collect();
        assert_eq!(actual_exact, expected_exact);
        eprintln!(
            "[PR11 10k benchmark] (d) exact-page (`exact-`, 25/25): catalog_pages={}, entries_listed={}, first_page_latency={:.2?}",
            exact_obs.catalog_pages_fetched, exact_obs.catalog_entries_listed, exact_latency
        );

        // (e) Multi-page match (`multi-*`, 75 active matches + 3 non-active records, maxResults = 30 -> 30 + 30 + 15):
        let mut multi_seen = Vec::with_capacity(75);
        let mut multi_token: Option<String> = None;
        let mut multi_page_sizes = Vec::new();
        let mut multi_page_latencies = Vec::new();
        let mut multi_total_catalog_pages = 0usize;
        loop {
            let (out, obs, latency) =
                execute_observed_list_indexes(&fixture, &handle, &bucket, Some("multi-"), Some(30), multi_token.as_deref()).await;
            assert_eq!(obs.catalog_pages_fetched, 1, "each multi-page step must fetch 1 catalog page");
            multi_total_catalog_pages += obs.catalog_pages_fetched;
            multi_page_sizes.push(out.indexes.len());
            multi_page_latencies.push(latency);
            multi_seen.extend(out.indexes.into_iter().map(|item| item.index_name));
            multi_token = out.next_token;
            if multi_token.is_none() {
                break;
            }
        }
        assert_eq!(multi_page_sizes, vec![30, 30, 15]);
        assert_eq!(multi_total_catalog_pages, 3);
        assert_eq!(multi_seen.len(), 75, "multi-page traversal must have zero duplicates");
        let multi_unique: BTreeSet<_> = multi_seen.into_iter().collect();
        assert_eq!(multi_unique, expected_multi, "multi-page traversal must have zero omissions");
        eprintln!(
            "[PR11 10k benchmark] (e) multi-page (`multi-`, 30+30+15): total_catalog_pages={}, first_page_latency={:.2?}, continuation_latencies={:?}",
            multi_total_catalog_pages,
            multi_page_latencies[0],
            &multi_page_latencies[1..]
        );

        // (c) Large match set (`large-*`, 2,500 active matches out of 10,000, maxResults = 500 -> 5 pages of 500):
        let mut large_seen = Vec::with_capacity(2_500);
        let mut large_token: Option<String> = None;
        let mut large_page_sizes = Vec::new();
        let mut large_page_latencies = Vec::new();
        let mut large_total_catalog_pages = 0usize;
        loop {
            let (out, obs, latency) =
                execute_observed_list_indexes(&fixture, &handle, &bucket, Some("large-"), Some(500), large_token.as_deref())
                    .await;
            assert_eq!(obs.catalog_pages_fetched, 1, "each 500-item large-prefix page must fetch 1 catalog page");
            large_total_catalog_pages += obs.catalog_pages_fetched;
            large_page_sizes.push(out.indexes.len());
            large_page_latencies.push(latency);
            large_seen.extend(out.indexes.into_iter().map(|item| item.index_name));
            large_token = out.next_token;
            if large_token.is_none() {
                break;
            }
        }
        assert_eq!(large_page_sizes, vec![500, 500, 500, 500, 500]);
        assert_eq!(large_total_catalog_pages, 5);
        assert_eq!(large_seen.len(), 2_500, "large-prefix traversal must have zero duplicates");
        let large_unique: BTreeSet<_> = large_seen.into_iter().collect();
        assert_eq!(large_unique, expected_large, "large-prefix traversal must have zero omissions");
        eprintln!(
            "[PR11 10k benchmark] (c) large-match (`large-`, 2500 items / 5 pages): total_catalog_pages={}, first_page_latency={:.2?}, avg_continuation_latency={:.2?}",
            large_total_catalog_pages,
            large_page_latencies[0],
            large_page_latencies[1..].iter().sum::<Duration>() / 4
        );

        // Full static 10,000-index dataset traversal (prefixed partition union + unprefixed 10,000-item walk):
        // zero duplicates, zero omissions, zero non-active leaks!
        let mut unprefixed_seen = Vec::with_capacity(10_000);
        let mut unprefixed_token: Option<String> = None;
        let mut unprefixed_catalog_pages = 0usize;
        let full_walk_started = Instant::now();
        loop {
            let (out, obs, _) =
                execute_observed_list_indexes(&fixture, &handle, &bucket, None, Some(500), unprefixed_token.as_deref()).await;
            unprefixed_catalog_pages += obs.catalog_pages_fetched;
            unprefixed_seen.extend(out.indexes.into_iter().map(|item| item.index_name));
            unprefixed_token = out.next_token;
            if unprefixed_token.is_none() {
                break;
            }
        }
        assert_eq!(
            unprefixed_seen.len(),
            10_000,
            "full static 10k dataset traversal must have zero duplicates"
        );
        let unprefixed_unique: BTreeSet<_> = unprefixed_seen.into_iter().collect();
        assert_eq!(
            unprefixed_unique, expected_all_active,
            "full static 10k dataset traversal must have zero omissions and zero non-active leaks"
        );
        eprintln!(
            "[PR11 10k benchmark] full 10,000-index static traversal: total_catalog_pages={}, total_elapsed={:.2?}",
            unprefixed_catalog_pages,
            full_walk_started.elapsed()
        );
    });
}

#[test]
#[serial_test::serial]
fn vector_list_indexes_prefix_token_security_isolation_and_lifecycle_transitions() {
    run_large_stack_test("vector-pr11-list-indexes-security-isolation", || async {
        let fixture = Fixture::new().await;
        let bucket_a = format!("vectors-pr11-sec-a-{}", Uuid::new_v4().simple());
        let bucket_b = format!("vectors-pr11-sec-b-{}", Uuid::new_v4().simple());
        create_vector_bucket(&fixture, &bucket_a).await;
        create_vector_bucket(&fixture, &bucket_b).await;

        // Include `-`, `.`, exact prefix stem, and alphanumeric suffix to exercise
        // `-` (0x2D) < `.` (0x2E) < `/` (0x2F) < `0` (0x30) catalog path ordering!
        for bucket in [&bucket_a, &bucket_b] {
            for name in ["item", "item-1", "item.1", "item0", "other-1"] {
                fixture
                    .execute(create_index_request(bucket, name))
                    .await
                    .expect("create index");
            }
        }

        // Page 1 on `bucket_a` with `prefix = "item"`, `maxResults = 1` -> `["item-1"]` + `token_a`.
        let Response::ListIndexes(first_a) = fixture
            .execute(Request::ListIndexes(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket_a,
                    "prefix": "item",
                    "maxResults": 1
                }))
                .unwrap(),
            ))
            .await
            .expect("first page on bucket_a")
        else {
            panic!("expected ListIndexes output");
        };
        assert_eq!(first_a.indexes.len(), 1);
        assert_eq!(first_a.indexes[0].index_name, "item-1");
        let token_a = first_a.next_token.expect("continuation token on bucket_a");

        // 1. Cross-bucket token reuse and cross-operation token reuse must be rejected with 400 ValidationException.
        assert_eq!(
            fixture
                .execute(Request::ListIndexes(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_b,
                        "prefix": "item",
                        "maxResults": 10,
                        "nextToken": token_a
                    }))
                    .unwrap(),
                ))
                .await
                .expect_err("cross-bucket token reuse must fail")
                .code(),
            ErrorCode::Validation
        );
        assert_eq!(
            fixture
                .execute(Request::ListVectorBuckets(
                    serde_json::from_value(json!({
                        "prefix": "item",
                        "nextToken": token_a
                    }))
                    .unwrap(),
                ))
                .await
                .expect_err("cross-operation token reuse must fail")
                .code(),
            ErrorCode::Validation
        );

        // 2. Changing, narrowing, widening, or omitting `prefix` with an existing token must be rejected,
        //    and adding `prefix` to an unprefixed token must also be rejected.
        for bad_request in [
            json!({"vectorBucketName": bucket_a, "prefix": "item-", "nextToken": token_a}),
            json!({"vectorBucketName": bucket_a, "prefix": "ite", "nextToken": token_a}),
            json!({"vectorBucketName": bucket_a, "prefix": "other", "nextToken": token_a}),
            json!({"vectorBucketName": bucket_a, "prefix": "UPPER", "nextToken": token_a}),
            json!({"vectorBucketName": bucket_a, "nextToken": token_a}),
        ] {
            assert_eq!(
                fixture
                    .execute(Request::ListIndexes(serde_json::from_value(bad_request).unwrap()))
                    .await
                    .expect_err("mutating prefix on prefixed token must fail")
                    .code(),
                ErrorCode::Validation
            );
        }

        let Response::ListIndexes(unprefixed_first) = fixture
            .execute(Request::ListIndexes(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket_a,
                    "maxResults": 1
                }))
                .unwrap(),
            ))
            .await
            .expect("unprefixed first page")
        else {
            panic!("expected ListIndexes output");
        };
        assert_eq!(unprefixed_first.indexes[0].index_name, "item-1");
        let unprefixed_token = unprefixed_first.next_token.expect("unprefixed token");
        assert_eq!(
            fixture
                .execute(Request::ListIndexes(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_a,
                        "prefix": "item",
                        "nextToken": unprefixed_token
                    }))
                    .unwrap(),
                ))
                .await
                .expect_err("adding prefix to unprefixed token must fail")
                .code(),
            ErrorCode::Validation
        );

        // 3. Caller identity & current authorization are re-verified on every continuation page.
        let other_caller = Fixture::new().await;
        assert_eq!(
            other_caller
                .execute(Request::ListIndexes(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_a,
                        "prefix": "item",
                        "nextToken": token_a
                    }))
                    .unwrap(),
                ))
                .await
                .expect_err("different caller principal must not reuse pagination token")
                .code(),
            ErrorCode::Validation
        );

        fixture
            .set_statements(json!([
                {"Effect": "Deny", "Action": "s3vectors:ListIndexes", "Resource": "*"}
            ]))
            .await;
        assert_eq!(
            fixture
                .execute(Request::ListIndexes(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_a,
                        "prefix": "item",
                        "nextToken": token_a
                    }))
                    .unwrap(),
                ))
                .await
                .expect_err("revoked ListIndexes authorization must fail continuation")
                .code(),
            ErrorCode::AccessDenied
        );
        fixture
            .set_statements(json!([
                {"Effect": "Allow", "Action": "s3vectors:*", "Resource": "*"},
                {"Effect": "Deny", "Action": "s3:*", "Resource": "*"}
            ]))
            .await;

        // 4. Last item of previous page (`item-1`) deleted before continuation:
        //    continuation advances cleanly from `item-1`'s lexical position with zero duplicates/omissions.
        fixture
            .execute(delete_index_request(&bucket_a, "item-1"))
            .await
            .expect("delete anchor index item-1");
        let Response::ListIndexes(after_anchor_delete) = fixture
            .execute(Request::ListIndexes(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket_a,
                    "prefix": "item",
                    "maxResults": 10,
                    "nextToken": token_a
                }))
                .unwrap(),
            ))
            .await
            .expect("continuation after anchor delete succeeds")
        else {
            panic!("expected ListIndexes output");
        };
        assert_eq!(
            after_anchor_delete
                .indexes
                .iter()
                .map(|item| item.index_name.as_str())
                .collect::<Vec<_>>(),
            vec!["item.1", "item", "item0"]
        );
        assert!(after_anchor_delete.next_token.is_none());

        // 5. Last item of previous page (`item-1`) recreated with the same name (new index instance):
        //    reusing the old `token_a` must fail with 400 ValidationException (no cross-instance reuse).
        fixture
            .execute(create_index_request(&bucket_a, "item-1"))
            .await
            .expect("recreate index item-1 with new table_id");
        assert_eq!(
            fixture
                .execute(Request::ListIndexes(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_a,
                        "prefix": "item",
                        "maxResults": 10,
                        "nextToken": token_a
                    }))
                    .unwrap(),
                ))
                .await
                .expect_err("recreated same-name anchor must invalidate old token")
                .code(),
            ErrorCode::Validation
        );

        // 6. Non-anchor subsequent item (`item.1`) deleted & recreated before continuation:
        //    fresh token anchored at `item-1` returns the recreated `item.1` cleanly once.
        let Response::ListIndexes(fresh_first) = fixture
            .execute(Request::ListIndexes(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket_a,
                    "prefix": "item",
                    "maxResults": 1
                }))
                .unwrap(),
            ))
            .await
            .expect("fresh first page")
        else {
            panic!("expected ListIndexes output");
        };
        assert_eq!(fresh_first.indexes[0].index_name, "item-1");
        let fresh_token = fresh_first.next_token.expect("fresh token");

        fixture
            .execute(delete_index_request(&bucket_a, "item.1"))
            .await
            .expect("delete non-anchor item.1");
        fixture
            .execute(create_index_request(&bucket_a, "item.1"))
            .await
            .expect("recreate non-anchor item.1");

        let Response::ListIndexes(fresh_second) = fixture
            .execute(Request::ListIndexes(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket_a,
                    "prefix": "item",
                    "maxResults": 10,
                    "nextToken": fresh_token
                }))
                .unwrap(),
            ))
            .await
            .expect("continuation across recreated non-anchor item succeeds")
        else {
            panic!("expected ListIndexes output");
        };
        assert_eq!(
            fresh_second
                .indexes
                .iter()
                .map(|item| item.index_name.as_str())
                .collect::<Vec<_>>(),
            vec!["item.1", "item", "item0"]
        );
        assert!(fresh_second.next_token.is_none());

        // 7. Parent bucket deleted & recreated with the exact same public name:
        //    old pagination token bound to the deleted bucket's incarnation must be rejected!
        let ephemeral_bucket = format!("vectors-pr11-recreate-{}", Uuid::new_v4().simple());
        create_vector_bucket(&fixture, &ephemeral_bucket).await;
        let orig_handle = resolve_bucket_handle(&fixture, &ephemeral_bucket).await;
        let backend = EcStoreTableCatalogObjectBackend::new(fixture.app.object_store());
        let paths = crate::table_catalog::test_support::vector_catalog_paths();
        let namespace = index_namespace().expect("indexes namespace");

        // Initialize the original bucket's Catalog parent and seed two active index records in
        // `RUSTFS_META_BUCKET` (leaving the storage bucket physically empty once retired so
        // `DeleteVectorBucket` executes cleanly on `main` before PR 03's async physical GC lands).
        let dummy_list = Request::ListIndexes(
            serde_json::from_value(json!({"vectorBucketName": ephemeral_bucket})).expect("valid ListIndexes"),
        );
        let admitted = fixture.service.admit(fixture.verified(dummy_list)).await.expect("admit");
        let orig_catalog = fixture
            .service
            .catalog(&orig_handle, admitted.reader.clone())
            .await
            .expect("open orig catalog");
        let orig_lifecycle = fixture
            .service
            .buckets()
            .acquire_bucket_handle_guard(&orig_handle)
            .await
            .expect("orig lifecycle guard");
        orig_catalog
            .ensure_vector_catalog_parent(&orig_handle, Arc::new(orig_lifecycle))
            .await
            .expect("ensure orig catalog parent");

        let handle_a = resolve_bucket_handle(&fixture, &bucket_a).await;
        let template_obj = backend
            .read_object(
                RUSTFS_META_BUCKET,
                &paths.table_entry_path(handle_a.storage_bucket_id().as_str(), &namespace, &CatalogName::parse("item").unwrap()),
            )
            .await
            .expect("read template TableEntry")
            .expect("template TableEntry exists");
        let template_entry: TableEntry = serde_json::from_slice(&template_obj.data).expect("parse template TableEntry");
        let orig_storage_id = orig_handle.storage_bucket_id().as_str();
        let orig_binding = crate::table_catalog::VectorBucketBindingV1::from_handle(&orig_handle).expect("orig binding");

        let mut seeded_paths = Vec::new();
        for name in ["pref-1", "pref-2"] {
            let mut bytes = clone_seeded_vector_entry(
                std::str::from_utf8(&template_obj.data).expect("utf8"),
                &template_entry.table_id,
                name,
                TableCatalogEntryState::Active,
            );
            let mut entry: TableEntry = serde_json::from_slice(&bytes).expect("parse cloned entry");
            entry.table_bucket = orig_storage_id.to_owned();
            entry.warehouse_location = entry
                .warehouse_location
                .replace(handle_a.storage_bucket_id().as_str(), orig_storage_id);
            entry.vector_head_binding.as_mut().expect("vector head binding").bucket = orig_binding.clone();
            CatalogHead::from_vector_entry(&entry).expect("valid orig bucket TableEntry");
            bytes = serde_json::to_vec(&entry).expect("serialize orig bucket TableEntry");
            let path = paths.table_entry_path(orig_storage_id, &namespace, &CatalogName::parse(name).unwrap());
            backend
                .put_object(RUSTFS_META_BUCKET, &path, bytes, TableCatalogPutPrecondition::IfAbsent)
                .await
                .expect("seed active index in original bucket");
            seeded_paths.push(path);
        }

        let Response::ListIndexes(orig_page) = fixture
            .execute(Request::ListIndexes(
                serde_json::from_value(json!({
                    "vectorBucketName": ephemeral_bucket,
                    "prefix": "pref-",
                    "maxResults": 1
                }))
                .unwrap(),
            ))
            .await
            .expect("first page on original bucket")
        else {
            panic!("expected ListIndexes output");
        };
        assert_eq!(orig_page.indexes.len(), 1);
        assert_eq!(orig_page.indexes[0].index_name, "pref-1");
        let old_bucket_token = orig_page.next_token.expect("token from original bucket incarnation");

        for path in &seeded_paths {
            backend
                .delete_object(RUSTFS_META_BUCKET, path)
                .await
                .expect("retire index catalog entry before bucket delete");
        }
        fixture
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": ephemeral_bucket})).unwrap(),
            ))
            .await
            .expect("DeleteVectorBucket on original bucket succeeds");

        create_vector_bucket(&fixture, &ephemeral_bucket).await;
        let recreated_handle = resolve_bucket_handle(&fixture, &ephemeral_bucket).await;
        assert_ne!(
            orig_handle.incarnation(),
            recreated_handle.incarnation(),
            "recreated same-name bucket must have a distinct incarnation"
        );
        for name in ["pref-1", "pref-2"] {
            fixture
                .execute(create_index_request(&ephemeral_bucket, name))
                .await
                .expect("create same-name index in recreated bucket");
        }

        let recreated_arn = format!("arn:aws:s3vectors:{}::bucket/{ephemeral_bucket}", fixture.service.region);
        for selector in [
            json!({"vectorBucketName": ephemeral_bucket, "prefix": "pref-", "nextToken": old_bucket_token}),
            json!({"vectorBucketArn": recreated_arn, "prefix": "pref-", "nextToken": old_bucket_token}),
        ] {
            assert_eq!(
                fixture
                    .execute(Request::ListIndexes(serde_json::from_value(selector).unwrap()))
                    .await
                    .expect_err("token from previous bucket incarnation must never read recreated bucket")
                    .code(),
                ErrorCode::Validation
            );
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_list_indexes_sparse_catalog_preserves_production_scan_budget_for_small_pages() {
    run_large_stack_test("vector-pr11-list-indexes-sparse-catalog-small-page-budget", || async {
        assert_eq!(
            LIST_INDEXES_MAX_SCANNED_OBJECTS, 80_000,
            "production ListIndexes scan budget must preserve the 80 * 1,000 raw-object capacity"
        );

        let fixture = Fixture::new().await;
        let bucket = format!("vectors-pr11-sparse-{}", Uuid::new_v4().simple());
        create_vector_bucket(&fixture, &bucket).await;

        // Create the single live index through the full `CreateIndex` pipeline so its dataset
        // manifest and catalog parent state are authentic.
        let active_name = "sparse-zzz-active";
        fixture
            .execute(create_index_request(&bucket, active_name))
            .await
            .expect("create single active index");

        let handle = resolve_bucket_handle(&fixture, &bucket).await;
        let storage_bucket = handle.storage_bucket_id().as_str().to_owned();
        let namespace = index_namespace().expect("indexes namespace");
        let paths = crate::table_catalog::test_support::vector_catalog_paths();
        let entries_prefix = paths.table_entries_prefix(&storage_bucket, &namespace);
        let backend = EcStoreTableCatalogObjectBackend::new(fixture.app.object_store());

        let active_path = paths.table_entry_path(&storage_bucket, &namespace, &CatalogName::parse(active_name).unwrap());
        let active_obj = backend
            .read_object(RUSTFS_META_BUCKET, &active_path)
            .await
            .expect("read active TableEntry")
            .expect("active TableEntry exists");
        let active_entry: TableEntry = serde_json::from_slice(&active_obj.data).expect("parse active TableEntry");
        let template_table_id = active_entry.table_id.clone();
        let template_json = String::from_utf8(active_obj.data).expect("UTF-8 TableEntry JSON");

        // Populate 5,400 leading skipped catalog objects inside `sparse-` (well past the 5,120 = 80 * 64
        // raw-object limit that previously triggered 503 on `maxResults = 1`), followed by the 1 active
        // index `sparse-zzz-active`, plus 60 trailing skipped objects inside `sparse-` and 60 trailing
        // skipped objects outside `sparse-`:
        // - `sparse-skip-0000` .. `sparse-skip-1799`: 1,800 `Deleting` `table-entry.json`
        // - `sparse-skip-1800` .. `sparse-skip-3599`: 1,800 `Deleted` `table-entry.json`
        // - `sparse-skip-3600` .. `sparse-skip-5399`: 1,800 uncommitted `create-intent.json`
        // - `sparse-zzz-active`:                          2 objects from `CreateIndex` (`create-intent.json` + `Active` `table-entry.json`)
        // - `sparse-zzzz-trail-00` .. `59`:              60 trailing skipped objects inside `sparse-`
        // - `zzz-outside-trail-00` .. `59`:              60 trailing skipped objects outside `sparse-`
        // Total raw catalog objects under `sparse-` = 5,462; total raw catalog objects overall = 5,522.
        let mut skipped_objects_to_seed: Vec<(String, Vec<u8>)> = Vec::with_capacity(5_520);
        for i in 0..5_400usize {
            let name = format!("sparse-skip-{i:04}");
            match i / 1_800 {
                0 => {
                    let path = paths.table_entry_path(&storage_bucket, &namespace, &CatalogName::parse(&name).unwrap());
                    let bytes =
                        clone_seeded_vector_entry(&template_json, &template_table_id, &name, TableCatalogEntryState::Deleting);
                    skipped_objects_to_seed.push((path, bytes));
                }
                1 => {
                    let path = paths.table_entry_path(&storage_bucket, &namespace, &CatalogName::parse(&name).unwrap());
                    let bytes =
                        clone_seeded_vector_entry(&template_json, &template_table_id, &name, TableCatalogEntryState::Deleted);
                    skipped_objects_to_seed.push((path, bytes));
                }
                _ => {
                    let path = format!("{entries_prefix}{name}/create-intent.json");
                    skipped_objects_to_seed.push((path, b"{\"uncommitted\":true}".to_vec()));
                }
            }
        }
        for (stem, count) in [("sparse-zzzz-trail", 60usize), ("zzz-outside-trail", 60usize)] {
            for i in 0..count {
                let name = format!("{stem}-{i:02}");
                match i % 3 {
                    0 => {
                        let path = paths.table_entry_path(&storage_bucket, &namespace, &CatalogName::parse(&name).unwrap());
                        let bytes = clone_seeded_vector_entry(
                            &template_json,
                            &template_table_id,
                            &name,
                            TableCatalogEntryState::Deleting,
                        );
                        skipped_objects_to_seed.push((path, bytes));
                    }
                    1 => {
                        let path = paths.table_entry_path(&storage_bucket, &namespace, &CatalogName::parse(&name).unwrap());
                        let bytes =
                            clone_seeded_vector_entry(&template_json, &template_table_id, &name, TableCatalogEntryState::Deleted);
                        skipped_objects_to_seed.push((path, bytes));
                    }
                    _ => {
                        let path = format!("{entries_prefix}{name}/create-intent.json");
                        skipped_objects_to_seed.push((path, b"{\"uncommitted\":true}".to_vec()));
                    }
                }
            }
        }
        assert_eq!(skipped_objects_to_seed.len(), 5_520);

        futures::stream::iter(skipped_objects_to_seed.into_iter().map(|(path, bytes)| {
            let backend = backend.clone();
            async move {
                backend
                    .put_object(RUSTFS_META_BUCKET, &path, bytes, TableCatalogPutPrecondition::IfAbsent)
                    .await
                    .expect("seed sparse non-active catalog object");
            }
        }))
        .buffer_unordered(64)
        .collect::<Vec<_>>()
        .await;

        // Keep ECStore I/O speed independent of the raw-object budget assertions.
        let request = Request::ListIndexes(
            serde_json::from_value(json!({
                "vectorBucketName": bucket,
                "maxResults": 1
            }))
            .unwrap(),
        );
        let (expired, observation) = observe_list_indexes_scan_for_test(
            &handle,
            with_list_indexes_scan_time_for_test(&handle, Duration::from_secs(15), None, fixture.execute(request)),
        )
        .await;
        assert_eq!(expired.expect_err("scan deadline reached").code(), ErrorCode::ServiceUnavailable);
        assert_eq!(observation.backend_list_calls, 0);

        // 1. Production-limit unfiltered request (`prefix = None`, `maxResults = 1`):
        //    starts with a 64-object scan, ramps to 1,000-object pages upon skipping tombstones,
        //    returns `sparse-zzz-active`, and finishes in one response with `nextToken = None`!
        let ((unfiltered_out, unfiltered_obs, _), unfiltered_backend_obs) = observe_ecstore_catalog_list_objects_page_for_test(
            RUSTFS_META_BUCKET,
            &entries_prefix,
            with_list_indexes_scan_time_for_test(
                &handle,
                Duration::ZERO,
                None,
                execute_observed_list_indexes(&fixture, &handle, &bucket, None, Some(1), None),
            ),
        )
        .await;
        assert_eq!(
            unfiltered_out
                .indexes
                .iter()
                .map(|item| item.index_name.as_str())
                .collect::<Vec<_>>(),
            vec![active_name]
        );
        assert!(
            unfiltered_out.next_token.is_none(),
            "unfiltered maxResults=1 over 5,521 skipped objects + 1 active index must finish with no continuation token"
        );
        assert_eq!(unfiltered_backend_obs.raw_objects_listed, 5_522);
        assert_eq!(unfiltered_backend_obs.list_calls, 7);
        assert_eq!(
            unfiltered_backend_obs.requested_limits,
            vec![64, 1_000, 1_000, 1_000, 1_000, 1_000, 1_000]
        );
        assert_eq!(unfiltered_obs.backend_raw_objects_scanned, unfiltered_backend_obs.raw_objects_listed);
        assert_eq!(unfiltered_obs.backend_list_calls, unfiltered_backend_obs.list_calls);
        assert_eq!(unfiltered_obs.catalog_entries_listed, 1);
        assert_eq!(unfiltered_obs.indexes_opened, 1);

        // 2. Production-limit prefixed request (`prefix = Some("sparse-")`, `maxResults = 1`):
        //    returns `sparse-zzz-active`, finishes with `nextToken = None`, and stops at the `sparse-`
        //    upper bound without listing the 60 `zzz-outside-trail-*` objects!
        let ((prefixed_out, prefixed_obs, _), prefixed_backend_obs) = observe_ecstore_catalog_list_objects_page_for_test(
            RUSTFS_META_BUCKET,
            &entries_prefix,
            with_list_indexes_scan_time_for_test(
                &handle,
                Duration::ZERO,
                None,
                execute_observed_list_indexes(&fixture, &handle, &bucket, Some("sparse-"), Some(1), None),
            ),
        )
        .await;
        assert_eq!(
            prefixed_out
                .indexes
                .iter()
                .map(|item| item.index_name.as_str())
                .collect::<Vec<_>>(),
            vec![active_name]
        );
        assert!(
            prefixed_out.next_token.is_none(),
            "prefixed maxResults=1 over 5,461 matching skipped objects + 1 active index must finish with no continuation token"
        );
        assert_eq!(prefixed_backend_obs.raw_objects_listed, 5_462);
        assert_eq!(prefixed_backend_obs.list_calls, 7);
        assert_eq!(prefixed_backend_obs.requested_limits, vec![64, 1_000, 1_000, 1_000, 1_000, 1_000, 1_000]);
        assert_eq!(prefixed_obs.backend_raw_objects_scanned, prefixed_backend_obs.raw_objects_listed);
        assert_eq!(prefixed_obs.backend_list_calls, prefixed_backend_obs.list_calls);
        assert_eq!(prefixed_obs.catalog_entries_listed, 1);
        assert_eq!(prefixed_obs.indexes_opened, 1);

        // 3. Exceeding the raw-object scan budget (with production initial=64 and ramped=1,000 page
        //    sizes) clamps the final backend page to the remaining budget and fails boundedly with 503!
        for maybe_prefix in [None, Some("sparse-")] {
            let mut payload = json!({
                "vectorBucketName": bucket,
                "maxResults": 1
            });
            if let Some(prefix) = maybe_prefix {
                payload["prefix"] = json!(prefix);
            }
            let ((capped_res, capped_obs), capped_backend_obs) = observe_ecstore_catalog_list_objects_page_for_test(
                RUSTFS_META_BUCKET,
                &entries_prefix,
                observe_list_indexes_scan_for_test(
                    &handle,
                    with_list_indexes_scan_time_for_test(
                        &handle,
                        Duration::ZERO,
                        Some(5_300),
                        fixture.execute(Request::ListIndexes(serde_json::from_value(payload).unwrap())),
                    ),
                ),
            )
            .await;
            let err = capped_res.expect_err("exceeding raw-object scan budget must fail boundedly with 503");
            assert_eq!(err.code(), ErrorCode::ServiceUnavailable);
            assert_eq!(capped_backend_obs.raw_objects_listed, 5_300);
            assert_eq!(capped_backend_obs.list_calls, 7);
            assert_eq!(capped_backend_obs.requested_limits, vec![64, 1_000, 1_000, 1_000, 1_000, 1_000, 236]);
            assert_eq!(capped_obs.backend_raw_objects_scanned, 5_300);
            assert_eq!(capped_obs.backend_list_calls, 7);
        }
    });
}
