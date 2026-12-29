// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::vector::{
    protocol::{ErrorCode, Request, Response, dto},
    service::{VectorExecution, VectorServiceError},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::atomic::{AtomicIsize, Ordering as AllocOrdering},
};

struct TrackingTestAllocator;

static TEST_ALLOC_LIVE_BYTES: AtomicIsize = AtomicIsize::new(0);
static TEST_ALLOC_WINDOW_PEAK_BYTES: AtomicIsize = AtomicIsize::new(0);

impl TrackingTestAllocator {
    fn record_delta(delta: isize) {
        if delta > 0 {
            let next = TEST_ALLOC_LIVE_BYTES.fetch_add(delta, AllocOrdering::Relaxed) + delta;
            let mut peak = TEST_ALLOC_WINDOW_PEAK_BYTES.load(AllocOrdering::Relaxed);
            while next > peak {
                match TEST_ALLOC_WINDOW_PEAK_BYTES.compare_exchange_weak(
                    peak,
                    next,
                    AllocOrdering::Relaxed,
                    AllocOrdering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(observed) => peak = observed,
                }
            }
        } else if delta < 0 {
            TEST_ALLOC_LIVE_BYTES.fetch_sub(-delta, AllocOrdering::Relaxed);
        }
    }

    fn live_bytes() -> isize {
        TEST_ALLOC_LIVE_BYTES.load(AllocOrdering::SeqCst)
    }

    fn reset_window_peak() -> isize {
        let current = Self::live_bytes();
        TEST_ALLOC_WINDOW_PEAK_BYTES.store(current, AllocOrdering::SeqCst);
        current
    }

    fn window_peak_bytes() -> isize {
        TEST_ALLOC_WINDOW_PEAK_BYTES.load(AllocOrdering::SeqCst)
    }
}

// SAFETY: Every method delegates directly to `std::alloc::System` with identical `ptr`,
// `layout`, and `new_size` arguments, updating only lock-free atomic byte counters on success.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for TrackingTestAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::alloc` preconditions for `layout`.
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            Self::record_delta(isize::try_from(layout.size()).unwrap_or(isize::MAX));
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        // SAFETY: Caller upholds `GlobalAlloc::alloc_zeroed` preconditions for `layout`.
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            Self::record_delta(isize::try_from(layout.size()).unwrap_or(isize::MAX));
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: `ptr` and `layout` originate from this allocator per `GlobalAlloc::dealloc`.
        unsafe { System.dealloc(ptr, layout) };
        Self::record_delta(-isize::try_from(layout.size()).unwrap_or(isize::MAX));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // SAFETY: `ptr`, `layout`, and `new_size` uphold `GlobalAlloc::realloc` preconditions.
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() {
            let old = isize::try_from(layout.size()).unwrap_or(isize::MAX);
            let new = isize::try_from(new_size).unwrap_or(isize::MAX);
            Self::record_delta(new.saturating_sub(old));
        }
        new_ptr
    }
}

#[global_allocator]
static TEST_GLOBAL_ALLOCATOR: TrackingTestAllocator = TrackingTestAllocator;

fn query(token: Option<String>) -> Request {
    Request::QueryVectors(dto::QueryVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        top_k: 205,
        query_texts: None,
        return_scores: None,
        query_vector: Some(dto::VectorData { float32: vec![0.0; 3] }),
        filter: None,
        query_mode: Some(dto::IndexMode::Enhanced),
        return_metadata: Some(true),
        return_distance: Some(true),
        next_token: token,
    })
}

fn put(rows: impl IntoIterator<Item = (u16, f32)>) -> Request {
    Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: rows
            .into_iter()
            .map(|(ordinal, value)| dto::PutInputVector {
                key: format!("row-{ordinal:03}"),
                data: dto::VectorData {
                    float32: vec![value, 0.0, 0.0],
                },
                metadata: Some(serde_json::json!({"value": value})),
            })
            .collect(),
    })
}

async fn populated() -> (CatalogFixture, ServiceRequestFixture) {
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    let Request::CreateIndex(input) = &mut context.request else {
        panic!("create Index");
    };
    input.distance_metric = dto::DistanceMetric::Euclidean;
    execute(&fixture, &context).await.unwrap();
    context.request = put((0..205).map(|ordinal| (ordinal, f32::from(ordinal))));
    execute(&fixture, &context).await.unwrap();
    (fixture, context)
}

fn key_query() -> Request {
    let Request::QueryVectors(mut input) = query(None) else { unreachable!() };
    input.query_vector = None;
    Request::QueryVectors(input)
}

#[tokio::test]
async fn query_by_key_reopens_the_current_snapshot_and_rejects_stale_continuations() {
    use crate::vector::pagination::PaginationError;
    let (fixture, mut context) = populated().await;
    context.request = key_query();
    let source = "row-000";
    let first = index_service(&fixture)
        .query_by_key(&context, source.into(), 1, None)
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&first).unwrap(),
        serde_json::json!({
            "distanceMetric": "euclidean",
            "matches": [{"key": source, "distance": 0.0, "metadata": {"value": 0.0}}]
        })
    );
    let encoded = serde_json::to_string(&first.next.unwrap()).unwrap();
    assert!(!encoded.contains(source));
    let cursor: crate::vector::service::by_key::QueryCursor = serde_json::from_str(&encoded).unwrap();
    let service = index_service(&fixture);
    let second = service
        .query_by_key(&context, source.into(), 500, Some(cursor.clone()))
        .await
        .unwrap();
    assert!(second.next.is_none());
    assert_eq!(second.matches.len(), 204);
    let rows = serde_json::to_value(&second.matches).unwrap();
    for i in 1..=204_usize {
        assert_eq!(rows[i - 1]["key"], format!("row-{i:03}"));
    }

    for size in [0, 501, usize::MAX] {
        assert!(matches!(service.query_by_key(&context, source.into(), size, None).await,
            Err(VectorServiceError::Protocol(error)) if error.code() == ErrorCode::Validation));
    }
    let calls = context.managed_calls.load(AllocOrdering::SeqCst);
    context.deny = true;
    assert!(matches!(service.query_by_key(&context, source.into(), 10, Some(cursor.clone())).await,
        Err(VectorServiceError::Protocol(error)) if error.code() == ErrorCode::AccessDenied));
    assert_eq!(context.managed_calls.load(AllocOrdering::SeqCst), calls);
    context.deny = false;
    assert!(matches!(
        service
            .query_by_key(&context, "row-001".into(), 10, Some(cursor.clone()))
            .await,
        Err(VectorServiceError::Pagination(PaginationError::InvalidToken))
    ));
    let mut changed = context.clone();
    changed.pagination_principal = "another-user".into();
    assert!(matches!(
        service.query_by_key(&changed, source.into(), 10, Some(cursor.clone())).await,
        Err(VectorServiceError::Pagination(PaginationError::InvalidToken))
    ));

    // Even an overwrite restoring identical values advances the persisted revision.
    context.request = put([(0, 0.0)]);
    execute(&fixture, &context).await.unwrap();
    context.request = key_query();
    assert!(matches!(
        service.query_by_key(&context, source.into(), 10, Some(cursor)).await,
        Err(VectorServiceError::Pagination(PaginationError::InvalidToken))
    ));
}

#[tokio::test]
async fn query_by_key_cannot_resume_after_an_unrelated_write_or_same_name_recreation() {
    use crate::vector::pagination::PaginationError;
    let (fixture, mut context) = populated().await;
    let service = index_service(&fixture);
    for recreate in [false, true] {
        context.request = key_query();
        let first = service.query_by_key(&context, "row-000".into(), 10, None).await.unwrap();
        let cursor = first.next.unwrap();
        if recreate {
            context.request = Request::DeleteIndex(dto::DeleteIndexInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
            });
            execute(&fixture, &context).await.unwrap();
            execute(&fixture, &service_request(&fixture)).await.unwrap();
        } else {
            context.request = put([(250, 250.0)]);
            execute(&fixture, &context).await.unwrap();
        }
        context.request = key_query();
        assert!(matches!(
            service.query_by_key(&context, "row-000".into(), 100, Some(cursor)).await,
            Err(VectorServiceError::Pagination(PaginationError::InvalidToken))
        ));
    }
}

// Reuse the boxed request boundary to bound the multi-page orchestration poll frame.
async fn execute(
    fixture: &CatalogFixture,
    context: &ServiceRequestFixture,
) -> Result<VectorExecution<crate::table_catalog::test_support::TestCatalogObjectBackend>, VectorServiceError> {
    let service = index_service(fixture);
    service_retry_request(&service, context).await
}

async fn query_page(fixture: &CatalogFixture, context: &ServiceRequestFixture) -> dto::QueryVectorsOutput {
    // Each page uses a fresh service instance; only Catalog and object storage are shared.
    let VectorExecution::QueryVectors(page) = execute(fixture, context).await.unwrap() else {
        panic!("query page");
    };
    page.into_output().unwrap()
}

#[tokio::test]
async fn query_pages_reopen_original_snapshot_after_writes_and_repeat_last_page() {
    let (fixture, mut context) = populated().await;
    context.request = query(None);
    let first = query_page(&fixture, &context).await;
    assert_eq!(first.vectors.len(), 100);
    let first_token = first.next_token.clone().unwrap();
    context.request = put([(200, 0.25), (250, 0.5)]);
    execute(&fixture, &context).await.unwrap();
    context.request = Request::DeleteVectors(dto::DeleteVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        keys: vec!["row-201".into()],
    });
    execute(&fixture, &context).await.unwrap();
    context.request = query(Some(first_token));
    let second = query_page(&fixture, &context).await;
    assert_eq!(second.vectors.len(), 100);
    let last_token = second.next_token.clone().unwrap();
    context.request = query(Some(last_token.clone()));
    let third = query_page(&fixture, &context).await;
    assert_eq!(third.vectors.len(), 5);
    assert!(third.next_token.is_none());
    for (ordinal, row) in first.vectors.iter().chain(&second.vectors).chain(&third.vectors).enumerate() {
        assert_eq!(row.key, format!("row-{ordinal:03}"));
        let value = f32::from(u16::try_from(ordinal).unwrap());
        assert_eq!(row.distance, Some(value));
        assert_eq!(row.metadata.as_ref().unwrap()["value"], serde_json::json!(value));
    }
    context.request = query(Some(last_token));
    assert_eq!(query_page(&fixture, &context).await, third);
}

#[tokio::test]
async fn query_tokens_bind_principal_parameters_permissions_and_fixed_expiry() {
    let (fixture, mut context) = populated().await;
    context.request = query(None);
    let first = query_page(&fixture, &context).await;
    let next = first.next_token.unwrap();
    context.request = query(Some(next.clone()));
    let original = context.clone();
    context.pagination_principal = "another-user".into();
    assert_invalid_token(execute(&fixture, &context).await);
    context = original.clone();
    let Request::QueryVectors(input) = &mut context.request else {
        panic!("query");
    };
    input.top_k = 204;
    assert_invalid_token(execute(&fixture, &context).await);
    context = original.clone();
    context.deny = true;
    assert!(matches!(execute(&fixture, &context).await,
        Err(VectorServiceError::Protocol(error)) if error.code() == ErrorCode::AccessDenied));
    context = original.clone();
    context.pagination_now += 899;
    let second = query_page(&fixture, &context).await;
    context.request = query(second.next_token);
    context.pagination_now += 1;
    assert_invalid_token(execute(&fixture, &context).await);
    context = original;
    let Request::QueryVectors(input) = &mut context.request else {
        panic!("query");
    };
    let mut bytes = next.into_bytes();
    let index = bytes.len() - 3;
    bytes[index] = if bytes[index] == b'A' { b'B' } else { b'A' };
    input.next_token = Some(String::from_utf8(bytes).unwrap());
    assert_invalid_token(execute(&fixture, &context).await);
}

fn assert_invalid_token<T>(result: Result<T, VectorServiceError>) {
    assert!(matches!(result, Err(VectorServiceError::Protocol(error)) if error.code() == ErrorCode::Validation));
}

#[tokio::test]
async fn list_pages_keep_snapshot_and_resume_each_segment_without_duplicates() {
    let (fixture, mut context) = populated().await;
    let mut keys = std::collections::BTreeSet::new();
    for segment in 0..3 {
        let mut token = None;
        loop {
            context.request = Request::ListVectors(dto::ListVectorsInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
                max_results: Some(17),
                next_token: token,
                segment_count: Some(3),
                segment_index: Some(segment),
                return_data: Some(true),
                return_metadata: Some(true),
            });
            let VectorExecution::Complete(Response::ListVectors(page)) = execute(&fixture, &context).await.unwrap() else {
                panic!("list page");
            };
            assert!(page.vectors.len() <= 17);
            for row in page.vectors {
                assert!(keys.insert(row.key));
                assert!(row.data.is_some() && row.metadata.is_some());
            }
            token = page.next_token;
            if token.is_none() {
                break;
            }
        }
    }
    assert_eq!(keys.len(), 205);
}

#[tokio::test]
async fn query_token_cannot_resume_after_index_recreation() {
    let (fixture, mut context) = populated().await;
    context.request = query(None);
    let token = query_page(&fixture, &context).await.next_token.unwrap();
    context.request = Request::DeleteIndex(dto::DeleteIndexInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
    });
    execute(&fixture, &context).await.unwrap();
    let creation = service_request(&fixture);
    execute(&fixture, &creation).await.unwrap();
    context.request = query(Some(token));
    assert_invalid_token(execute(&fixture, &context).await);
}

#[tokio::test]
async fn single_page_query_does_not_persist_a_session() {
    use crate::table_catalog::TableCatalogObjectBackend;
    let (fixture, mut context) = populated().await;
    context.request = query(None);
    let Request::QueryVectors(input) = &mut context.request else {
        panic!("query");
    };
    input.top_k = 100;
    let future_size = std::mem::size_of_val(&execute(&fixture, &context));
    assert!(future_size <= 4096, "pagination request orchestration occupies {future_size} bytes");
    let page = query_page(&fixture, &context).await;
    assert!(page.next_token.is_none());
    let objects = fixture
        .backend
        .list_objects(context.bucket.storage_bucket_id().as_str(), ".rustfs-table/")
        .await
        .unwrap();
    assert!(objects.iter().all(|object| !object.contains("/query-results/")));
}

#[tokio::test]
async fn list_pages_allow_dynamic_max_results_and_never_return_empty_segment_pages() {
    let fixture = catalog_fixture().await;
    let mut context = service_request(&fixture);
    execute(&fixture, &context).await.unwrap();
    context.request = Request::PutVectors(dto::PutVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        vectors: (0..18)
            .map(|ordinal| dto::PutInputVector {
                key: format!("seg-{ordinal:02}"),
                data: dto::VectorData {
                    float32: vec![1.0, 2.0, 3.0],
                },
                metadata: Some(serde_json::json!({"private": "p".repeat(80 * 1024)})),
            })
            .collect(),
    });
    execute(&fixture, &context).await.unwrap();

    // Segment 15 of 16 skips 15 x 80 KiB (~1.2 MiB > 1 MiB) unselected rows before its first match;
    // page 1 must still return non-empty vectors rather than an empty page.
    context.request = Request::ListVectors(dto::ListVectorsInput {
        vector_bucket_name: Some("vectors".into()),
        index_name: Some("service-index".into()),
        index_arn: None,
        max_results: Some(10),
        next_token: None,
        segment_count: Some(16),
        segment_index: Some(15),
        return_data: Some(true),
        return_metadata: Some(true),
    });
    let VectorExecution::Complete(Response::ListVectors(seg_page)) = execute(&fixture, &context).await.unwrap() else {
        panic!("segmented ListVectors page");
    };
    assert_eq!(seg_page.vectors.len(), 1);
    assert_eq!(seg_page.vectors[0].key, "seg-15");
    assert!(seg_page.next_token.is_none());

    // Varying maxResults across continuation pages (1 -> 5 -> 500) must return the exact ordered stream.
    let mut collected = Vec::new();
    let mut next_token = None;
    for page_size in [1, 5, 500] {
        context.request = Request::ListVectors(dto::ListVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            max_results: Some(page_size),
            next_token,
            segment_count: None,
            segment_index: None,
            return_data: Some(false),
            return_metadata: Some(false),
        });
        let VectorExecution::Complete(Response::ListVectors(page)) = execute(&fixture, &context).await.unwrap() else {
            panic!("dynamic maxResults page");
        };
        assert!(!page.vectors.is_empty());
        assert!(page.vectors.len() <= usize::try_from(page_size).unwrap());
        collected.extend(page.vectors.into_iter().map(|row| row.key));
        next_token = page.next_token;
        if next_token.is_none() {
            break;
        }
    }
    assert!(next_token.is_none());
    let expected: Vec<_> = (0..18).map(|ordinal| format!("seg-{ordinal:02}")).collect();
    assert_eq!(collected, expected);
}

#[tokio::test]
async fn list_vectors_enforces_exact_sixty_mib_boundary_across_projections_dynamic_max_results_and_sixteen_segments() {
    use crate::vector::engine::LIST_VECTORS_MAX_PROCESSED_BYTES;
    use std::collections::BTreeSet;
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(90), async {
        let fixture = catalog_fixture().await;
        let mut context = service_request(&fixture);
        // Dimension 256 => 1,024 B raw float32 data per vector.
        let Request::CreateIndex(create) = &mut context.request else {
            panic!("expected CreateIndex");
        };
        create.dimension = 256;
        create.distance_metric = dto::DistanceMetric::Euclidean;
        execute(&fixture, &context).await.expect("create 256-D index");

        let vec_256: Vec<f32> = (0..256).map(|i| (i as f32) * 0.00390625).collect();
        // Each 4-digit key `vec-XXXX` is 8 B; `{"private":"..."}` adds 14 B JSON wrapper.
        // Setting blob_len = 98,282 yields exact 8 + 14 + 98,282 = 98,304 B (96 KiB) per record
        // under (returnData=false, returnMetadata=true), and 640 * 98,304 == 62,914,560 == 60 MiB!
        assert_eq!(640 * 98_304, LIST_VECTORS_MAX_PROCESSED_BYTES);
        let base_blob = "p".repeat(98_282);

        // Insert records 0..639 (639 * 98,304 = 62,816,256 B) plus record 639 at 98,303 B => 60 MiB - 1.
        for chunk_start in (0..640_usize).step_by(80) {
            let chunk_end = (chunk_start + 80).min(640);
            let vectors = (chunk_start..chunk_end)
                .map(|ordinal| {
                    let payload = if ordinal == 639 {
                        "p".repeat(98_281)
                    } else {
                        base_blob.clone()
                    };
                    dto::PutInputVector {
                        key: format!("vec-{ordinal:04}"),
                        data: dto::VectorData {
                            float32: vec_256.clone(),
                        },
                        metadata: Some(serde_json::json!({ "private": payload })),
                    }
                })
                .collect();
            context.request = Request::PutVectors(dto::PutVectorsInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
                vectors,
            });
            execute(&fixture, &context).await.expect("put 80-record batch");
        }

        let list_page = |ctx: &mut ServiceRequestFixture,
                         max_results: Option<i32>,
                         next_token: Option<String>,
                         segment_count: Option<i32>,
                         segment_index: Option<i32>,
                         return_data: Option<bool>,
                         return_metadata: Option<bool>| {
            ctx.request = Request::ListVectors(dto::ListVectorsInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
                max_results,
                next_token,
                segment_count,
                segment_index,
                return_data,
                return_metadata,
            });
        };

        // 1. 60 MiB - 1 (62,914,559 B) terminal: all 640 records fit on Page 1 with nextToken = None.
        list_page(&mut context, Some(1000), None, None, None, Some(false), Some(true));
        let VectorExecution::Complete(Response::ListVectors(minus_one)) = execute(&fixture, &context).await.expect("60 MiB - 1")
        else {
            panic!("ListVectors output");
        };
        assert_eq!(minus_one.vectors.len(), 640);
        assert_eq!(minus_one.vectors.first().map(|v| v.key.as_str()), Some("vec-0000"));
        assert_eq!(minus_one.vectors.last().map(|v| v.key.as_str()), Some("vec-0639"));
        assert!(minus_one.next_token.is_none());

        // 2. Exact 60 MiB (62,914,560 B) terminal: overwrite vec-0639 to 98,304 B -> still 1 page, nextToken = None.
        context.request = Request::PutVectors(dto::PutVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            vectors: vec![dto::PutInputVector {
                key: "vec-0639".into(),
                data: dto::VectorData {
                    float32: vec_256.clone(),
                },
                metadata: Some(serde_json::json!({ "private": base_blob })),
            }],
        });
        execute(&fixture, &context).await.expect("overwrite vec-0639 to exact 60 MiB");

        list_page(&mut context, Some(1000), None, None, None, Some(false), Some(true));
        let VectorExecution::Complete(Response::ListVectors(exact_terminal)) =
            execute(&fixture, &context).await.expect("exact 60 MiB terminal")
        else {
            panic!("ListVectors output");
        };
        assert_eq!(exact_terminal.vectors.len(), 640);
        assert!(
            exact_terminal.next_token.is_none(),
            "exact 60 MiB terminal page must never emit a trailing nextToken"
        );

        // 3. Exact 60 MiB prefix followed by a 641st record -> Page 1 [640], Page 2 [1] starting at vec-0640.
        context.request = Request::PutVectors(dto::PutVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            vectors: vec![dto::PutInputVector {
                key: "vec-0640".into(),
                data: dto::VectorData {
                    float32: vec_256.clone(),
                },
                metadata: Some(serde_json::json!({ "private": "tail" })),
            }],
        });
        execute(&fixture, &context).await.expect("append trailing vec-0640");

        list_page(&mut context, Some(1000), None, None, None, Some(false), Some(true));
        let VectorExecution::Complete(Response::ListVectors(exact_p1)) =
            execute(&fixture, &context).await.expect("exact 60 MiB page 1")
        else {
            panic!("ListVectors output");
        };
        assert_eq!(exact_p1.vectors.len(), 640);
        assert_eq!(exact_p1.vectors.last().map(|v| v.key.as_str()), Some("vec-0639"));
        let tok = exact_p1
            .next_token
            .expect("trailing record after exact 60 MiB requires nextToken");

        list_page(&mut context, Some(1000), Some(tok), None, None, Some(false), Some(true));
        let VectorExecution::Complete(Response::ListVectors(exact_p2)) =
            execute(&fixture, &context).await.expect("exact 60 MiB page 2")
        else {
            panic!("ListVectors output");
        };
        assert_eq!(exact_p2.vectors.len(), 1);
        assert_eq!(exact_p2.vectors[0].key, "vec-0640");
        assert!(exact_p2.next_token.is_none());

        // 4. 60 MiB + 1 (62,914,561 B) single-byte overflow: remove vec-0640 and bump vec-0639 to 98,305 B -> [639, 1].
        context.request = Request::DeleteVectors(dto::DeleteVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            keys: vec!["vec-0640".into()],
        });
        execute(&fixture, &context).await.expect("delete vec-0640");
        context.request = Request::PutVectors(dto::PutVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            vectors: vec![dto::PutInputVector {
                key: "vec-0639".into(),
                data: dto::VectorData {
                    float32: vec_256.clone(),
                },
                metadata: Some(serde_json::json!({ "private": "p".repeat(98_283) })),
            }],
        });
        execute(&fixture, &context).await.expect("bump vec-0639 to 60 MiB + 1");

        list_page(&mut context, Some(1000), None, None, None, Some(false), Some(true));
        let VectorExecution::Complete(Response::ListVectors(plus_p1)) =
            execute(&fixture, &context).await.expect("60 MiB + 1 page 1")
        else {
            panic!("ListVectors output");
        };
        assert_eq!(plus_p1.vectors.len(), 639);
        assert_eq!(plus_p1.vectors.last().map(|v| v.key.as_str()), Some("vec-0638"));
        let plus_tok = plus_p1.next_token.expect("60 MiB + 1 must emit nextToken");

        list_page(&mut context, Some(1000), Some(plus_tok), None, None, Some(false), Some(true));
        let VectorExecution::Complete(Response::ListVectors(plus_p2)) =
            execute(&fixture, &context).await.expect("60 MiB + 1 page 2")
        else {
            panic!("ListVectors output");
        };
        assert_eq!(plus_p2.vectors.len(), 1);
        assert_eq!(plus_p2.vectors[0].key, "vec-0639");
        assert!(plus_p2.next_token.is_none());

        // 5. Verify all 4 (returnData, returnMetadata) combinations on the 640-record >60 MiB dataset:
        //    - (false, false) and (true, false) omit unprojected metadata and return all 640 records in 1 page;
        //    - (true, true) includes 1,024 B vector data per row (99,328 B/row => 633 * 99,328 <= 60 MiB < 634 * 99,328) -> [633, 7].
        for (rd, rm, expected_first_page) in [(false, false, 640_usize), (true, false, 640), (true, true, 633)] {
            list_page(&mut context, Some(1000), None, None, None, Some(rd), Some(rm));
            let VectorExecution::Complete(Response::ListVectors(p1)) =
                execute(&fixture, &context).await.expect("projection page 1")
            else {
                panic!("ListVectors output");
            };
            assert_eq!(p1.vectors.len(), expected_first_page, "projection ({rd}, {rm}) first page");
            assert!(
                p1.vectors
                    .iter()
                    .all(|v| v.data.is_some() == rd && v.metadata.is_some() == rm)
            );
            if expected_first_page == 640 {
                assert!(p1.next_token.is_none());
            } else {
                let tok = p1.next_token.expect("(true, true) must paginate at 633 rows");
                list_page(&mut context, Some(1000), Some(tok), None, None, Some(rd), Some(rm));
                let VectorExecution::Complete(Response::ListVectors(p2)) =
                    execute(&fixture, &context).await.expect("projection page 2")
                else {
                    panic!("ListVectors output");
                };
                assert_eq!(p2.vectors.len(), 640 - expected_first_page);
                assert_eq!(p2.vectors[0].key, "vec-0633");
                assert!(p2.next_token.is_none());
            }
        }

        // 6. Default maxResults (None -> 500) and dynamic maxResults [5 -> 1000 (hits 60 MiB at 633!) -> 50].
        list_page(&mut context, None, None, None, None, Some(true), Some(true));
        let VectorExecution::Complete(Response::ListVectors(def_p1)) =
            execute(&fixture, &context).await.expect("default 500 page 1")
        else {
            panic!("ListVectors output");
        };
        assert_eq!(def_p1.vectors.len(), 500);
        let def_tok = def_p1.next_token.expect("default 500 continuation");
        list_page(&mut context, None, Some(def_tok), None, None, Some(true), Some(true));
        let VectorExecution::Complete(Response::ListVectors(def_p2)) =
            execute(&fixture, &context).await.expect("default 500 page 2")
        else {
            panic!("ListVectors output");
        };
        assert_eq!(def_p2.vectors.len(), 140);
        assert!(def_p2.next_token.is_none());

        let mut dyn_tok = None;
        let mut dyn_counts = Vec::new();
        let mut dyn_keys = Vec::new();
        for req_max in [5, 1000, 50] {
            list_page(&mut context, Some(req_max), dyn_tok, None, None, Some(true), Some(true));
            let VectorExecution::Complete(Response::ListVectors(p)) =
                execute(&fixture, &context).await.expect("dynamic maxResults page")
            else {
                panic!("ListVectors output");
            };
            dyn_counts.push(p.vectors.len());
            dyn_keys.extend(p.vectors.into_iter().map(|v| v.key));
            dyn_tok = p.next_token;
        }
        assert_eq!(dyn_counts, vec![5, 633, 2]);
        assert!(dyn_tok.is_none());
        assert_eq!(dyn_keys.len(), 640);

        // 7. 16 parallel segments (segmentCount=16, segmentIndex=0..16) with multi-page maxResults=15:
        //    pairwise disjoint, exact union == 640 keys, and terminal pages omit nextToken.
        let expected_all: BTreeSet<String> = (0..640).map(|i| format!("vec-{i:04}")).collect();
        let mut union_keys = BTreeSet::new();
        for seg_idx in 0..16_i32 {
            let mut seg_tok = None;
            let mut seg_count = 0_usize;
            loop {
                list_page(&mut context, Some(15), seg_tok, Some(16), Some(seg_idx), Some(true), Some(true));
                let VectorExecution::Complete(Response::ListVectors(p)) =
                    execute(&fixture, &context).await.expect("16-segment page")
                else {
                    panic!("ListVectors output");
                };
                assert!(!p.vectors.is_empty());
                assert!(p.vectors.len() <= 15);
                seg_count += p.vectors.len();
                for row in p.vectors {
                    assert!(union_keys.insert(row.key), "16-segment scan produced duplicate key");
                }
                match p.next_token {
                    Some(next) => seg_tok = Some(next),
                    None => break,
                }
            }
            assert_eq!(seg_count, 40, "640 / 16 segments must yield 40 keys per segment");
        }
        assert_eq!(union_keys, expected_all);
    })
    .await
    .expect("60 MiB boundary suite must complete within timeout");
}

#[tokio::test]
async fn list_vectors_bounds_concurrent_large_page_memory_and_releases_on_mid_stream_cancellation() {
    use crate::vector::engine::ListVectorsMemoryBudget;
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(30), async {
        let fixture = catalog_fixture().await;
        let mut setup = service_request(&fixture);
        execute(&fixture, &setup).await.expect("create index");

        setup.request = Request::PutVectors(dto::PutVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            vectors: (0..48)
                .map(|i| dto::PutInputVector {
                    key: format!("mem-{i:03}"),
                    data: dto::VectorData {
                        float32: vec![1.0, 2.0, 3.0],
                    },
                    metadata: Some(serde_json::json!({ "private": "m".repeat(32 * 1024) })),
                })
                .collect(),
        });
        execute(&fixture, &setup)
            .await
            .expect("populate 48 records (3 metadata batches of 16)");

        let make_list_ctx = || {
            let mut ctx = setup.clone();
            ctx.request = Request::ListVectors(dto::ListVectorsInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
                max_results: Some(1000),
                next_token: None,
                segment_count: None,
                segment_index: None,
                return_data: Some(true),
                return_metadata: Some(true),
            });
            ctx
        };

        // 1. Mid-stream cancellation via `tokio::select!` immediately releases permit, stream, and Arrow batch buffers.
        let cancel_budget = Arc::new(ListVectorsMemoryBudget::new(NonZeroUsize::new(128 * 1024 * 1024).expect("nonzero")));
        let entered_batch_1 = Arc::new(tokio::sync::Notify::new());
        let hold_batch_1 = Arc::new(tokio::sync::Notify::new());
        {
            let entered = Arc::clone(&entered_batch_1);
            let hold = Arc::clone(&hold_batch_1);
            cancel_budget.set_batch_hook(move |ordinal| {
                let entered = Arc::clone(&entered);
                let hold = Arc::clone(&hold);
                Box::pin(async move {
                    if ordinal == 1 {
                        entered.notify_one();
                        hold.notified().await;
                    }
                })
            });
        }
        let service = index_service(&fixture).with_list_budget(Arc::clone(&cancel_budget));
        let cancel_ctx = make_list_ctx();
        {
            let mut in_flight = service.execute(&cancel_ctx);
            tokio::select! {
                _ = &mut in_flight => panic!("ListVectors must pause on batch 1 hook"),
                _ = entered_batch_1.notified() => {}
            }
            assert_eq!(cancel_budget.active_requests(), 1);
            assert_eq!(cancel_budget.active_streams(), 1);
            assert!(cancel_budget.reserved_bytes() > 0);
            assert!(cancel_budget.live_arrow_batch_bytes() > 0);
        }
        // Future dropped upon leaving block: every resource must already be 0 with zero sleeps.
        cancel_budget.clear_batch_hook();
        assert_eq!(cancel_budget.active_requests(), 0);
        assert_eq!(cancel_budget.active_streams(), 0);
        assert_eq!(cancel_budget.reserved_bytes(), 0);
        assert_eq!(cancel_budget.live_arrow_batch_bytes(), 0);

        // 2. Concurrent large-page requests respect the 128 MiB pool (at most 2 x 64 MiB active simultaneously).
        let conc_budget = Arc::new(ListVectorsMemoryBudget::new(NonZeroUsize::new(128 * 1024 * 1024).expect("nonzero")));
        let first_two_in_batch = Arc::new(tokio::sync::Notify::new());
        let release_gate = Arc::new(tokio::sync::Notify::new());
        let arrived = Arc::new(AtomicUsize::new(0));
        {
            let arrived = Arc::clone(&arrived);
            let first_two = Arc::clone(&first_two_in_batch);
            let release = Arc::clone(&release_gate);
            conc_budget.set_batch_hook(move |ordinal| {
                let arrived = Arc::clone(&arrived);
                let first_two = Arc::clone(&first_two);
                let release = Arc::clone(&release);
                Box::pin(async move {
                    if ordinal == 0 {
                        let n = arrived.fetch_add(1, Ordering::AcqRel) + 1;
                        if n == 2 {
                            first_two.notify_one();
                        }
                        if n <= 2 {
                            release.notified().await;
                        }
                    }
                })
            });
        }

        let shared_service = Arc::new(index_service(&fixture).with_list_budget(Arc::clone(&conc_budget)));
        let mut handles = Vec::new();
        for _ in 0..6 {
            let svc = Arc::clone(&shared_service);
            let ctx = make_list_ctx();
            handles.push(tokio::spawn(async move {
                let VectorExecution::Complete(Response::ListVectors(out)) =
                    svc.execute(&ctx).await.expect("concurrent ListVectors")
                else {
                    panic!("expected ListVectors");
                };
                out.vectors.len()
            }));
        }

        first_two_in_batch.notified().await;
        // Let tasks 3..6 contend on the semaphore before releasing the first 2.
        tokio::task::yield_now().await;
        assert_eq!(conc_budget.active_requests(), 2);
        assert!(conc_budget.active_streams() <= 2);
        assert!(conc_budget.reserved_bytes() <= 128 * 1024 * 1024);

        release_gate.notify_waiters();
        for handle in handles {
            assert_eq!(handle.await.expect("join concurrent ListVectors"), 48);
        }
        conc_budget.clear_batch_hook();
        assert_eq!(conc_budget.peak_active_requests(), 2);
        assert!(conc_budget.peak_reserved_bytes() <= 128 * 1024 * 1024);
        assert!(
            conc_budget.peak_arrow_batch_bytes() < 16 * 1024 * 1024,
            "Arrow batches stayed bounded at {} B",
            conc_budget.peak_arrow_batch_bytes()
        );
        assert_eq!(conc_budget.active_requests(), 0);
        assert_eq!(conc_budget.active_streams(), 0);
        assert_eq!(conc_budget.reserved_bytes(), 0);
        assert_eq!(conc_budget.live_arrow_batch_bytes(), 0);

        // 3. Sustained saturation past acquire_timeout surfaces 503 ServiceUnavailable BEFORE
        //    acquiring catalog/bucket locks or opening managed dataset objects, and recovers on release.
        let tight_budget = Arc::new(
            ListVectorsMemoryBudget::new(NonZeroUsize::new(64 * 1024 * 1024).expect("nonzero"))
                .with_acquire_timeout(Duration::from_millis(40)),
        );
        let held_permit = tight_budget
            .acquire_bytes(64 * 1024 * 1024)
            .await
            .expect("saturate tight budget");
        let tight_service = index_service(&fixture).with_list_budget(Arc::clone(&tight_budget));
        let overloaded_ctx = make_list_ctx();
        let managed_calls_before = overloaded_ctx.managed_calls.load(Ordering::Acquire);
        let overloaded = tight_service.execute(&overloaded_ctx).await;
        assert!(matches!(
            overloaded,
            Err(VectorServiceError::Protocol(err)) if err.code() == ErrorCode::ServiceUnavailable
        ));
        assert_eq!(
            overloaded_ctx.managed_calls.load(Ordering::Acquire),
            managed_calls_before,
            "saturated ListVectors must reject before bind_current_index / managed_dataset I/O"
        );
        drop(held_permit);
        let VectorExecution::Complete(Response::ListVectors(recovered)) = tight_service
            .execute(&overloaded_ctx)
            .await
            .expect("recover after permit drop")
        else {
            panic!("expected ListVectors recovery");
        };
        assert_eq!(recovered.vectors.len(), 48);

        // 4. Sub-quantum 512-byte budget never panics (`limit_bytes < 1024`), enforces its single-permit
        //    decoded ceiling without stalling when rows fit (`~95 B` key-only rows -> 5 rows/page across
        //    48 vectors), and fails safely (`503 ServiceUnavailable`) before retaining an oversized first row.
        let tiny_budget = Arc::new(ListVectorsMemoryBudget::new(NonZeroUsize::new(512).expect("512 B")));
        let tiny_service = index_service(&fixture).with_list_budget(Arc::clone(&tiny_budget));
        let oversized_tiny_ctx = make_list_ctx();
        let oversized_tiny = tiny_service.execute_with_permit(&oversized_tiny_ctx).await;
        assert!(matches!(
            oversized_tiny,
            Err(VectorServiceError::Protocol(err)) if err.code() == ErrorCode::ServiceUnavailable
        ));
        assert_eq!(tiny_budget.live_decoded_bytes(), 0);
        assert_eq!(tiny_budget.peak_decoded_bytes(), 0);
        assert_eq!(tiny_budget.reserved_bytes(), 0);

        let mut tiny_ctx = make_list_ctx();
        if let Request::ListVectors(input) = &mut tiny_ctx.request {
            input.return_data = Some(false);
            input.return_metadata = Some(false);
        }
        let mut tiny_token = None;
        let mut tiny_keys = Vec::new();
        let mut tiny_pages = 0_usize;
        loop {
            let Request::ListVectors(input) = &mut tiny_ctx.request else {
                panic!("expected ListVectors request");
            };
            input.next_token = tiny_token.take();
            let (VectorExecution::Complete(Response::ListVectors(page)), permit) = tiny_service
                .execute_with_permit(&tiny_ctx)
                .await
                .expect("512-byte budget key-only page must succeed without panicking")
            else {
                panic!("expected ListVectors output");
            };
            let permit = permit.expect("ListVectors must return held page permit");
            assert_eq!(permit.granted_bytes(), 512);
            assert!(
                !page.vectors.is_empty() && page.vectors.len() <= 5,
                "key-only rows (~95 B decoded) under 512 B budget must advance 1..=5 rows per page"
            );
            assert!(
                tiny_budget.live_decoded_bytes() <= 512,
                "live decoded bytes {} must never exceed 512 B budget",
                tiny_budget.live_decoded_bytes()
            );
            tiny_pages += 1;
            let mut page = page;
            tiny_keys.extend(page.vectors.drain(..).map(|v| v.key));
            tiny_token = page.next_token.take();
            drop(page);
            drop(permit);
            assert_eq!(tiny_budget.reserved_bytes(), 0);
            assert_eq!(tiny_budget.live_decoded_bytes(), 0);
            if tiny_token.is_none() {
                break;
            }
        }
        assert_eq!(tiny_keys.len(), 48);
        assert!(tiny_pages >= 9, "48 key-only rows under 512 B budget must paginate across >= 9 pages");
    })
    .await
    .expect("concurrency and cancellation test must complete within timeout");
}

#[tokio::test]
#[serial_test::serial]
async fn list_vectors_bounds_decoded_json_value_memory_for_500_rows_of_40000_zeros_against_actual_allocations() {
    use crate::vector::engine::{LIST_VECTORS_MAX_DECODED_BYTES, ListVectorsMemoryBudget};
    use serde_json::Value;
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(90), async {
        let fixture = catalog_fixture().await;
        let mut setup = service_request(&fixture);
        let Request::CreateIndex(create) = &mut setup.request else {
            panic!("expected CreateIndex");
        };
        create.metadata_configuration = Some(dto::MetadataConfiguration {
            text_search_configurations: Vec::new(),
            non_filterable_metadata_keys: vec!["zeros".into()],
        });
        execute(&fixture, &setup).await.expect("create index with non-filterable zeros");

        // 500 rows, each with a non-filterable array of 40,000 zeros:
        // - Raw compact JSON per row is ~80,010 B (500 * 80,010 B ≈ 38.15 MiB < 60 MiB raw processed limit).
        // - Decoded `serde_json::Value::Array` per row holds 40,000 * 32 B = 1,280,000 B (~1.22 MiB;
        //   without `shrink_to_fit` + decoded metering, 500 rows on 1 page retained 640–1,000 MiB!).
        let forty_thousand_zeros = Value::Array(vec![Value::from(0); 40_000]);
        for chunk_start in (0..500_usize).step_by(25) {
            let chunk_end = (chunk_start + 25).min(500);
            let vectors = (chunk_start..chunk_end)
                .map(|ordinal| {
                    let mut map = serde_json::Map::with_capacity(1);
                    map.insert("zeros".into(), forty_thousand_zeros.clone());
                    dto::PutInputVector {
                        key: format!("dense-{ordinal:04}"),
                        data: dto::VectorData {
                            float32: vec![1.0, 2.0, 3.0],
                        },
                        metadata: Some(Value::Object(map)),
                    }
                })
                .collect();
            setup.request = Request::PutVectors(dto::PutVectorsInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
                vectors,
            });
            execute(&fixture, &setup).await.expect("put 25 dense zero-array rows");
        }
        drop(forty_thousand_zeros);

        let budget = Arc::new(ListVectorsMemoryBudget::default());
        let service = index_service(&fixture).with_list_budget(Arc::clone(&budget));
        let mut list_ctx = setup;
        let mut next_token: Option<String> = None;
        let mut pages_seen = 0_usize;
        let mut total_rows = 0_usize;
        let max_expected_retained_delta = isize::try_from(LIST_VECTORS_MAX_DECODED_BYTES + 12 * 1024 * 1024).expect("isize");
        // Peak during `Response::into_response()` holds at most the bounded decoded page (~62 MiB)
        // plus the compact serialized HTTP JSON body (~4 MiB for ~50 rows of 80 KB JSON) + transient buffers.
        let max_expected_serialization_peak = isize::try_from(128 * 1024 * 1024).expect("isize");

        loop {
            list_ctx.request = Request::ListVectors(dto::ListVectorsInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
                max_results: Some(500),
                next_token: next_token.take(),
                segment_count: None,
                segment_index: None,
                return_data: Some(true),
                return_metadata: Some(true),
            });

            let baseline_live = TrackingTestAllocator::reset_window_peak();
            let (execution, permit) = service
                .execute_with_permit(&list_ctx)
                .await
                .expect("ListVectors dense array page");
            let permit = permit.expect("ListVectors must hold ListVectorsPagePermit");
            let retained_after_scan = (TrackingTestAllocator::live_bytes() - baseline_live).max(0);

            let VectorExecution::Complete(Response::ListVectors(output)) = execution else {
                panic!("expected ListVectors response");
            };
            pages_seen += 1;
            let page_rows = output.vectors.len();
            assert!(!output.vectors.is_empty(), "every page must make forward progress");
            if pages_seen == 1 {
                assert!(
                    page_rows < 500 && output.next_token.is_some(),
                    "500 x 40,000-zero rows must split before exhausting node memory (got {page_rows} rows)"
                );
            }
            assert!(
                budget.live_decoded_bytes() <= permit.max_decoded_bytes(),
                "tracked decoded bytes {} exceeded permit max_decoded_bytes {}",
                budget.live_decoded_bytes(),
                permit.max_decoded_bytes()
            );
            assert!(
                retained_after_scan <= max_expected_retained_delta,
                "page {pages_seen} ({page_rows} rows) retained {retained_after_scan} actual heap bytes > {max_expected_retained_delta} B"
            );

            // Spot-check row ordering and 40,000-zero payload integrity before serializing HTTP body.
            for (idx, item) in output.vectors.iter().enumerate() {
                let expected_ordinal = total_rows + idx;
                assert_eq!(item.key, format!("dense-{expected_ordinal:04}"));
                let arr = item
                    .metadata
                    .as_ref()
                    .and_then(|m| m.get("zeros"))
                    .and_then(Value::as_array)
                    .expect("zeros array");
                assert_eq!(arr.len(), 40_000);
                assert_eq!(arr.first().and_then(Value::as_i64), Some(0));
                assert_eq!(arr.last().and_then(Value::as_i64), Some(0));
            }
            total_rows += page_rows;
            next_token = output.next_token.clone();

            // Serialize to HTTP JSON while STILL holding `permit` (mirroring `execute_http`),
            // verifying that decoded `output` drops before `permit` releases reservation capacity.
            let http_response = Response::ListVectors(output)
                .into_response()
                .expect("serialize ListVectors HTTP JSON response");
            assert_eq!(http_response.status(), http::StatusCode::OK);
            assert!(!http_response.body().is_empty());
            let page_peak_delta = (TrackingTestAllocator::window_peak_bytes() - baseline_live).max(0);
            assert!(
                page_peak_delta <= max_expected_serialization_peak,
                "page {pages_seen} peak actual heap delta {page_peak_delta} B exceeded {max_expected_serialization_peak} B"
            );
            assert!(
                budget.reserved_bytes() > 0 && budget.live_decoded_bytes() > 0,
                "permit must remain active across Response::into_response() serialization"
            );

            drop(http_response);
            drop(permit);
            assert_eq!(budget.active_requests(), 0);
            assert_eq!(budget.reserved_bytes(), 0);
            assert_eq!(budget.live_decoded_bytes(), 0);
            assert_eq!(budget.live_arrow_batch_bytes(), 0);

            if next_token.is_none() {
                break;
            }
        }

        assert_eq!(total_rows, 500, "all 500 rows must be returned across bounded pages");
        assert!(
            pages_seen >= 8,
            "500 x ~1.22 MiB decoded rows must span at least 8 bounded pages (saw {pages_seen})"
        );
    })
    .await
    .expect("500 x 40,000-zero actual allocation test must complete within timeout");
}

#[tokio::test]
#[serial_test::serial]
async fn list_vectors_bounds_concurrent_one_row_ten_thousand_map_requests_and_fails_safely_before_retaining_oversized_first_row()
{
    use crate::vector::engine::{
        LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES, ListVectorsMemoryBudget, estimate_decoded_vector_bytes,
    };
    use serde_json::Value;
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    tokio::time::timeout(Duration::from_secs(60), async {
        let fixture = catalog_fixture().await;
        let mut setup = service_request(&fixture);
        let Request::CreateIndex(create) = &mut setup.request else {
            panic!("expected CreateIndex");
        };
        create.metadata_configuration = Some(dto::MetadataConfiguration {
            text_search_configurations: Vec::new(),
            non_filterable_metadata_keys: vec!["m".into()],
        });
        execute(&fixture, &setup).await.expect("create index with non-filterable m");

        // Exact payload from review: `{"m":[{"a":0}, ...]}` with 10,000 single-key objects = 80,007 JSON bytes,
        // expanding to >= 6,320,000 B of decoded BTreeMap + Value heap allocations per row.
        let single_key_obj = serde_json::json!({ "a": 0 });
        let mut dense_map = serde_json::Map::with_capacity(1);
        dense_map.insert("m".into(), Value::Array(vec![single_key_obj; 10_000]));
        let raw_json_len = serde_json::to_vec(&dense_map).expect("serialize dense map").len();
        assert_eq!(raw_json_len, 80_007);
        let estimated_one_row =
            estimate_decoded_vector_bytes(std::mem::size_of::<dto::ListOutputVector>(), "map-0000", None, Some(&dense_map));
        assert!(
            estimated_one_row >= 6_320_000,
            "10,000 single-key maps must estimate >= 6.32 MB ({estimated_one_row} B)"
        );

        setup.request = Request::PutVectors(dto::PutVectorsInput {
            vector_bucket_name: Some("vectors".into()),
            index_name: Some("service-index".into()),
            index_arn: None,
            vectors: (0..2)
                .map(|ordinal| dto::PutInputVector {
                    key: format!("map-{ordinal:04}"),
                    data: dto::VectorData {
                        float32: vec![1.0, 2.0, 3.0],
                    },
                    metadata: Some(Value::Object(dense_map.clone())),
                })
                .collect(),
        });
        execute(&fixture, &setup).await.expect("insert 2 x 10,000-map rows");
        drop(dense_map);

        let make_one_row_ctx = || {
            let mut ctx = setup.clone();
            ctx.request = Request::ListVectors(dto::ListVectorsInput {
                vector_bucket_name: Some("vectors".into()),
                index_name: Some("service-index".into()),
                index_arn: None,
                max_results: Some(1),
                next_token: None,
                segment_count: None,
                segment_index: None,
                return_data: Some(false),
                return_metadata: Some(true),
            });
            ctx
        };

        // 1. Fail-safe pre-retention check: when the budget (`4 MiB`) cannot cover row 0's decoded
        //    footprint (`~6.65 MiB`), `ListVectors` drops the decoded row and returns `503 ServiceUnavailable`
        //    before retaining it in `vectors` (`peak_decoded_bytes == 0`).
        let undersized_budget = Arc::new(ListVectorsMemoryBudget::new(NonZeroUsize::new(4 * 1024 * 1024).expect("4 MiB")));
        let undersized_service = index_service(&fixture).with_list_budget(Arc::clone(&undersized_budget));
        let rejected = undersized_service.execute_with_permit(&make_one_row_ctx()).await;
        assert!(matches!(
            rejected,
            Err(VectorServiceError::Protocol(err)) if err.code() == ErrorCode::ServiceUnavailable
        ));
        assert_eq!(undersized_budget.live_decoded_bytes(), 0);
        assert_eq!(
            undersized_budget.peak_decoded_bytes(),
            0,
            "oversized row 0 must be dropped before recording or retaining decoded bytes"
        );
        assert_eq!(undersized_budget.reserved_bytes(), 0);
        assert_eq!(undersized_budget.active_requests(), 0);

        // 2. 64 concurrent `maxResults = 1, returnMetadata = true, returnData = false` requests against
        //    the default 256 MiB node budget: previously 62 requests fit simultaneously (`62 * 4.10 MiB`)
        //    and retained > 373 MiB on row 0. Now at most 16 (`16 * 16 MiB = 256 MiB`) hold permits
        //    concurrently while the remaining 48 queue in FIFO order, keeping both estimated and actual
        //    `GlobalAlloc` heap memory strictly within the 256 MiB node budget.
        let default_budget = Arc::new(ListVectorsMemoryBudget::default());
        let shared_service = Arc::new(index_service(&fixture).with_list_budget(Arc::clone(&default_budget)));
        let holding_count = Arc::new(AtomicUsize::new(0));
        let sixteen_holding = Arc::new(tokio::sync::Notify::new());
        let release_holders = Arc::new(tokio::sync::Notify::new());

        let baseline_live = TrackingTestAllocator::reset_window_peak();
        let mut handles = Vec::with_capacity(64);
        for _ in 0..64 {
            let svc = Arc::clone(&shared_service);
            let ctx = make_one_row_ctx();
            let holding = Arc::clone(&holding_count);
            let ready = Arc::clone(&sixteen_holding);
            let release = Arc::clone(&release_holders);
            handles.push(tokio::spawn(async move {
                let (execution, permit) = svc
                    .execute_with_permit(&ctx)
                    .await
                    .expect("concurrent 1-row 10,000-map ListVectors");
                let permit = permit.expect("held ListVectorsPagePermit");
                let VectorExecution::Complete(Response::ListVectors(output)) = execution else {
                    panic!("expected ListVectors output");
                };
                assert_eq!(output.vectors.len(), 1);
                assert_eq!(output.vectors[0].key, "map-0000");
                assert!(output.vectors[0].data.is_none());
                assert!(output.next_token.is_some());

                let slot = holding.fetch_add(1, Ordering::AcqRel) + 1;
                if slot == 16 {
                    ready.notify_one();
                }
                if slot <= 16 {
                    release.notified().await;
                }

                let http_resp = Response::ListVectors(output)
                    .into_response()
                    .expect("serialize 1-row 10,000-map HTTP JSON");
                assert_eq!(http_resp.status(), http::StatusCode::OK);
                drop(http_resp);
                drop(permit);
            }));
        }

        sixteen_holding.notified().await;
        // Let tasks 17..=64 contend on `acquire_page_upfront` while the first 16 retain decoded maps.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let concurrent_live_delta = (TrackingTestAllocator::live_bytes() - baseline_live).max(0);
        let budget_limit_isize = isize::try_from(LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES).expect("isize");
        assert_eq!(
            default_budget.active_requests(),
            16,
            "at most 16 x 16 MiB 1-row metadata requests may execute concurrently on a 256 MiB budget"
        );
        assert_eq!(default_budget.reserved_bytes(), LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES);
        assert!(default_budget.live_decoded_bytes() >= 16 * 6_320_000);
        assert!(default_budget.live_decoded_bytes() <= LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES);
        assert!(
            concurrent_live_delta <= budget_limit_isize,
            "16 concurrent retained 10,000-map responses allocated {concurrent_live_delta} actual heap bytes > {budget_limit_isize} B"
        );

        release_holders.notify_waiters();
        for handle in handles {
            handle.await.expect("join concurrent 1-row ListVectors task");
        }

        let window_peak_delta = (TrackingTestAllocator::window_peak_bytes() - baseline_live).max(0);
        assert!(
            window_peak_delta <= budget_limit_isize,
            "64 concurrent 1-row 10,000-map requests peaked at {window_peak_delta} actual heap bytes > {budget_limit_isize} B"
        );
        assert_eq!(default_budget.peak_active_requests(), 16);
        assert!(default_budget.peak_reserved_bytes() <= LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES);
        assert!(default_budget.peak_decoded_bytes() <= LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES);
        assert_eq!(default_budget.active_requests(), 0);
        assert_eq!(default_budget.reserved_bytes(), 0);
        assert_eq!(default_budget.live_decoded_bytes(), 0);
        assert_eq!(default_budget.live_arrow_batch_bytes(), 0);
    })
    .await
    .expect("64 concurrent 1-row 10,000-map test must complete within timeout");
}
