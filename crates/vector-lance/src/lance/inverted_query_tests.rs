// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use std::{
    num::NonZeroUsize,
    time::{Duration, Instant},
};

use serde_json::json;

use super::{current_index_spec, meta_record};
use crate::{
    filter::ValidatedFilter,
    lance::{
        DatasetSnapshot, TextMatch, TextQueryObservation, VectorDistanceMetric, VectorRecord,
        tests::{
            CatalogFixture, compact_indexed_fixture, maintenance_adapter, reopen_maintenance_adapter, text_request, update_fields,
        },
        text::search_with_rows_read,
    },
    table_catalog::test_support::TestCatalogObjectBackend,
};

type Snapshot = DatasetSnapshot<TestCatalogObjectBackend>;

async fn put(fixture: &CatalogFixture, id: u128, rows: &[VectorRecord], activate: bool) -> Snapshot {
    let (writer, access, mut request) = text_request(fixture, id).await;
    request.parts.operation = "put-vectors".into();
    writer
        .with_inverted_index_activation(activate)
        .expect("configure inverted writes")
        .put_vectors(&access, request, rows)
        .await
        .expect("commit text records")
}

// TextMatch equality compares only total score and key. Row identity and the
// individual field scores also have to survive projection into query pages.
fn assert_same_results(expected: &[TextMatch], actual: &[TextMatch]) {
    assert_eq!(actual.len(), expected.len());
    for (a, e) in actual.iter().zip(expected) {
        assert_eq!(a.key, e.key);
        assert_eq!(a.row_id, e.row_id, "row for {}", e.key);
        assert_eq!(a.total_score().to_bits(), e.total_score().to_bits(), "total for {}", e.key);
        assert_eq!(a.scores, e.scores, "fields for {}", e.key);
    }
}

async fn compare(
    snapshot: &Snapshot,
    fields: &[(&str, &str)],
    k: usize,
    filter: Option<ValidatedFilter>,
) -> (Vec<TextMatch>, TextQueryObservation) {
    let top_k = NonZeroUsize::new(k).expect("positive limit");
    let expected = snapshot
        .text_matches(fields, top_k, filter.clone())
        .await
        .expect("reference scan");
    let (hits, observation) = snapshot.search_text(fields, top_k, filter).await.expect("search snapshot");
    assert_same_results(&expected, &hits);
    (hits, observation)
}

#[tokio::test]
async fn inverted_query_reads_uncached_fragment_twice_across_score_windows() {
    use crate::lance::inverted::query::{TextSource, new_budget};
    use crate::table_catalog::{CatalogFormat, CatalogResourceIdentity};

    let (fixture, _, _) = maintenance_adapter(VectorDistanceMetric::Euclidean, 3).await;
    update_fields(&fixture, 194_001, &[("title", None)]).await;
    let rows: Vec<_> = (0..=65_536)
        .map(|i| VectorRecord {
            key: format!("k{i:05}"),
            data: vec![1.0; 3],
            metadata: matches!(i, 0 | 65_536).then(|| serde_json::json!({"title": "amber"}).as_object().unwrap().clone()),
        })
        .collect();
    drop(put(&fixture, 194_002, &rows, true).await);
    let (reader, access) = reopen_maintenance_adapter(&fixture).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let snap = reader.open_current(&access, &resource).await.unwrap();
    let inv = snap.inverted_manifest().unwrap().unwrap();
    assert_eq!(inv.artifacts.len(), 1);
    assert_eq!(inv.artifacts[0].physical_rows, 65_537);
    let key = (
        resource.storage_bucket_id().to_string(),
        inv.artifacts[0].object_key(&resource).unwrap().as_str().to_owned(),
    );
    let budget = new_budget();
    let source = TextSource {
        budget: &budget,
        dataset: &snap.dataset,
        objects: reader.managed_store_for_test(),
        resource: &resource,
        config: &snap.info().index.search,
    };
    let before = fixture
        .backend
        .state
        .lock()
        .await
        .read_attempts
        .get(&key)
        .copied()
        .unwrap_or_default();
    let capacity = budget.available_permits();
    let over_budget = source.prepare(&inv, &[("title", "amber")], NonZeroUsize::MIN, usize::MAX, None);
    assert!(over_budget.is_err(), "overflowing demand must fail before I/O");
    let held = budget
        .clone()
        .acquire_many_owned(u32::try_from(capacity).unwrap())
        .await
        .unwrap();
    let top_k = NonZeroUsize::new(2).expect("positive limit");
    let prepare = || source.prepare(&inv, &[("title", "amber")], top_k, 0, None);
    assert!(matches!(prepare(), Err(crate::lance::DatasetError::TextQuerySaturated)));
    assert_eq!(
        fixture
            .backend
            .state
            .lock()
            .await
            .read_attempts
            .get(&key)
            .copied()
            .unwrap_or_default(),
        before
    );
    drop(held);
    let (results, _) = source
        .search(&inv, prepare().expect("admitted query"), top_k, None)
        .await
        .expect("search");
    assert_eq!(results.iter().map(|row| row.key.as_str()).collect::<Vec<_>>(), ["k00000", "k65536"]);
    assert_eq!(fixture.backend.state.lock().await.read_attempts[&key] - before, 2);
    assert_eq!(budget.available_permits(), capacity);
}

#[tokio::test]
async fn inverted_query_combines_fields_before_top_k_and_preserves_corpus_statistics() {
    let (fixture, _, _) = maintenance_adapter(VectorDistanceMetric::Euclidean, 3).await;
    update_fields(&fixture, 190_001, &[("title", None), ("private", Some("en")), ("zh", Some("zh"))]).await;
    let rows = [
        meta_record("title", [1.0; 3], json!({"title":"alpha alpha","private":"cedar cedar","group":1})),
        meta_record("body", [1.0; 3], json!({"title":"cedar cedar","private":"running running","group":1})),
        meta_record(
            "both",
            [1.0; 3],
            json!({"title":"alpha cedar","private":["running","cedar"],"zh":["全文检索","向量索引"],"group":2}),
        ),
        meta_record("other", [1.0; 3], json!({"zh":"全文检索","group":1})),
        meta_record("missing", [1.0; 3], json!({"group":2})),
    ];
    let snapshot = put(&fixture, 190_002, &rows, true).await;
    let fields = [("title", "alpha"), ("private", "run")];
    for (field, key) in fields.iter().zip(["title", "body"]) {
        let (hits, _) = compare(&snapshot, std::slice::from_ref(field), 1, None).await;
        assert_eq!(hits[0].key, key);
    }
    let (best, observed) = compare(&snapshot, &fields, 1, None).await;
    assert_eq!(best[0].key, "both");
    assert_eq!(best[0].scores.len(), 2);
    assert_eq!(observed.indexed_fragments, 1);
    assert_eq!(observed.scanned_fragments, 0);
    assert_eq!(observed.text_rows_scanned, 0);

    let query = [
        ("zh", "全文检索 向量索引"),
        ("private", "RUN running"),
        ("title", "cedar alpha"),
    ];
    let (all, _) = compare(&snapshot, &query, 10, None).await;
    assert_eq!(all.len(), 4);
    assert!(all.iter().any(|hit| hit.key == "both" && hit.scores.len() == 3));
    let filter =
        ValidatedFilter::parse(&json!({"group":1}), &snapshot.info().index.non_filterable_metadata_keys).expect("filter");
    let (filtered, obs) = compare(&snapshot, &query, 10, Some(filter)).await;
    assert_eq!(filtered.len(), 3);
    assert_eq!(obs.text_rows_scanned, 0);
    let selected: Vec<_> = all.into_iter().filter(|hit| hit.key != "both").collect();
    assert_same_results(&selected, &filtered);

    let (absent, obs) = compare(&snapshot, &[("title", "unmatched")], 1, None).await;
    assert!(absent.is_empty());
    assert_eq!(obs.rows_read, 0);
    let (empty, obs) = compare(&snapshot, &[("private", "the and")], 1, None).await;
    assert!(empty.is_empty());
    assert_eq!(obs, TextQueryObservation::default());
}

#[tokio::test]
async fn inverted_query_breaks_ties_by_key_across_filtered_candidate_batches() {
    let (fixture, _, _) = maintenance_adapter(VectorDistanceMetric::Euclidean, 3).await;
    update_fields(&fixture, 191_001, &[("title", None)]).await;
    let rows: Vec<_> = (0..145)
        .rev()
        .map(|i| meta_record(&format!("k{i:03}"), [1.0; 3], json!({"title":"amber","visible": i % 2 == 1})))
        .collect();
    let snapshot = put(&fixture, 191_002, &rows, true).await;
    let filter =
        ValidatedFilter::parse(&json!({"visible":true}), &snapshot.info().index.non_filterable_metadata_keys).expect("filter");
    let (hits, obs) = compare(&snapshot, &[("title", "amber")], 3, Some(filter)).await;
    assert_eq!(hits.iter().map(|hit| hit.key.as_str()).collect::<Vec<_>>(), ["k001", "k003", "k005"]);
    assert_eq!(obs.text_rows_scanned, 0);
    assert_eq!(obs.rows_read, 145);
}

#[tokio::test]
async fn inverted_query_merges_partial_coverage_across_overwrite_delete_and_compaction() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (fixture, _, _) = maintenance_adapter(VectorDistanceMetric::Euclidean, 3).await;
        let (writer, access, mut request) = text_request(&fixture, 192_001).await;
        request.parts.operation = "update-metadata-configuration".into();
        writer
            .with_inverted_index_activation(false)
            .expect("scan-only writer")
            .update_metadata_configuration(&access, request, [("title".into(), None), ("body".into(), None)].into())
            .await
            .expect("activate text fields");
        let record = |key: &str, title: &str, body: &str, visible: bool| {
            meta_record(key, [1.0; 3], json!({"title":title,"body":body,"visible":visible}))
        };
        let query = [("title", "amber quartz"), ("body", "birch")];
        let legacy = [
            record("legacy", "amber", "birch", true),
            record("hidden", "amber amber", "quartz", false),
        ];
        let first = put(&fixture, 192_002, &legacy, false).await;
        let (_, obs) = compare(&first, &query, 10, None).await;
        assert_eq!((obs.indexed_fragments, obs.scanned_fragments), (0, 1));
        let indexed = [
            record("changed", "quartz", "birch", true),
            record("deleted", "amber", "birch", false),
            record("retained", "quartz", "birch", true),
        ];
        let partial = put(&fixture, 192_003, &indexed, true).await;
        let (before, obs) = compare(&partial, &query, 10, None).await;
        assert_eq!((obs.indexed_fragments, obs.scanned_fragments), (1, 1));
        assert_eq!(obs.text_rows_scanned, 4);
        assert_eq!(before.len(), 5);
        let filter =
            ValidatedFilter::parse(&json!({"visible":true}), &partial.info().index.non_filterable_metadata_keys).expect("filter");
        let (filtered, _) = compare(&partial, &query, 10, Some(filter)).await;
        assert_eq!(filtered.len(), 3);
        assert!(filtered.iter().any(|hit| hit.key == "legacy"));

        put(&fixture, 192_004, &[record("changed", "cedar", "maple", true)], true).await;
        let (writer, access, mut request) = text_request(&fixture, 192_005).await;
        request.parts.operation = "delete-vectors".into();
        let latest = writer
            .delete_vectors(&access, request, &["deleted".into()])
            .await
            .expect("delete indexed hit");
        let (live, obs) = compare(&latest, &query, 10, None).await;
        assert_eq!((obs.indexed_fragments, obs.scanned_fragments), (2, 1));
        assert_eq!(live.len(), 3);
        assert!(live.iter().all(|hit| hit.key != "deleted" && hit.key != "changed"));

        let (adapter, access) = reopen_maintenance_adapter(&fixture).await;
        let index = current_index_spec(&fixture, &access).await;
        let compacted = compact_indexed_fixture(&fixture, &adapter, &access, &index, 192_006).await;
        let (after, obs) = compare(&compacted, &query, 10, None).await;
        assert_eq!(obs.scanned_fragments, 0);
        assert_eq!(obs.text_rows_scanned, 0);
        assert!(obs.indexed_fragments > 0);
        assert_eq!(after, live);
        let (original, _) = compare(&partial, &query, 10, None).await;
        assert_same_results(&before, &original);
    })
    .await
    .expect("partial coverage and compaction timed out");
}

#[derive(Default)]
struct Measurements {
    latency: Vec<Duration>,
    read_bytes: u64,
    rows_read: u64,
    text_rows_scanned: u64,
}

impl Measurements {
    fn report(&mut self, path: &str) {
        self.latency.sort_unstable();
        let count = self.latency.len();
        let samples = u32::try_from(count).expect("bounded sample count");
        let percentile = |p: usize| self.latency[(count * p).div_ceil(100) - 1].as_micros();
        let qps = f64::from(samples) / self.latency.iter().sum::<Duration>().as_secs_f64();
        eprintln!(
            "text_search path={path} concurrency=1 samples={count} documents=1024 matching=16 top_k=10 \
             qps={qps:.2} p95_us={} p99_us={} mean_read_bytes={} mean_rows_read={} mean_text_rows_scanned={}",
            percentile(95),
            percentile(99),
            self.read_bytes / u64::from(samples),
            self.rows_read / u64::from(samples),
            self.text_rows_scanned / u64::from(samples),
        );
    }
}

#[tokio::test]
async fn inverted_query_measures_selective_search_against_full_scan() {
    tokio::time::timeout(Duration::from_secs(180), async {
        let (fixture, _, _) = maintenance_adapter(VectorDistanceMetric::Euclidean, 3).await;
        update_fields(&fixture, 193_001, &[("title", None)]).await;
        let rows: Vec<_> = (0..1024)
            .map(|i| {
                let subject = if i % 64 == 0 { "quartz" } else { "granite" };
                let title = format!("geology catalogue region {} sample {i} mineral {subject}", i % 23);
                meta_record(&format!("sample-{i:04}"), [1.0; 3], json!({"title":title}))
            })
            .collect();
        let snapshot = put(&fixture, 193_002, &rows, true).await;
        let query = [("title", "quartz")];
        let k = NonZeroUsize::new(10).expect("positive limit");
        let (reference, _) = compare(&snapshot, &query, k.get(), None).await;
        assert_eq!(reference.len(), k.get());
        let mut scan = Measurements::default();
        let mut indexed = Measurements::default();
        // Warm both paths above, then alternate the order in each measured pair.
        for i in 0..100 {
            for use_index in [i % 2 == 0, i % 2 != 0] {
                let before = snapshot.io_snapshot();
                let start = Instant::now();
                let (hits, rows_read, scanned, measurements) = if use_index {
                    let (hits, obs) = snapshot.search_text(&query, k, None).await.expect("inverted query");
                    (hits, obs.rows_read, obs.text_rows_scanned, &mut indexed)
                } else {
                    let (hits, rows) = search_with_rows_read(&snapshot.dataset, &snapshot.info().index.search, &query, k, None)
                        .await
                        .expect("reference query");
                    (hits, rows, rows, &mut scan)
                };
                measurements.latency.push(start.elapsed());
                measurements.read_bytes += snapshot.io_snapshot().read_bytes - before.read_bytes;
                measurements.rows_read += rows_read;
                measurements.text_rows_scanned += scanned;
                assert_same_results(&reference, &hits);
            }
        }
        scan.report("scan");
        indexed.report("inverted");
        assert_eq!(indexed.text_rows_scanned, 0);
        assert!(indexed.rows_read < scan.rows_read);
        assert!(scan.text_rows_scanned >= 100 * 1024);
    })
    .await
    .expect("selective query measurement timed out");
}
