// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Unit and integration tests for full-text inverted index construction, coverage transitions,
//! analyzer parity, unpublished candidate isolation, and multi-batch TextBuild recovery.

use super::*;
use crate::lance::inverted::{FieldCorpusBm25Stats, SnapshotInvertedIndex, rank_inverted_matches_with_keys};
use crate::lance::{SearchConfiguration, VectorProjection, VectorRecord};
use crate::table_catalog::{
    CatalogCommitId, CatalogContentSha256, CatalogFormat, CatalogName, CatalogObjectKey, CatalogResourceIdentity, Namespace,
};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::time::Duration;

fn meta_record(key: &str, v: [f32; 3], meta: serde_json::Value) -> VectorRecord {
    VectorRecord {
        key: key.to_owned(),
        data: v.to_vec(),
        metadata: Some(meta.as_object().expect("metadata JSON object").clone()),
    }
}

async fn current_index_spec(
    fixture: &CatalogFixture,
    access: &crate::storage_api::vector::ManagedObjectAccess,
) -> super::super::VectorIndexManifestSpec {
    let (adapter, _) = reopen_maintenance_adapter(fixture).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    adapter.open_current(access, &resource).await.unwrap().info().index.clone()
}

/// Extract a canonical per-field map `key -> (field_len, BTreeMap<term, tf>)` across all live rows
/// in `snapshot` from its persisted `SnapshotInvertedIndex` so two independent indexes over the
/// same logical live dataset can be compared regardless of physical fragment partitioning.
async fn extract_logical_corpus_view(
    snapshot: &super::super::DatasetSnapshot<crate::table_catalog::test_support::TestCatalogObjectBackend>,
    inverted: &SnapshotInvertedIndex,
) -> BTreeMap<String, (FieldCorpusBm25Stats, BTreeMap<String, (u32, BTreeMap<String, u32>)>)> {
    let mut all_row_ids = BTreeSet::new();
    for (&(_, frag_id), artifact) in &inverted.fragments {
        for entry in &artifact.doc_lengths {
            all_row_ids.insert((frag_id << 32) | u64::from(entry.row_offset));
        }
    }
    let row_id_list: Vec<u64> = all_row_ids.into_iter().collect();
    let hydrated = snapshot
        .take_rows(
            &row_id_list,
            VectorProjection {
                data: false,
                metadata: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(hydrated.len(), row_id_list.len());
    let key_by_row_id: BTreeMap<u64, String> = row_id_list.into_iter().zip(hydrated.into_iter().map(|p| p.key)).collect();

    let mut out = BTreeMap::new();
    for field_name in inverted.manifest.fields.keys() {
        let mut stats = inverted
            .corpus_bm25_stats(field_name)
            .expect("corpus stats for configured field");
        stats.covered_fragments = 0;
        stats.config_version = 0;
        let mut docs: BTreeMap<String, (u32, BTreeMap<String, u32>)> = BTreeMap::new();
        for (&(ref f, frag_id), artifact) in &inverted.fragments {
            if f != field_name {
                continue;
            }
            let mut tf_by_offset: BTreeMap<u32, BTreeMap<String, u32>> = BTreeMap::new();
            for term_entry in &artifact.terms {
                for posting in &term_entry.postings {
                    assert!(
                        tf_by_offset
                            .entry(posting.row_offset)
                            .or_default()
                            .insert(term_entry.term.clone(), posting.tf)
                            .is_none(),
                        "duplicate posting for term {} at offset {}",
                        term_entry.term,
                        posting.row_offset
                    );
                }
            }
            for len_entry in &artifact.doc_lengths {
                let row_id = (frag_id << 32) | u64::from(len_entry.row_offset);
                let key = key_by_row_id
                    .get(&row_id)
                    .unwrap_or_else(|| panic!("missing live row key for row_id {row_id}"))
                    .clone();
                let terms = tf_by_offset.remove(&len_entry.row_offset).unwrap_or_default();
                let sum_tf: u32 = terms.values().copied().sum();
                assert_eq!(sum_tf, len_entry.field_len);
                assert!(
                    docs.insert(key.clone(), (len_entry.field_len, terms)).is_none(),
                    "duplicate live key {key} across inverted fragments for field {field_name}"
                );
            }
            assert!(tf_by_offset.is_empty(), "postings found without doc_lengths entry");
        }
        out.insert(field_name.clone(), (stats, docs));
    }
    out
}

#[tokio::test]
async fn inverted_index_shared_analyzer_parity_all_languages_cjk_arrays_and_bm25_scores() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (fixture, _, access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
        let resource =
            CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();

        // Configure 10 full-text fields spanning raw unicode, European stemmers/stopwords, CJK, and non-filterable `private`.
        let configured_fields: BTreeMap<String, Option<String>> = [
            ("raw", None),
            ("private", Some("en")),
            ("lang_de", Some("de")),
            ("lang_es", Some("es")),
            ("lang_fr", Some("fr")),
            ("lang_it", Some("it")),
            ("lang_nl", Some("nl")),
            ("lang_pt", Some("pt")),
            ("lang_zh", Some("zh")),
            ("lang_ja_ko", Some("ja")),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.map(str::to_owned)))
        .collect();

        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 110_001).await;
            req.parts.operation = "update-metadata-configuration".into();
            let updated = adapter
                .update_metadata_configuration(&access, req, configured_fields.clone())
                .await
                .unwrap();
            assert!(updated.build.is_none(), "empty index activates all 10 fields immediately");
        }

        // Also validate `ko` separately after testing the first 10 fields, or test all 10 here first.
        let overlong_token = "x".repeat(256);
        let max_valid_token = "y".repeat(255);
        let frag0_rows = vec![
            meta_record(
                "doc-1",
                [1.0, 0.0, 0.0],
                json!({
                    "raw": format!("Alpha-Beta {overlong_token} {max_valid_token}"),
                    "private": ["The foxes are running quickly", "running bright"],
                    "lang_de": "Die Häuser und Bäume laufen",
                    "lang_es": "Los gatos corriendo rápidamente",
                    "lang_fr": "Les chevaux couraient dans les jardins",
                    "lang_it": "I ragazzi correvano nei giardini",
                    "lang_nl": "De kinderen liepen door de straten",
                    "lang_pt": "Os gatos corriam pelos jardins",
                    "lang_zh": "中文全文检索与向量混合排序测试",
                    "lang_ja_ko": "日本語の全文検索インデックスと形態素解析"
                }),
            ),
            meta_record(
                "doc-2",
                [0.0, 1.0, 0.0],
                json!({
                    "raw": "alpha",
                    "private": "the lazy dog and bright fox",
                    "lang_de": "Das Haus am Baum",
                    "lang_es": "Un gato corre",
                    "lang_fr": "Un jardin fleuri",
                    "lang_it": "Un giardino verde",
                    "lang_nl": "Een straat in de stad",
                    "lang_pt": "Um jardim bonito",
                    "lang_zh": ["全文检索", "倒排索引文件校验"],
                    "lang_ja_ko": "全文検索とベクトル検索の統合"
                }),
            ),
        ];
        let frag1_rows = vec![
            meta_record(
                "doc-3",
                [0.0, 0.0, 1.0],
                json!({
                    // Non-string, empty string, and missing fields must produce 0 tokens without error.
                    "raw": 42,
                    "private": "",
                    "lang_zh": [],
                    "lang_ja_ko": true
                }),
            ),
            meta_record(
                "doc-4",
                [1.0, 1.0, 0.0],
                json!({
                    "raw": ["BETA", "alpha"],
                    "private": "running foxes running",
                    "lang_zh": "向量数据库全文检索",
                    "lang_ja_ko": "インデックス構築"
                }),
            ),
        ];

        for (offset, batch) in [frag0_rows, frag1_rows].into_iter().enumerate() {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 110_010 + offset as u128).await;
            req.parts.operation = "put-vectors".into();
            adapter.put_vectors(&access, req, &batch).await.unwrap();
        }

        let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
        let snapshot = adapter.open_current(&access, &resource).await.unwrap();
        let report = snapshot
            .verify_inverted_index_against_ground_truth()
            .await
            .expect("inverted index matches ground truth");
        assert_eq!(report.field_stats["raw"].covered_fragments, 2);
        assert_eq!(report.active_fields.len(), 10);
        assert!(report.building_fields.is_empty());
        assert_eq!(report.verified_artifacts, 20);

        let inverted = snapshot.read_inverted_index().await.unwrap().unwrap();
        // Overlong (>255 byte) token must be excluded while 255-byte token is indexed.
        let raw_stats = inverted.corpus_bm25_stats("raw").unwrap();
        assert!(!raw_stats.doc_frequencies.contains_key(&overlong_token));
        assert_eq!(raw_stats.doc_frequencies.get(&max_valid_token), Some(&1));

        // Verify bit/float-exact BM25 score and ranking parity against `DatasetSnapshot::text_matches`!
        let queries_to_verify: &[Vec<(&str, &str)>] = &[
            vec![("raw", "ALPHA")],
            vec![("raw", &max_valid_token)],
            vec![("raw", &overlong_token)],
            vec![("private", "Run Fox")],
            vec![("lang_de", "Häuser")],
            vec![("lang_es", "corriendo")],
            vec![("lang_fr", "jardins")],
            vec![("lang_it", "giardini")],
            vec![("lang_nl", "straten")],
            vec![("lang_pt", "jardins")],
            vec![("lang_zh", "全文检索")],
            vec![("lang_ja_ko", "全文検索 インデックス")],
            vec![("private", "running"), ("lang_zh", "向量"), ("raw", "beta")],
        ];

        for query in queries_to_verify {
            let expected = snapshot
                .text_matches(query, NonZeroUsize::new(10).unwrap(), None)
                .await
                .unwrap();
            let scored = inverted.score_bm25_rows(query, NonZeroUsize::new(1024).unwrap()).unwrap();
            let row_ids: Vec<u64> = scored.iter().map(|s| s.row_id).collect();
            let hydrated = snapshot
                .take_rows(
                    &row_ids,
                    VectorProjection {
                        data: false,
                        metadata: false,
                    },
                )
                .await
                .unwrap();
            let keys_by_row: BTreeMap<u64, String> = row_ids.into_iter().zip(hydrated.into_iter().map(|r| r.key)).collect();
            let actual = rank_inverted_matches_with_keys(scored, &keys_by_row, NonZeroUsize::new(10).unwrap()).unwrap();
            assert_eq!(
                actual.len(),
                expected.len(),
                "result count mismatch for query {query:?}: actual={actual:?}, expected={expected:?}"
            );
            for (act, exp) in actual.iter().zip(expected.iter()) {
                assert_eq!(act.key, exp.key, "key rank mismatch for query {query:?}");
                assert_eq!(act.row_id, exp.row_id, "row_id mismatch for query {query:?}");
                assert_eq!(act.scores.len(), exp.scores.len());
                for ((ak, av), (ek, ev)) in act.scores.iter().zip(exp.scores.iter()) {
                    assert_eq!(ak, ek);
                    assert!(
                        (av - ev).abs() <= 1e-6,
                        "BM25 score mismatch on {ak} for {}: actual={av}, expected={ev}",
                        act.key
                    );
                }
            }
        }

        // Also verify Korean (`ko`) analyzer parity by deleting `lang_nl` then adding `lang_ko`.
        let mut ko_fields = configured_fields;
        ko_fields.remove("lang_nl");
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 110_029).await;
            req.parts.operation = "update-metadata-configuration".into();
            let removed = adapter
                .update_metadata_configuration(&access, req, ko_fields.clone())
                .await
                .unwrap();
            assert!(removed.build.is_none(), "field removal alone never enters BUILDING");
        }
        ko_fields.insert("lang_ko".into(), Some("ko".into()));
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 110_030).await;
            req.parts.operation = "update-metadata-configuration".into();
            let search = adapter.update_metadata_configuration(&access, req, ko_fields).await.unwrap();
            assert!(search.build.is_some());
        }
        // Complete `TextBuild` for `lang_ko` and insert Korean documents.
        loop {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = adapter.open_current(&access, &resource).await.unwrap();
            if snap.info().index.search.build.is_none() {
                break;
            }
            let mut req =
                maintenance_request(&fixture, &access, &snap.info().index, 110_040 + snap.info().manifest_version as u128).await;
            req.parts.operation = "text-build".into();
            adapter.build_text_batch(snap, req).await.unwrap();
        }
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 110_060).await;
            req.parts.operation = "put-vectors".into();
            adapter
                .put_vectors(
                    &access,
                    req,
                    &[meta_record(
                        "doc-ko",
                        [0.5, 0.5, 0.5],
                        json!({"lang_ko": "한국어 전문 검색 역색인 테스트"}),
                    )],
                )
                .await
                .unwrap();
        }
        let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
        let ko_snap = adapter.open_current(&access, &resource).await.unwrap();
        ko_snap.verify_inverted_index_against_ground_truth().await.unwrap();
        let ko_expected = ko_snap
            .text_matches(&[("lang_ko", "역색인")], NonZeroUsize::new(5).unwrap(), None)
            .await
            .unwrap();
        assert_eq!(ko_expected.len(), 1);
        assert_eq!(ko_expected[0].key, "doc-ko");
        let ko_inv = ko_snap.read_inverted_index().await.unwrap().unwrap();
        let ko_scored = ko_inv
            .score_bm25_rows(&[("lang_ko", "역색인")], NonZeroUsize::new(5).unwrap())
            .unwrap();
        assert_eq!(ko_scored.len(), 1);
        assert_eq!(ko_scored[0].row_id, ko_expected[0].row_id);
    })
    .await
    .expect("analyzer parity test timed out");
}

#[tokio::test]
async fn inverted_index_fragment_coverage_across_put_overwrite_delete_compaction_and_gc_closure() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (fixture, _, access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
        let resource =
            CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();

        let fields: BTreeMap<String, Option<String>> =
            [("title".to_owned(), None), ("private".to_owned(), Some("en".to_owned()))]
                .into_iter()
                .collect();
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 120_001).await;
            req.parts.operation = "update-metadata-configuration".into();
            adapter.update_metadata_configuration(&access, req, fields).await.unwrap();
        }

        // Write 3 separate fragments: f0 (2 rows), f1 (2 rows), f2 (3 rows).
        let batches = [
            vec![
                meta_record("f0-a", [1.0, 0.0, 0.0], json!({"title": "mercury", "private": "orbiting sun"})),
                meta_record("f0-b", [1.0, 1.0, 0.0], json!({"title": "venus", "private": "cloudy sky"})),
            ],
            vec![
                meta_record("f1-a", [0.0, 1.0, 0.0], json!({"title": "earth", "private": "running rivers"})),
                meta_record("f1-b", [0.0, 1.0, 1.0], json!({"title": "mars", "private": "red canyon"})),
            ],
            vec![
                meta_record("f2-a", [0.0, 0.0, 1.0], json!({"title": "jupiter", "private": "giant storm"})),
                meta_record("f2-b", [1.0, 0.0, 1.0], json!({"title": "saturn", "private": "icy rings"})),
                meta_record("f2-c", [1.0, 1.0, 1.0], json!({"title": "uranus", "private": "tilted axis"})),
            ],
        ];
        for (i, batch) in batches.into_iter().enumerate() {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 120_010 + i as u128).await;
            req.parts.operation = "put-vectors".into();
            adapter.put_vectors(&access, req, &batch).await.unwrap();
        }

        let initial_artifacts = {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = adapter.open_current(&access, &resource).await.unwrap();
            snap.verify_inverted_index_against_ground_truth().await.unwrap();
            let inv = snap.inverted_manifest().unwrap().unwrap();
            assert_eq!(inv.artifacts.len(), 6);
            inv.artifacts
                .into_iter()
                .map(|a| ((a.field_name, a.fragment_id), a.artifact_id))
                .collect::<BTreeMap<_, _>>()
        };

        // 1. Append new fragment f3 without touching f0..f2 -> f0..f2 artifact UUIDs must be reused verbatim!
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 120_020).await;
            req.parts.operation = "put-vectors".into();
            adapter
                .put_vectors(
                    &access,
                    req,
                    &[meta_record(
                        "f3-a",
                        [2.0, 0.0, 0.0],
                        json!({"title": "neptune", "private": "deep blue"}),
                    )],
                )
                .await
                .unwrap();
        }
        let after_append = {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = adapter.open_current(&access, &resource).await.unwrap();
            snap.verify_inverted_index_against_ground_truth().await.unwrap();
            let inv = snap.inverted_manifest().unwrap().unwrap();
            assert_eq!(inv.artifacts.len(), 8);
            for ((field, frag), old_id) in &initial_artifacts {
                assert_eq!(
                    inv.artifact_for(field, *frag).unwrap().artifact_id,
                    *old_id,
                    "untouched fragment {frag} field {field} must reuse its existing artifact"
                );
            }
            inv
        };

        // 2. Same-key overwrite on `f1-a` -> f1 gets a deletion vector and rebuilt inverted artifact; f0, f2, f3 reused!
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 120_021).await;
            req.parts.operation = "put-vectors".into();
            adapter
                .put_vectors(
                    &access,
                    req,
                    &[meta_record(
                        "f1-a",
                        [0.0, 2.0, 0.0],
                        json!({"title": "terra", "private": "oceans and forests"}),
                    )],
                )
                .await
                .unwrap();
        }
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = adapter.open_current(&access, &resource).await.unwrap();
            snap.verify_inverted_index_against_ground_truth().await.unwrap();
            let inv = snap.inverted_manifest().unwrap().unwrap();
            for field in ["title", "private"] {
                let f1_art = inv.artifact_for(field, 1).unwrap();
                assert_ne!(f1_art.artifact_id, after_append.artifact_for(field, 1).unwrap().artifact_id);
                assert_eq!(f1_art.deletion.unwrap().num_deleted_rows, 1);
                assert_eq!(f1_art.live_rows, 1);
                for untouched in [0_u64, 2, 3] {
                    assert_eq!(
                        inv.artifact_for(field, untouched).unwrap().artifact_id,
                        after_append.artifact_for(field, untouched).unwrap().artifact_id
                    );
                }
            }
            // Old overwritten term "earth" must be completely absent from corpus stats.
            let loaded = snap.read_inverted_index().await.unwrap().unwrap();
            assert!(
                !loaded
                    .corpus_bm25_stats("title")
                    .unwrap()
                    .doc_frequencies
                    .contains_key("earth")
            );
            assert_eq!(loaded.corpus_bm25_stats("title").unwrap().doc_frequencies.get("terra"), Some(&1));
        }

        // 3. Partial DeleteVectors (`f2-b`) + full-fragment DeleteVectors (`f0-a`, `f0-b`)!
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 120_022).await;
            req.parts.operation = "delete-vectors".into();
            adapter
                .delete_vectors(&access, req, &["f2-b".into(), "f0-a".into(), "f0-b".into()])
                .await
                .unwrap();
        }
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = adapter.open_current(&access, &resource).await.unwrap();
            snap.verify_inverted_index_against_ground_truth().await.unwrap();
            let inv = snap.inverted_manifest().unwrap().unwrap();
            assert!(
                inv.artifact_for("title", 0).is_none() && inv.artifact_for("private", 0).is_none(),
                "fully deleted fragment 0 must have its inverted artifacts retired"
            );
            let f2_title = inv.artifact_for("title", 2).unwrap();
            assert_eq!(f2_title.live_rows, 2);
            assert_eq!(f2_title.deletion.unwrap().num_deleted_rows, 1);
        }

        // 4. Two-stage Lance Compaction (`ReserveFragments` + `Rewrite`) + `prepare_exact_catalog_candidate` recovery check!
        let authorizer = Arc::new(TestPublicationAdmission {
            resource: resource.clone(),
            pause_at: usize::MAX,
            allowed: std::sync::atomic::AtomicBool::new(true),
            candidates: tokio::sync::Mutex::new(Vec::new()),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let (comp_adapter, comp_access) = reopen_maintenance_adapter(&fixture).await;
        let control = maintenance_control();
        let comp_adapter = comp_adapter
            .with_maintenance_publication_authorizer(authorizer)
            .unwrap()
            .with_maintenance_control(control.clone())
            .unwrap();
        let index = current_index_spec(&fixture, &comp_access).await;
        let reserved_recovery_req = maintenance_request(&fixture, &comp_access, &index, 120_030).await;
        let comp_req = maintenance_request(&fixture, &comp_access, &index, 120_030).await;
        let base = comp_adapter.maintenance_base(&comp_access, &comp_req).await.unwrap();
        assert!(base.dataset.get_fragments().len() >= 3);
        let task = super::super::commit::plan_bounded_compaction_task(&base.dataset)
            .await
            .unwrap()
            .expect("small fragments eligible for compaction");
        let rewrite_res = task.execute(&base.dataset).await.unwrap();
        let expected_fragments = rewrite_res.new_fragments.len() as u32;
        let handler = comp_adapter.compaction_handler(
            comp_req,
            CatalogCommitId::try_new(uuid::Uuid::from_u128(120_031).to_string()).unwrap(),
            expected_fragments,
            control,
        );
        let pause = handler.pause_after_reserve();
        let mut working = comp_adapter
            .open_for_compaction(base.info().manifest_version, handler.clone())
            .await
            .unwrap();
        let compaction_opts = super::super::dataset::compaction_options();
        let mut commit_fut = Box::pin(lance::dataset::optimize::commit_compaction(
            &mut working,
            vec![rewrite_res],
            Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
            &compaction_opts,
        ));
        tokio::select! {
            res = &mut commit_fut => panic!("compaction bypassed reserve pause: {res:?}"),
            _ = pause.entered.notified() => {}
        }
        let mut rewrite_recovery_req = maintenance_request(&fixture, &comp_access, &index, 120_031).await;
        rewrite_recovery_req.parts.operation = "rewrite".into();
        pause.release.notify_one();
        commit_fut.await.unwrap();
        drop(working);
        drop(base);
        drop(comp_adapter);

        let head_after_compact = fixture
            .store
            .read_catalog_head(
                access.bucket(),
                &Namespace::parse("indexes").unwrap(),
                &CatalogName::parse("service-index").unwrap(),
            )
            .await
            .unwrap();

        let (restarted, restarted_access) = reopen_maintenance_adapter(&fixture).await;
        restarted
            .prepare_exact_catalog_candidate(
                reserved_recovery_req,
                rewrite_recovery_req.parts.expected_head.metadata().unwrap(),
                rewrite_recovery_req.parts.expected_head.format_descriptor().unwrap(),
            )
            .await
            .expect("exact reserve-fragments candidate recovery with inverted index");
        restarted
            .prepare_exact_catalog_candidate(
                rewrite_recovery_req,
                head_after_compact.metadata(),
                head_after_compact.format_descriptor(),
            )
            .await
            .expect("exact rewrite candidate recovery with inverted index");

        let compacted_snap = restarted.open_current(&restarted_access, &resource).await.unwrap();
        assert_eq!(compacted_snap.dataset.get_fragments().len(), 1);
        let report = compacted_snap.verify_inverted_index_against_ground_truth().await.unwrap();
        assert_eq!(report.field_stats["title"].covered_fragments, 1);
        assert_eq!(report.verified_artifacts, 2);

        // Compare indexed BM25 results directly against metered source records after compaction.
        let metered_budget = Arc::new(crate::lance::ListVectorsMemoryBudget::default());
        let mut metered_stream = compacted_snap
            .list_metered_stream(
                0,
                std::num::NonZeroU8::new(1).unwrap(),
                VectorProjection {
                    data: true,
                    metadata: true,
                },
                None,
                Some(metered_budget),
            )
            .await
            .unwrap();
        let mut metered_records = BTreeMap::new();
        let mut total_processed_bytes = 0_usize;
        let mut total_decoded_bytes = 0_usize;
        while let Some(batch) = futures::TryStreamExt::try_next(&mut metered_stream).await.unwrap() {
            for row in 0..batch.len() {
                total_processed_bytes += batch.row_processed_bytes(row).unwrap();
            }
            for rec in batch.decode_all().unwrap() {
                total_decoded_bytes += crate::lance::estimate_decoded_vector_bytes(
                    std::mem::size_of::<crate::lance::ProjectedVector>(),
                    &rec.key,
                    rec.data.as_deref(),
                    rec.metadata.as_ref(),
                );
                metered_records.insert(rec.key.clone(), rec);
            }
        }
        assert!(total_processed_bytes > 0 && total_decoded_bytes > 0);
        assert_eq!(
            metered_records.keys().map(String::as_str).collect::<Vec<_>>(),
            vec!["f1-a", "f1-b", "f2-a", "f2-c", "f3-a"]
        );
        assert_eq!(metered_records["f1-a"].metadata.as_ref().unwrap()["title"], json!("terra"));

        let compacted_inverted = compacted_snap.read_inverted_index().await.unwrap().unwrap();
        let top_k = NonZeroUsize::new(10).unwrap();
        for (query, expected_keys) in [
            (vec![("title", "terra")], vec!["f1-a"]),
            (vec![("title", "earth")], vec![]),
            (vec![("title", "saturn")], vec![]),
            (vec![("title", "mercury")], vec![]),
            (vec![("title", "neptune")], vec!["f3-a"]),
            (vec![("private", "oceans")], vec!["f1-a"]),
        ] {
            let source_matches = compacted_snap.text_matches(&query, top_k, None).await.unwrap();
            let scored = compacted_inverted.score_bm25_rows(&query, top_k).unwrap();
            let row_ids: Vec<u64> = scored.iter().map(|s| s.row_id).collect();
            let hydrated = compacted_snap
                .take_rows(
                    &row_ids,
                    VectorProjection {
                        data: false,
                        metadata: false,
                    },
                )
                .await
                .unwrap();
            let keys_by_row: BTreeMap<u64, String> = row_ids.into_iter().zip(hydrated.into_iter().map(|r| r.key)).collect();
            let indexed_matches = rank_inverted_matches_with_keys(scored, &keys_by_row, top_k).unwrap();
            assert_eq!(indexed_matches, source_matches, "post-compaction query {query:?}");
            assert_eq!(indexed_matches.iter().map(|m| m.key.as_str()).collect::<Vec<_>>(), expected_keys);
            for m in &indexed_matches {
                assert!(metered_records.contains_key(&m.key));
            }
        }

        // Verify GC reference closure for the compacted manifest root alone (`collect_history_references` on latest version)
        // includes the live `.rfts` files and excludes superseded pre-compaction `.rfts` files.
        let latest_version = {
            let (guard, _) = fixture
                .store
                .begin_vector_operation(
                    access.bucket(),
                    &Namespace::parse("indexes").unwrap(),
                    &CatalogName::parse("service-index").unwrap(),
                )
                .await
                .unwrap();
            let history = fixture
                .store
                .read_vector_maintenance_history_with_guard(&guard)
                .await
                .unwrap();
            history.into_iter().next().expect("latest committed version")
        };
        assert_eq!(latest_version.metadata(), head_after_compact.metadata());
        let single_root_refs = restarted.collect_history_references(vec![latest_version]).await.unwrap();
        let referenced_keys: BTreeSet<&str> = single_root_refs.iter().map(|r| r.object_key().as_str()).collect();
        let live_inv = compacted_snap.inverted_manifest().unwrap().unwrap();
        for art in &live_inv.artifacts {
            let key = art.object_key(&resource).unwrap();
            assert!(
                referenced_keys.contains(key.as_str()),
                "live inverted artifact {key:?} missing from GC closure"
            );
        }
        for old_id in initial_artifacts.values() {
            let old_key = format!("{}_indices/{old_id}/inverted.rfts", resource.dataset_prefix());
            assert!(
                !referenced_keys.contains(old_key.as_str()),
                "retired pre-compaction inverted artifact {old_key} must not be retained by compacted head"
            );
        }
    })
    .await
    .expect("fragment coverage lifecycle test timed out");
}

#[tokio::test]
async fn inverted_index_unpublished_candidates_invisible_and_tampered_artifact_fails_closed() {
    use lance::dataset::write::DeleteBuilder;
    use lance_table::format::{ManifestBuildConfig, pb};

    tokio::time::timeout(Duration::from_secs(60), async {
        let (fixture, _, access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
        let resource =
            CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
        let bucket_id = resource.storage_bucket_id().to_string();

        let fields: BTreeMap<String, Option<String>> = [("title".to_owned(), Some("en".to_owned()))].into_iter().collect();
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 130_001).await;
            req.parts.operation = "update-metadata-configuration".into();
            adapter.update_metadata_configuration(&access, req, fields).await.unwrap();
        }
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 130_002).await;
            req.parts.operation = "put-vectors".into();
            adapter
                .put_vectors(
                    &access,
                    req,
                    &[
                        meta_record("k1", [1.0, 0.0, 0.0], json!({"title": "committed alpha"})),
                        meta_record("k2", [0.0, 1.0, 0.0], json!({"title": "committed beta"})),
                    ],
                )
                .await
                .unwrap();
        }

        let committed_rfts_before: BTreeSet<String> = {
            let state = fixture.backend.state.lock().await;
            state
                .objects
                .keys()
                .filter(|(b, k)| b == &bucket_id && k.ends_with("/inverted.rfts"))
                .map(|(_, k)| k.clone())
                .collect()
        };
        assert_eq!(committed_rfts_before.len(), 1);

        // Stage an UNPUBLISHED candidate (delete `k2`) via `prepare_candidate_manifest_for_test` without committing to Catalog!
        let prepared_uncommitted = {
            let (stager, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 130_003).await;
            req.parts.operation = "delete-vectors".into();
            let base = stager.write_base(&access, &req).await.unwrap();
            let uncommitted_del = DeleteBuilder::new(base.dataset.clone(), "key = 'k2'")
                .conflict_retries(0)
                .execute_uncommitted()
                .await
                .unwrap();
            assert_eq!(uncommitted_del.num_deleted_rows, 1);
            let tx_pb = pb::Transaction::try_from(&uncommitted_del.transaction).unwrap();
            let build_cfg = ManifestBuildConfig::default().with_timestamp_nanos(0);
            let (mut candidate_manifest, candidate_indices) = uncommitted_del
                .transaction
                .build_manifest(Some(base.dataset.manifest()), Vec::new(), "", &build_cfg)
                .unwrap();
            candidate_manifest.version = base.info().manifest_version + 1;
            stager
                .prepare_candidate_manifest_for_test(
                    &req,
                    &mut candidate_manifest,
                    (!candidate_indices.is_empty()).then_some(candidate_indices),
                    Some(lance_table::format::Transaction::from(tx_pb)),
                )
                .await
                .unwrap()
        };

        // Confirm the unpublished `.rfts` file physically exists in object storage.
        let unpublished_rfts_keys: Vec<String> = {
            let state = fixture.backend.state.lock().await;
            state
                .objects
                .keys()
                .filter(|(b, k)| b == &bucket_id && k.ends_with("/inverted.rfts") && !committed_rfts_before.contains(k))
                .map(|(_, k)| k.clone())
                .collect()
        };
        assert_eq!(unpublished_rfts_keys.len(), 1, "staged candidate wrote one unpublished .rfts");
        let unpublished_key = CatalogObjectKey::try_new(unpublished_rfts_keys[0].clone()).unwrap();

        // 1. A fresh reader opening the committed Catalog head MUST NOT see the unpublished artifact
        // in `inverted_manifest()` AND `try_read_bound_auxiliary_object` MUST reject reading it!
        {
            let (reader, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = reader.open_current(&access, &resource).await.unwrap();
            let inv = snap.inverted_manifest().unwrap().unwrap();
            assert_eq!(inv.artifacts.len(), 1);
            assert!(committed_rfts_before.contains(inv.artifacts[0].object_key(&resource).unwrap().as_str()));

            let (hits, observation) = snap.search_text(&[("title", "beta")], NonZeroUsize::MIN, None).await.unwrap();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].key, "k2", "an unpublished deletion must not affect the ranking");
            assert_eq!(observation.indexed_fragments, 1);
            assert_eq!(observation.text_rows_scanned, 0);

            let source = crate::lance::inverted::query::TextSource {
                budget: &crate::lance::inverted::query::new_budget(),
                dataset: &snap.dataset,
                objects: reader.managed_store_for_test(),
                resource: &resource,
                config: &snap.info().index.search,
            };
            let before = snap.io_snapshot();
            let plan = source
                .prepare(&inv, &[("title", "beta")], NonZeroUsize::MIN, 0, None)
                .expect("prepare uncached search");
            let (reread, observed) = source
                .search(&inv, plan, NonZeroUsize::MIN, None)
                .await
                .expect("search without a projection cache");
            assert_eq!(reread[0].scores, hits[0].scores);
            assert_eq!(reread[0].key, hits[0].key);
            assert_eq!(observed, observation);
            assert!(snap.io_snapshot().read_bytes - before.read_bytes >= inv.artifacts[0].size_bytes * 2);

            let denied = snap.try_read_bound_auxiliary_object(&unpublished_key).await.unwrap_err();
            assert!(
                matches!(denied, LanceManifestError::ReferenceMismatch { .. }),
                "unpublished .rfts must be invisible and rejected by ManagedObjectStore binding, got {denied:?}"
            );

            // Candidate GC reference collection DOES protect the unpublished `.rfts` while the candidate log is active.
            let candidate_closure = reader
                .collect_candidate_references(prepared_uncommitted.candidate_metadata(), prepared_uncommitted.format_descriptor())
                .await
                .unwrap();
            assert!(
                candidate_closure.iter().any(|r| r.object_key() == &unpublished_key),
                "unresolved candidate closure must include the candidate's .rfts object"
            );
        }

        // 2. Corrupt 1 bit inside the committed `.rfts` body (preserving revision/size so object HEAD passes)
        // and verify `read_inverted_index()` fails closed with `DigestMismatch`!
        let committed_rfts_key = committed_rfts_before.into_iter().next().unwrap();
        {
            let mut state = fixture.backend.state.lock().await;
            let stored = state
                .objects
                .get_mut(&(bucket_id.clone(), committed_rfts_key.clone()))
                .expect("committed .rfts in backend");
            let mid = stored.data.len() / 2;
            stored.data[mid] ^= 0x01;
        }
        {
            let (reader, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = reader.open_current(&access, &resource).await.unwrap();
            let result = snap.search_text(&[("title", "beta")], NonZeroUsize::MIN, None).await;
            assert!(matches!(
                result,
                Err(super::super::DatasetError::Manifest(LanceManifestError::DigestMismatch))
            ));
            let err = snap.read_inverted_index().await.unwrap_err();
            assert!(
                matches!(err, super::super::DatasetError::Manifest(LanceManifestError::DigestMismatch)),
                "1-bit corruption in persisted .rfts must fail closed with DigestMismatch, got {err:?}"
            );
        }
    })
    .await
    .expect("unpublished isolation & tamper test timed out");
}

#[tokio::test]
async fn inverted_index_multi_batch_text_build_concurrent_mutations_and_duplicate_worker_idempotency() {
    tokio::time::timeout(Duration::from_secs(90), async {
        // Primary index starts WITHOUT full-text fields, accumulates 4,500 rows across 3 fragments (> 4,096 row batch bound),
        // then activates `UpdateMetadataConfiguration` and runs multi-batch `TextBuild` concurrently with inserts,
        // same-key overwrites, deletes, and a duplicate competing batch worker!
        let (fixture, _, access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
        let resource =
            CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();

        let make_row = |i: usize, rev: &str| -> VectorRecord {
            meta_record(
                &format!("row-{i:04}"),
                [(i % 17) as f32, ((i / 17) % 17) as f32, 1.0],
                json!({
                    "title": format!("section-{} {rev} topic-{}", i % 11, i % 7),
                    "private": [
                        format!("running experiment {} revision {rev}", i % 23),
                        format!("中文索引段落{}", i % 13)
                    ]
                }),
            )
        };

        let mut expected_live: BTreeMap<String, VectorRecord> = BTreeMap::new();
        for chunk_idx in 0..3_usize {
            let start = chunk_idx * 1500;
            let rows: Vec<VectorRecord> = (start..start + 1500).map(|i| make_row(i, "v0")).collect();
            for r in &rows {
                expected_live.insert(r.key.clone(), r.clone());
            }
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 140_001 + chunk_idx as u128).await;
            req.parts.operation = "put-vectors".into();
            adapter.put_vectors(&access, req, &rows).await.unwrap();
        }

        // Enable 2 full-text fields (`title` raw, `private` `en`) -> must enter `BUILDING` (`max_fragment_id == 2`).
        let target_fields: BTreeMap<String, Option<String>> =
            [("title".to_owned(), None), ("private".to_owned(), Some("en".to_owned()))]
                .into_iter()
                .collect();
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 140_010).await;
            req.parts.operation = "update-metadata-configuration".into();
            let search: SearchConfiguration = adapter
                .update_metadata_configuration(&access, req, target_fields.clone())
                .await
                .unwrap();
            let build = search.build.expect("4,500 existing rows must enter BUILDING");
            assert_eq!(build.completed_batches, 0);
            assert_eq!(build.max_fragment_id, 2);
        }

        // Batch 1 + duplicate competing worker racing against the exact same base head!
        {
            let (worker_1, _) = reopen_maintenance_adapter(&fixture).await;
            let (worker_dup, _) = reopen_maintenance_adapter(&fixture).await;
            let snap_1 = worker_1.open_current(&access, &resource).await.unwrap();
            let snap_dup = worker_dup.open_current(&access, &resource).await.unwrap();
            let mut req_1 = maintenance_request(&fixture, &access, &snap_1.info().index, 140_020).await;
            req_1.parts.operation = "text-build".into();
            let mut req_dup = maintenance_request(&fixture, &access, &snap_dup.info().index, 140_021).await;
            req_dup.parts.operation = "text-build".into();

            // Worker 1 commits batch 1 (`completed_batches: 0 -> 1`).
            worker_1.build_text_batch(snap_1, req_1).await.unwrap();
            // Competing duplicate worker attempting to commit the same batch against stale head must fail CAS cleanly!
            let dup_err = worker_dup.build_text_batch(snap_dup, req_dup).await.unwrap_err();
            assert!(
                dup_err.is_definite_conflict(),
                "competing duplicate TextBuild batch must fail CAS with definite conflict, got {dup_err:?}"
            );
        }

        // Verify index is STILL `BUILDING` after batch 1 (4,096 of 4,500 rows processed) and concurrent foreground
        // mutations happen mid-build:
        // - Overwrite rows in already-backfilled range (`row-0010`, `row-1800`) and not-yet-backfilled range (`row-4300`)
        // - Insert brand-new rows (`row-5000..row-5020`)
        // - Delete rows from both ranges (`row-0020`, `row-2000`, `row-4350`)
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = adapter.open_current(&access, &resource).await.unwrap();
            let build = snap.info().index.search.build.as_ref().expect("still BUILDING after batch 1");
            assert_eq!(build.completed_batches, 1);

            let mut mutations = vec![
                make_row(10, "v1-overwritten"),
                make_row(1800, "v1-overwritten"),
                make_row(4300, "v1-overwritten"),
            ];
            for new_id in 5000..5020_usize {
                mutations.push(make_row(new_id, "v1-inserted"));
            }
            for r in &mutations {
                expected_live.insert(r.key.clone(), r.clone());
            }
            let mut put_req = maintenance_request(&fixture, &access, &snap.info().index, 140_030).await;
            put_req.parts.operation = "put-vectors".into();
            adapter.put_vectors(&access, put_req, &mutations).await.unwrap();
        }
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut del_req = maintenance_request(&fixture, &access, &index, 140_031).await;
            del_req.parts.operation = "delete-vectors".into();
            let del_keys = vec!["row-0020".to_owned(), "row-2000".to_owned(), "row-4350".to_owned()];
            for k in &del_keys {
                expected_live.remove(k);
            }
            adapter.delete_vectors(&access, del_req, &del_keys).await.unwrap();
        }

        // Drive remaining `TextBuild` batches until `ACTIVE` (`build.is_none()`).
        let mut batches_run = 1_usize;
        loop {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = adapter.open_current(&access, &resource).await.unwrap();
            if snap.info().index.search.build.is_none() {
                break;
            }
            assert!(batches_run < 16, "TextBuild must converge in bounded batches");
            let mut req = maintenance_request(&fixture, &access, &snap.info().index, 140_100 + batches_run as u128).await;
            req.parts.operation = "text-build".into();
            adapter.build_text_batch(snap, req).await.unwrap();
            batches_run += 1;
        }
        assert!(batches_run >= 3, "4,500 rows must take at least 2 rewrite batches + activation");

        // Verify the recovered/backfilled inverted index against ground truth on its own dataset FIRST.
        let (final_adapter, _) = reopen_maintenance_adapter(&fixture).await;
        let final_snap = final_adapter.open_current(&access, &resource).await.unwrap();
        assert_eq!(final_snap.dataset.count_rows(None).await.unwrap(), expected_live.len());
        let report = final_snap.verify_inverted_index_against_ground_truth().await.unwrap();
        assert_eq!(report.active_fields, vec!["private".to_owned(), "title".to_owned()]);
        assert!(report.building_fields.is_empty());
        let final_inverted = final_snap.read_inverted_index().await.unwrap().unwrap();
        let actual_corpus = extract_logical_corpus_view(&final_snap, &final_inverted).await;

        // Build a brand-new reference index FROM SCRATCH with `target_fields` configured before any writes,
        // ingesting the exact `expected_live` vectors cleanly, and compare field-by-field!
        let (ref_fixture, _, ref_access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
        let ref_resource =
            CatalogResourceIdentity::try_new(ref_access.bucket().clone(), ref_access.table_id().clone(), CatalogFormat::Lance)
                .unwrap();
        {
            let (ref_adapter, _) = reopen_maintenance_adapter(&ref_fixture).await;
            let ref_index = current_index_spec(&ref_fixture, &ref_access).await;
            let mut req = maintenance_request(&ref_fixture, &ref_access, &ref_index, 150_001).await;
            req.parts.operation = "update-metadata-configuration".into();
            let s = ref_adapter
                .update_metadata_configuration(&ref_access, req, target_fields)
                .await
                .unwrap();
            assert!(s.build.is_none());
        }
        let fresh_rows: Vec<VectorRecord> = expected_live.values().cloned().collect();
        for (chunk_i, chunk) in fresh_rows.chunks(500).enumerate() {
            let (ref_adapter, _) = reopen_maintenance_adapter(&ref_fixture).await;
            let ref_index = current_index_spec(&ref_fixture, &ref_access).await;
            let mut req = maintenance_request(&ref_fixture, &ref_access, &ref_index, 150_010 + chunk_i as u128).await;
            req.parts.operation = "put-vectors".into();
            ref_adapter.put_vectors(&ref_access, req, chunk).await.unwrap();
        }
        let (ref_adapter, _) = reopen_maintenance_adapter(&ref_fixture).await;
        let ref_snap = ref_adapter.open_current(&ref_access, &ref_resource).await.unwrap();
        ref_snap.verify_inverted_index_against_ground_truth().await.unwrap();
        let ref_inverted = ref_snap.read_inverted_index().await.unwrap().unwrap();
        let expected_corpus = extract_logical_corpus_view(&ref_snap, &ref_inverted).await;

        assert_eq!(
            actual_corpus, expected_corpus,
            "multi-batch TextBuild + concurrent mutations + duplicate retry must match fresh scratch build bit-for-bit"
        );
        let _ = CatalogContentSha256::digest;
    })
    .await
    .expect("multi-batch TextBuild test timed out");
}

#[tokio::test]
async fn initial_manifest_plan_is_byte_deterministic_with_multiple_fulltext_fields() {
    let (_fixture, _adapter, access) = maintenance_adapter(super::super::VectorDistanceMetric::Cosine, 4).await;
    let resource =
        CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
    let index = crate::lance::VectorIndexManifestSpec {
        schema_version: 1,
        dimension: std::num::NonZeroU32::new(4).unwrap(),
        distance_metric: super::super::VectorDistanceMetric::Cosine,
        search: SearchConfiguration {
            mode: crate::lance::VectorIndexMode::Enhanced,
            fields: BTreeMap::from([
                ("alpha".to_owned(), Some("en".to_owned())),
                ("beta".to_owned(), Some("zh".to_owned())),
                ("gamma".to_owned(), None),
            ]),
            build: None,
        },
        non_filterable_metadata_keys: BTreeSet::new(),
        encryption_descriptor_sha256: CatalogContentSha256::digest(b"sse-none"),
    };
    let commit_id = CatalogCommitId::try_new(uuid::Uuid::from_u128(0x9999_aaaa_bbbb_cccc).to_string()).unwrap();
    let expected = crate::lance::plan_initial_manifest(&resource, &index, &commit_id)
        .await
        .unwrap();
    for _ in 0..32 {
        let candidate = crate::lance::plan_initial_manifest(&resource, &index, &commit_id)
            .await
            .unwrap();
        candidate
            .verify_reserved_reference(&expected.reference)
            .expect("plan_initial_manifest must produce identical reserved reference");
        assert_eq!(candidate.bytes, expected.bytes, "plan_initial_manifest must be 100% byte-deterministic");
    }
}

#[tokio::test]
async fn unicode_lowercase_utf8_byte_expansion_indexes_backfills_and_scores_cleanly() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let (fixture, adapter, access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
        let resource =
            CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();

        // Enable `title` first, then later backfill `notes` via `TextBuild` to exercise both write and backfill paths.
        {
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 160_001).await;
            req.parts.operation = "update-metadata-configuration".into();
            adapter
                .update_metadata_configuration(&access, req, BTreeMap::from([("title".to_owned(), Some("en".to_owned()))]))
                .await
                .unwrap();
        }

        // `'İ'` (U+0130, 2 UTF-8 bytes) lowercases to `"i\u{307}"` (3 UTF-8 bytes): 100 chars = 200 bytes < 256 limit -> 300 bytes!
        // `'Ⱥ'` (U+023A, 2 UTF-8 bytes) lowercases to `'ⱥ'` (U+2C65, 3 UTF-8 bytes): 127 chars = 254 bytes < 256 limit -> 381 bytes!
        let dotted_i_100 = "İ".repeat(100);
        let stroke_a_127 = "Ⱥ".repeat(127);
        assert_eq!(dotted_i_100.len(), 200);
        assert_eq!(dotted_i_100.to_lowercase().len(), 300);
        assert_eq!(stroke_a_127.len(), 254);
        assert_eq!(stroke_a_127.to_lowercase().len(), 381);

        let rows = vec![
            meta_record(
                "u-1",
                [1.0, 0.0, 0.0],
                json!({
                    "title": format!("prefix {dotted_i_100} suffix"),
                    "notes": format!("backfill {stroke_a_127}")
                }),
            ),
            meta_record(
                "u-2",
                [0.0, 1.0, 0.0],
                json!({
                    "title": format!("{stroke_a_127} normal"),
                    "notes": dotted_i_100
                }),
            ),
        ];
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 160_002).await;
            req.parts.operation = "put-vectors".into();
            adapter.put_vectors(&access, req, &rows).await.unwrap();
        }

        // Backfill `notes` via `UpdateMetadataConfiguration` + `TextBuild`.
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 160_003).await;
            req.parts.operation = "update-metadata-configuration".into();
            let s = adapter
                .update_metadata_configuration(
                    &access,
                    req,
                    BTreeMap::from([("notes".to_owned(), None), ("title".to_owned(), Some("en".to_owned()))]),
                )
                .await
                .unwrap();
            assert!(s.is_building("notes"));
        }
        for step in 0..4_u128 {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = adapter.open_current(&access, &resource).await.unwrap();
            if snap.info().index.search.build.is_none() {
                break;
            }
            let authorizer = Arc::new(TestPublicationAdmission {
                resource: resource.clone(),
                pause_at: usize::MAX,
                allowed: std::sync::atomic::AtomicBool::new(true),
                candidates: tokio::sync::Mutex::new(Vec::new()),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            });
            let (worker, worker_access) = reopen_maintenance_adapter(&fixture).await;
            let worker = worker
                .with_maintenance_publication_authorizer(authorizer)
                .unwrap()
                .with_maintenance_control(maintenance_control())
                .unwrap();
            let index = current_index_spec(&fixture, &worker_access).await;
            let mut req = maintenance_request(&fixture, &worker_access, &index, 160_010 + step).await;
            req.parts.operation = "text-build".into();
            let base = worker.maintenance_base(&worker_access, &req).await.unwrap();
            worker.build_text_batch(base, req).await.unwrap();
        }

        let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
        let snap = adapter.open_current(&access, &resource).await.unwrap();
        assert!(snap.info().index.search.build.is_none());
        snap.verify_inverted_index_against_ground_truth()
            .await
            .expect("expanded Unicode terms must match ground truth");

        let inverted = snap.read_inverted_index().await.unwrap().unwrap();
        let top_k = NonZeroUsize::new(10).unwrap();
        for q in [
            vec![("title", dotted_i_100.as_str())],
            vec![("title", stroke_a_127.as_str())],
            vec![("notes", dotted_i_100.as_str())],
            vec![("notes", stroke_a_127.as_str())],
        ] {
            let expected_matches = snap.text_matches(&q, top_k, None).await.unwrap();
            assert_eq!(expected_matches.len(), 1);
            let scored = inverted.score_bm25_rows(&q, top_k).unwrap();
            assert_eq!(scored.len(), 1);
            let row_ids: Vec<u64> = scored.iter().map(|r| r.row_id).collect();
            let hydrated = snap
                .take_rows(
                    &row_ids,
                    VectorProjection {
                        data: false,
                        metadata: false,
                    },
                )
                .await
                .unwrap();
            let keys: BTreeMap<u64, String> = row_ids.into_iter().zip(hydrated.into_iter().map(|v| v.key)).collect();
            let actual_matches = rank_inverted_matches_with_keys(scored, &keys, top_k).unwrap();
            assert_eq!(actual_matches, expected_matches);
        }
    })
    .await
    .expect("unicode lowercase expansion test timed out");
}

#[tokio::test]
async fn candidate_verification_charges_scratch_while_the_read_buffer_is_live() {
    use crate::lance::inverted::verify_candidate_artifact;
    use crate::table_catalog::{
        VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES as UNIT, VectorMaintenanceBudgetError, VectorMaintenanceBudgets,
        VectorMaintenanceControl, VectorMaintenanceRuntimeConfig,
    };

    let (fixture, _, _) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
    update_fields(&fixture, 173_001, &[("title", None)]).await;
    let (writer, access, mut put) = text_request(&fixture, 173_002).await;
    let resource = put.parts.resource_identity.clone();
    put.parts.operation = "put-vectors".into();
    let rows = (0..48)
        .map(|row| {
            let text = (0..40).map(|n| format!("word{row}x{n}")).collect::<Vec<_>>().join(" ");
            meta_record(&format!("key{row}"), [1.0; 3], json!({"title": text}))
        })
        .collect::<Vec<_>>();
    let snapshot = writer.put_vectors(&access, put, &rows).await.expect("write indexed fragment");
    let inv = snapshot.inverted_manifest().expect("manifest").expect("active");
    let artifact = &inv.artifacts[0];
    assert_eq!(artifact.term_count, 48 * 40);
    assert!(artifact.size_bytes <= UNIT);

    let config = VectorMaintenanceRuntimeConfig::default();
    let budgets = VectorMaintenanceBudgets::new(&config, None).expect("maintenance budgets");
    let store = writer.managed_store_for_test();
    store
        .set_maintenance_control(VectorMaintenanceControl::new(
            tokio_util::sync::CancellationToken::new(),
            tokio::time::Instant::now() + Duration::from_secs(30),
            budgets.clone(),
        ))
        .expect("attach budget");
    let held = budgets
        .try_reserve_memory(config.memory_bytes.get() - 2 * UNIT)
        .expect("leave two units");
    let competing = budgets.try_reserve_memory(UNIT).expect("leave only the read buffer");
    assert!(matches!(
        verify_candidate_artifact(store, &resource, artifact, None).await,
        Err(LanceManifestError::Budget(VectorMaintenanceBudgetError::Unavailable))
    ));
    assert_eq!(budgets.reserved_memory_bytes(), config.memory_bytes.get() - UNIT);
    drop(competing);
    verify_candidate_artifact(store, &resource, artifact, None)
        .await
        .expect("retry with one scratch unit");
    assert_eq!(budgets.reserved_memory_bytes(), config.memory_bytes.get() - 2 * UNIT);
    drop(held);
    assert_eq!(budgets.reserved_memory_bytes(), 0);
}

#[tokio::test]
async fn inverted_index_rejects_retained_terms_without_publication_and_retries_after_release() {
    use crate::table_catalog::{
        VectorMaintenanceBudgetError, VectorMaintenanceBudgets, VectorMaintenanceControl, VectorMaintenanceRuntimeConfig,
    };
    use std::num::NonZeroU64;

    let (fixture, _, _) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
    let (writer, access, mut seed) = text_request(&fixture, 171_001).await;
    seed.parts.operation = "put-vectors".into();
    writer
        .put_vectors(&access, seed, &[meta_record("old", [1.0; 3], json!({"body":"old"}))])
        .await
        .expect("seed a fragment for backfill");
    let search = update_fields(&fixture, 171_002, &[("body", None)]).await;
    assert!(search.is_building("body"));

    // The metadata fits in three small scan batches. Distinct terms stay live across all three.
    let rows = (0..384)
        .map(|row| {
            let text = (0..40).map(|n| format!("word{row}x{n}")).collect::<Vec<_>>().join(" ");
            meta_record(&format!("key{row}"), [1.0; 3], json!({"body": text}))
        })
        .collect::<Vec<_>>();
    const MIB: u64 = 1024 * 1024;
    let budgets = VectorMaintenanceBudgets::new(
        &VectorMaintenanceRuntimeConfig {
            memory_bytes: NonZeroU64::new(12 * MIB).expect("positive budget"),
            ..Default::default()
        },
        None,
    )
    .expect("maintenance budgets");
    let control = VectorMaintenanceControl::new(
        tokio_util::sync::CancellationToken::new(),
        tokio::time::Instant::now() + Duration::from_secs(60),
        budgets.clone(),
    );
    let held = budgets.try_reserve_memory(9 * MIB).expect("competing task");
    let (adapter, _, mut request) = text_request(&fixture, 171_003).await;
    let head = request.parts.expected_head.clone();
    let admission = Arc::new(TestPublicationAdmission {
        resource: request.parts.resource_identity.clone(),
        pause_at: usize::MAX,
        allowed: std::sync::atomic::AtomicBool::new(true),
        candidates: tokio::sync::Mutex::new(Vec::new()),
        entered: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    request.parts.operation = "put-vectors".into();
    let adapter = adapter
        .with_maintenance_publication_authorizer(admission.clone())
        .expect("authorizer")
        .with_maintenance_control(control.clone())
        .expect("budget");
    let Err(error) = adapter.put_vectors(&access, request, &rows).await else {
        panic!("the pending term dictionary exceeds the available memory");
    };
    let root: &(dyn std::error::Error + 'static) = &error;
    assert!(
        std::iter::successors(Some(root), |&cause| cause.source()).any(|cause| {
            matches!(
                cause.downcast_ref::<LanceManifestError>(),
                Some(LanceManifestError::Budget(VectorMaintenanceBudgetError::Unavailable))
            )
        }),
        "{error:?}"
    );
    drop(adapter);
    assert!(admission.candidates.lock().await.is_empty());
    assert_eq!(budgets.reserved_memory_bytes(), 9 * MIB);
    assert_eq!(budgets.peak_memory_bytes(), 12 * MIB);
    let (retry, _, mut request) = text_request(&fixture, 171_004).await;
    assert_eq!(
        request.parts.expected_head, head,
        "failed build must preserve the head and its checkpoint"
    );
    assert_eq!(request.index.search, search);
    drop(held);
    request.parts.operation = "put-vectors".into();
    let retry = retry
        .with_maintenance_publication_authorizer(admission.clone())
        .expect("authorizer")
        .with_maintenance_control(control)
        .expect("retry budget");
    let snapshot = retry.put_vectors(&access, request, &rows).await.expect("retry after release");
    let inverted = snapshot.inverted_manifest().expect("manifest").expect("enabled index");
    assert_eq!(inverted.artifacts.len(), 1);
    assert_eq!(inverted.artifacts[0].num_docs, 384);
    assert_eq!(admission.candidates.lock().await.len(), 1);
    drop(snapshot);
    drop(retry);
    assert_eq!(budgets.reserved_memory_bytes(), 0);
}

/// Exercise the strict single-binding reader with the bytes selected by the Catalog.
/// Omitting the bound search configuration requires exact table metadata equality.
async fn strict_legacy_read(fixture: &CatalogFixture) -> Result<(), LanceManifestError> {
    let (adapter, access, request) = text_request(fixture, 169_000).await;
    let reference = request.parts.expected_head.metadata().expect("committed manifest");
    let bytes = adapter.managed_store_for_test().read_exact(reference).await?.into_bytes();
    let resource = &request.parts.resource_identity;
    let index = &request.index;
    let version = adapter.open_current(&access, resource).await?.info().manifest_version;
    let identity = ManifestContentIdentity::from_bytes(&bytes);
    let metadata = manifest_metadata(resource, index)?;
    ValidatedLanceManifest::read_and_validate(bytes, &identity, index.dimension, None, version, &metadata, 16 * 1024 * 1024)
        .await?;
    Ok(())
}

#[tokio::test]
async fn text_build_activation_preserves_uncovered_fragments_written_before_rollout() {
    let (fixture, _, _) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
    let record = |key: &str| meta_record(key, [1.0; 3], json!({"title": "amber"}));
    let (writer, access, mut seed) = text_request(&fixture, 172_001).await;
    let resource = seed.parts.resource_identity.clone();
    seed.parts.operation = "put-vectors".into();
    writer
        .put_vectors(&access, seed, &[record("seed")])
        .await
        .expect("seed fragment");
    let (writer, _, mut update) = text_request(&fixture, 172_002).await;
    update.parts.operation = "update-metadata-configuration".into();
    let search = writer
        .with_inverted_index_activation(false)
        .expect("legacy writer")
        .update_metadata_configuration(&access, update, BTreeMap::from([("title".into(), None)]))
        .await
        .expect("start text build");
    let max_id = search.build.expect("building title").max_fragment_id;
    let (worker, _, batch) = text_request(&fixture, 172_003).await;
    let worker = worker.with_inverted_index_activation(false).expect("legacy worker");
    let source = worker.maintenance_base(&access, &batch).await.expect("open source");
    worker.build_text_batch(source, batch).await.expect("rewrite seed");

    // The rewrite and foreground writes all have IDs above the original build range.
    for (id, key, activate) in [
        (172_004, "first", false),
        (172_005, "second", false),
        (172_006, "enabled", true),
    ] {
        let (writer, _, mut put) = text_request(&fixture, id).await;
        put.parts.operation = "put-vectors".into();
        writer
            .with_inverted_index_activation(activate)
            .expect("set rollout policy")
            .put_vectors(&access, put, &[record(key)])
            .await
            .expect("publish concurrent write");
    }
    let (worker, _, logged) = text_request(&fixture, 172_007).await;
    let before = worker.maintenance_base(&access, &logged).await.expect("open checkpoint");
    let build = before.info().index.search.build.as_ref().expect("still building");
    assert_eq!(build.completed_batches, 1);
    assert_eq!(build.max_fragment_id, max_id);
    let inv = before.inverted_manifest().expect("manifest").expect("activated");
    let uncovered = inv.uncovered_fragment_ids("title", &before.dataset.manifest().fragments);
    assert_eq!(inv.artifacts.len(), 1);
    assert_eq!(uncovered.len(), 3);
    assert!(uncovered.iter().all(|&id| id > max_id));

    execute_text_batch(&fixture, 172_007).await;
    let (reader, _, current) = text_request(&fixture, 172_008).await;
    let active = reader.open_current(&access, &resource).await.expect("open active field");
    assert!(active.info().index.search.build.is_none());
    assert_eq!(active.inverted_manifest().expect("manifest"), Some(inv));
    verify_text_recovery(&reader, logged, &current).await;
    let matches = active
        .text_matches(&[("title", "amber")], NonZeroUsize::new(5).expect("positive limit"), None)
        .await
        .expect("scan covered and uncovered fragments");
    assert_eq!(
        matches.iter().map(|hit| hit.key.as_str()).collect::<BTreeSet<_>>(),
        BTreeSet::from(["seed", "first", "second", "enabled"])
    );
}

#[tokio::test]
async fn mixed_fleet_text_build_and_first_inverted_write_preserve_scan_queries() {
    let (fixture, _, _) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
    let (writer, access, mut put) = text_request(&fixture, 169_001).await;
    let resource = put.parts.resource_identity.clone();
    put.parts.operation = "put-vectors".into();
    let record = |key: &str| meta_record(key, [1.0, 2.0, 3.0], json!({"title": "amber"}));
    writer
        .with_inverted_index_activation(false)
        .expect("legacy writer")
        .put_vectors(&access, put, &[record("legacy")])
        .await
        .expect("seed mixed fleet");
    let (writer, _, mut update) = text_request(&fixture, 169_002).await;
    update.parts.operation = "update-metadata-configuration".into();
    let config = writer
        .with_inverted_index_activation(false)
        .expect("mixed fleet")
        .update_metadata_configuration(&access, update, BTreeMap::from([("title".into(), None)]))
        .await
        .expect("schedule legacy backfill");
    assert!(config.is_building("title"));
    for step in 0..2 {
        let (_, _, logged) = text_request(&fixture, 169_003 + step).await;
        let (worker, _, request) = text_request(&fixture, 169_003 + step).await;
        let worker = worker.with_inverted_index_activation(false).expect("mixed fleet");
        let base = worker.maintenance_base(&access, &request).await.expect("checkpoint");
        worker.build_text_batch(base, request).await.expect("legacy text batch");
        strict_legacy_read(&fixture).await.expect("old peer reads each checkpoint");
        let (upgraded, _, current) = text_request(&fixture, 169_010 + step).await;
        verify_text_recovery(&upgraded, logged, &current).await;
    }
    let (_, _, mut logged) = text_request(&fixture, 169_005).await;
    logged.parts.operation = "put-vectors".into();
    let (writer, _, mut put) = text_request(&fixture, 169_005).await;
    let before = writer
        .open_current(&access, &resource)
        .await
        .expect("new peer reads legacy data");
    let limit = NonZeroUsize::new(3).expect("positive limit");
    assert!(before.inverted_manifest().expect("legacy metadata").is_none());
    assert_eq!(
        before
            .text_matches(&[("title", "amber")], limit, None)
            .await
            .expect("legacy scan")
            .len(),
        1
    );
    // An unfinished first activation cannot be published by a recovery worker in mixed mode.
    let (recovery, _, mut staged) = text_request(&fixture, 169_007).await;
    staged.parts.operation = "delete-vectors".into();
    let deletion = lance::dataset::write::DeleteBuilder::new(before.dataset.clone(), "key = 'legacy'")
        .conflict_retries(0)
        .execute_uncommitted()
        .await
        .expect("stage deletion");
    let (mut manifest, _) = deletion
        .transaction
        .build_manifest(
            Some(before.dataset.manifest()),
            Vec::new(),
            "",
            &lance_table::format::ManifestBuildConfig::default(),
        )
        .expect("build candidate");
    manifest.version = before.info().manifest_version + 1;
    let tx = lance_table::format::pb::Transaction::try_from(&deletion.transaction).expect("transaction");
    let pending = writer
        .prepare_candidate_manifest_for_test(&staged, &mut manifest, None, Some(tx.into()))
        .await
        .expect("prepare uncommitted activation");
    let recovery = recovery.with_inverted_index_activation(false).expect("mixed fleet");
    assert!(matches!(
        recovery
            .prepare_exact_catalog_candidate(staged, pending.candidate_metadata(), pending.format_descriptor())
            .await,
        Err(LanceManifestError::VersionNotCommitted { .. })
    ));

    put.parts.operation = "put-vectors".into();
    writer
        .put_vectors(&access, put, &[record("new")])
        .await
        .expect("first activated mutation");
    assert!(matches!(
        strict_legacy_read(&fixture).await,
        Err(LanceManifestError::ResourceMismatch { .. })
    ));
    let (reader, _, current) = text_request(&fixture, 169_006).await;
    let reader = reader.with_inverted_index_activation(false).expect("activation disabled");
    let head = current.parts.expected_head;
    reader
        .prepare_exact_catalog_candidate(
            logged,
            head.metadata().expect("candidate"),
            head.format_descriptor().expect("descriptor"),
        )
        .await
        .expect("recover the already committed activation after losing its acknowledgement");
    let after = reader
        .open_current(&access, &resource)
        .await
        .expect("supported reader after activation");
    assert_eq!(
        after
            .inverted_manifest()
            .expect("metadata")
            .expect("activated")
            .artifacts
            .len(),
        1
    );
    assert_eq!(
        after
            .text_matches(&[("title", "amber")], limit, None)
            .await
            .expect("mixed coverage scan")
            .len(),
        2
    );
}

#[tokio::test]
async fn legacy_pre_pr06_fulltext_index_upgrade_partial_coverage_ann_compaction_and_gc() {
    tokio::time::timeout(Duration::from_secs(120), async {
        // Use dimension=4 and 1,024 rows so ANN IVF `Operation::CreateIndex` is eligible on the legacy populated base!
        let (fixture, adapter, access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 4).await;
        let resource =
            CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
        let ns = Namespace::parse("indexes").unwrap();
        let cat_name = CatalogName::parse("service-index").unwrap();

        // 1. Configure `title` on the empty index and ingest 1,040 rows across TWO fragments (`frag0`, `frag1`).
        {
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 170_001).await;
            req.parts.operation = "update-metadata-configuration".into();
            adapter
                .with_inverted_index_activation(false)
                .expect("mixed fleet")
                .update_metadata_configuration(&access, req, BTreeMap::from([("title".to_owned(), Some("en".to_owned()))]))
                .await
                .unwrap();
        }
        let initial_rows: Vec<VectorRecord> = (0..1_040_usize)
            .map(|i| VectorRecord {
                key: format!("leg-{i:04}"),
                data: vec![(i % 32) as f32 + 1.0, ((i / 32) % 32) as f32 + 1.0, 0.5, 1.0],
                metadata: Some(
                    json!({"title": format!("legacy document {i} amber")})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            })
            .collect();
        for (chunk_idx, chunk) in initial_rows.chunks(520).enumerate() {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 170_002 + chunk_idx as u128).await;
            req.parts.operation = "put-vectors".into();
            adapter
                .with_inverted_index_activation(false)
                .expect("mixed fleet")
                .put_vectors(&access, req, chunk)
                .await
                .unwrap();
        }

        // 2. Verify the persisted result of real mixed-fleet writes using the strict legacy metadata check.
        let head = fixture
            .store
            .read_catalog_head(access.bucket(), &ns, &cat_name)
            .await
            .expect("legacy head");
        let payload: serde_json::Value = serde_json::from_slice(head.format_descriptor().payload()).expect("descriptor");
        assert!(payload.get("inverted_index").is_none());
        assert_eq!(head.generation().get(), 4);
        strict_legacy_read(&fixture)
            .await
            .expect("rollback before activation must remain possible");

        // 3. Cold reopen on pre-PR06 populated full-text index: reads, full-text scan, and GC reference walk succeed!
        {
            let (reopened, _) = reopen_maintenance_adapter(&fixture).await;
            let snap = reopened.open_current(&access, &resource).await.unwrap();
            assert_eq!(snap.info().manifest_version, 4);
            assert!(snap.inverted_manifest().unwrap().is_none());
            assert!(snap.read_inverted_index().await.unwrap().is_none());
            let got = snap
                .get(
                    &["leg-0000".to_owned()],
                    VectorProjection {
                        data: false,
                        metadata: true,
                    },
                )
                .await
                .unwrap();
            assert_eq!(got.len(), 1);
            let ft = snap
                .text_matches(&[("title", "amber")], NonZeroUsize::new(5).unwrap(), None)
                .await
                .unwrap();
            assert_eq!(ft.len(), 5);
        }

        // 4. `Operation::CreateIndex` (ANN IVF build) directly on the legacy 2-fragment base (`base.inverted() == None`):
        //    must succeed without synchronously backfilling `frag0` or `frag1` (`covered_fragments == 0 < total_fragments == 2`)!
        {
            let authorizer = Arc::new(TestPublicationAdmission {
                resource: resource.clone(),
                pause_at: usize::MAX,
                allowed: std::sync::atomic::AtomicBool::new(true),
                candidates: tokio::sync::Mutex::new(Vec::new()),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            });
            let (ann_adapter, ann_access) = reopen_maintenance_adapter(&fixture).await;
            let control = maintenance_control();
            let ann_adapter = ann_adapter
                .with_maintenance_publication_authorizer(authorizer)
                .unwrap()
                .with_maintenance_control(control.clone())
                .unwrap();
            let index = current_index_spec(&fixture, &ann_access).await;
            let ann_req = maintenance_request(&fixture, &ann_access, &index, 170_011).await;
            let base = ann_adapter.maintenance_base(&ann_access, &ann_req).await.unwrap();
            let handler = Arc::new(ann_adapter.handler(Some(ann_req)));
            let built = super::super::dataset::build_ann(base.dataset.clone(), &index, handler.clone(), &control)
                .await
                .unwrap()
                .expect("ANN IVF built on legacy 1040-row full-text index");
            let indexed = ann_adapter.committed_snapshot(built, &handler).unwrap();
            let inv = indexed.inverted_manifest().unwrap().expect("materialized inverted manifest");
            assert!(
                inv.artifacts.is_empty(),
                "ANN CreateIndex must not synchronously backfill legacy fragments"
            );
            assert_eq!(inv.uncovered_fragment_ids("title", &indexed.dataset.manifest().fragments), vec![0, 1]);
            let vec_matches = indexed
                .query_matches(&initial_rows[7].data, NonZeroUsize::new(3).unwrap(), None)
                .await
                .unwrap();
            assert_eq!(vec_matches[0].key, "leg-0007");
        }

        // The first eligible mutation upgrades the format even before any artifact is built.
        assert!(matches!(
            strict_legacy_read(&fixture).await,
            Err(LanceManifestError::ResourceMismatch { .. })
        ));

        // 5. Foreground `PutVectors` (appending `frag2` and `frag3`) + `DeleteVectors` (deleting 1 row from legacy `frag0` and 1 from `frag2`):
        //    must produce valid partial coverage (`[0, 1]` uncovered, `[2, 3]` covered and updated on delete)!
        {
            let frag2_rows = vec![
                VectorRecord {
                    key: "new-0".into(),
                    data: vec![9.0, 9.0, 1.0, 1.0],
                    metadata: Some(json!({"title": "fresh shard quartz"}).as_object().unwrap().clone()),
                },
                VectorRecord {
                    key: "new-1".into(),
                    data: vec![8.0, 9.0, 1.0, 1.0],
                    metadata: Some(json!({"title": "fresh shard emerald"}).as_object().unwrap().clone()),
                },
            ];
            let frag3_rows = vec![VectorRecord {
                key: "new-2".into(),
                data: vec![7.0, 9.0, 1.0, 1.0],
                metadata: Some(json!({"title": "fresh shard topaz"}).as_object().unwrap().clone()),
            }];
            for (idx, rows) in [frag2_rows, frag3_rows].into_iter().enumerate() {
                let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
                let index = current_index_spec(&fixture, &access).await;
                let mut put_req = maintenance_request(&fixture, &access, &index, 170_012 + idx as u128).await;
                put_req.parts.operation = "put-vectors".into();
                adapter
                    .with_inverted_index_activation(false)
                    .expect("disable further activations")
                    .put_vectors(&access, put_req, &rows)
                    .await
                    .unwrap();
            }

            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut del_req = maintenance_request(&fixture, &access, &index, 170_015).await;
            del_req.parts.operation = "delete-vectors".into();
            adapter
                .delete_vectors(&access, del_req, &["leg-0001".to_owned(), "new-1".to_owned()])
                .await
                .unwrap();

            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let partial_snap = adapter.open_current(&access, &resource).await.unwrap();
            let partial_inv = partial_snap.read_inverted_index().await.unwrap().unwrap();
            assert_eq!(partial_inv.total_dataset_fragments, 4);
            assert_eq!(
                partial_inv.uncovered_fragment_ids("title", &partial_snap.dataset.manifest().fragments),
                vec![0, 1],
                "legacy frag0 and frag1 must remain uncovered across foreground PutVectors and DeleteVectors"
            );
            let stats = partial_inv.corpus_bm25_stats("title").unwrap();
            assert_eq!(stats.covered_fragments, 2);
            assert_eq!(stats.live_rows, 2);
            assert_eq!(stats.num_docs, 2);
        }

        // 6. Run bounded two-stage Compaction passes (`ReserveFragments` + `Rewrite`) across both the ANN-indexed
        //    legacy pair `[frag0, frag1]` and the unindexed pair `[frag2, frag3]` -> achieves 100% full coverage!
        for pass in 0..4_u128 {
            let authorizer = Arc::new(TestPublicationAdmission {
                resource: resource.clone(),
                pause_at: usize::MAX,
                allowed: std::sync::atomic::AtomicBool::new(true),
                candidates: tokio::sync::Mutex::new(Vec::new()),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            });
            let (comp_adapter, comp_access) = reopen_maintenance_adapter(&fixture).await;
            let control = maintenance_control();
            let comp_adapter = comp_adapter
                .with_maintenance_publication_authorizer(authorizer)
                .unwrap()
                .with_maintenance_control(control.clone())
                .unwrap();
            let index = current_index_spec(&fixture, &comp_access).await;
            let comp_req = maintenance_request(&fixture, &comp_access, &index, 170_020 + pass * 2).await;
            let base = comp_adapter.maintenance_base(&comp_access, &comp_req).await.unwrap();
            let Some(task) = super::super::commit::plan_bounded_compaction_task(&base.dataset)
                .await
                .unwrap()
            else {
                break;
            };
            let rewrite_res = task.execute(&base.dataset).await.unwrap();
            let expected_fragments = rewrite_res.new_fragments.len() as u32;
            let handler = comp_adapter.compaction_handler(
                comp_req,
                CatalogCommitId::try_new(uuid::Uuid::from_u128(170_021 + pass * 2).to_string()).unwrap(),
                expected_fragments,
                control,
            );
            let mut working = comp_adapter
                .open_for_compaction(base.info().manifest_version, handler)
                .await
                .unwrap();
            let compaction_opts = super::super::dataset::compaction_options();
            lance::dataset::optimize::commit_compaction(
                &mut working,
                vec![rewrite_res],
                Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
                &compaction_opts,
            )
            .await
            .unwrap();
        }

        let (final_adapter, _) = reopen_maintenance_adapter(&fixture).await;
        let final_snap = final_adapter.open_current(&access, &resource).await.unwrap();
        assert_eq!(final_snap.dataset.count_rows(None).await.unwrap(), 1_041);
        let final_report = final_snap
            .verify_inverted_index_against_ground_truth()
            .await
            .expect("after compaction, upgraded index must achieve 100% ground-truth coverage");
        assert_eq!(
            final_report.field_stats["title"].covered_fragments,
            final_snap.dataset.manifest().fragments.len()
        );
        let final_inv = final_snap.read_inverted_index().await.unwrap().unwrap();
        assert!(
            final_inv
                .uncovered_fragment_ids("title", &final_snap.dataset.manifest().fragments)
                .is_empty()
        );

        // 7. `HistoryGc` / `OrphanGc` reference collection succeeds across all historical versions
        //    (including the legacy manifest, ANN, partial coverage, and compacted head)!
        let history = {
            let (guard, _) = fixture
                .store
                .begin_vector_operation(access.bucket(), &ns, &cat_name)
                .await
                .unwrap();
            fixture
                .store
                .read_vector_maintenance_history_with_guard(&guard)
                .await
                .unwrap()
        };
        assert!(history.len() >= 10);
        let all_history_refs = final_adapter.collect_history_references(history.clone()).await.unwrap();
        let all_keys: BTreeSet<&str> = all_history_refs.iter().map(|r| r.object_key().as_str()).collect();
        for art in &final_inv.manifest.artifacts {
            let key = art.object_key(&resource).unwrap();
            assert!(all_keys.contains(key.as_str()));
        }
        let latest_only_refs = final_adapter
            .collect_history_references(vec![history.into_iter().next().unwrap()])
            .await
            .unwrap();
        assert_eq!(
            latest_only_refs
                .iter()
                .filter(|r| r.object_key().as_str().ends_with("/inverted.rfts"))
                .count(),
            final_snap.dataset.manifest().fragments.len(),
            "compacted head GC closure must retain exact live .rfts artifacts"
        );
    })
    .await
    .expect("legacy pre-PR06 upgrade and partial coverage test timed out");
}

#[tokio::test]
async fn historical_maintenance_recovery_after_metadata_update_and_zero_live_row_text_build_activation() {
    tokio::time::timeout(Duration::from_secs(90), async {
        // ── Part A: `prepare_exact_catalog_candidate` recovers historical `CreateIndex`, `ReserveFragments`,
        //    and `Rewrite` commits even after a later `UpdateMetadataConfiguration` changed `self.index.search`! ──
        let (fixture, adapter, access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 4).await;
        let resource =
            CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance).unwrap();
        let ns = Namespace::parse("indexes").unwrap();
        let cat_name = CatalogName::parse("service-index").unwrap();

        {
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 180_001).await;
            req.parts.operation = "update-metadata-configuration".into();
            adapter
                .update_metadata_configuration(&access, req, BTreeMap::from([("title".to_owned(), Some("en".to_owned()))]))
                .await
                .unwrap();
        }
        let rows: Vec<VectorRecord> = (0..1_040_usize)
            .map(|i| VectorRecord {
                key: format!("rec-{i:04}"),
                data: vec![(i % 32) as f32 + 1.0, ((i / 32) % 32) as f32 + 1.0, 0.25, 1.0],
                metadata: Some(
                    json!({"title": format!("historical recovery doc {i}"), "notes": format!("note {i}")})
                        .as_object()
                        .unwrap()
                        .clone(),
                ),
            })
            .collect();
        for (chunk_idx, chunk) in rows.chunks(520).enumerate() {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 180_002 + chunk_idx as u128).await;
            req.parts.operation = "put-vectors".into();
            adapter.put_vectors(&access, req, chunk).await.unwrap();
        }

        // Run ANN `CreateIndex` (`v5`), then two-stage Compaction (`ReserveFragments` `v6` + `Rewrite` `v7`),
        // capturing each stage's `expected_head` and published `(metadata, descriptor)`.
        let ann_base_head = fixture
            .store
            .read_catalog_head(access.bucket(), &ns, &cat_name)
            .await
            .unwrap();
        {
            let authorizer = Arc::new(TestPublicationAdmission {
                resource: resource.clone(),
                pause_at: usize::MAX,
                allowed: std::sync::atomic::AtomicBool::new(true),
                candidates: tokio::sync::Mutex::new(Vec::new()),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            });
            let (ann_adapter, ann_access) = reopen_maintenance_adapter(&fixture).await;
            let control = maintenance_control();
            let ann_adapter = ann_adapter
                .with_maintenance_publication_authorizer(authorizer)
                .unwrap()
                .with_maintenance_control(control.clone())
                .unwrap();
            let index = current_index_spec(&fixture, &ann_access).await;
            let mut ann_req = maintenance_request(&fixture, &ann_access, &index, 180_010).await;
            ann_req.parts.operation = "ann-build".into();
            let base = ann_adapter.maintenance_base(&ann_access, &ann_req).await.unwrap();
            let handler = Arc::new(ann_adapter.handler(Some(ann_req)));
            super::super::dataset::build_ann(base.dataset.clone(), &index, handler, &control)
                .await
                .unwrap()
                .expect("ANN built at v5");
        }
        let after_ann_head = fixture
            .store
            .read_catalog_head(access.bucket(), &ns, &cat_name)
            .await
            .unwrap();

        let after_reserve_head = {
            let authorizer = Arc::new(TestPublicationAdmission {
                resource: resource.clone(),
                pause_at: usize::MAX,
                allowed: std::sync::atomic::AtomicBool::new(true),
                candidates: tokio::sync::Mutex::new(Vec::new()),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            });
            let (comp_adapter, comp_access) = reopen_maintenance_adapter(&fixture).await;
            let control = maintenance_control();
            let comp_adapter = comp_adapter
                .with_maintenance_publication_authorizer(authorizer)
                .unwrap()
                .with_maintenance_control(control.clone())
                .unwrap();
            let index = current_index_spec(&fixture, &comp_access).await;
            let mut comp_req = maintenance_request(&fixture, &comp_access, &index, 180_020).await;
            comp_req.parts.operation = "reserve-fragments".into();
            let base = comp_adapter.maintenance_base(&comp_access, &comp_req).await.unwrap();
            let task = super::super::commit::plan_bounded_compaction_task(&base.dataset)
                .await
                .unwrap()
                .expect("2 fragments eligible for compaction");
            let rewrite_res = task.execute(&base.dataset).await.unwrap();
            let expected_fragments = rewrite_res.new_fragments.len() as u32;
            let handler = comp_adapter.compaction_handler(
                comp_req,
                CatalogCommitId::try_new(uuid::Uuid::from_u128(180_021).to_string()).unwrap(),
                expected_fragments,
                control,
            );
            let pause = handler.pause_after_reserve();
            let mut working = comp_adapter
                .open_for_compaction(base.info().manifest_version, handler)
                .await
                .unwrap();
            let compaction_opts = super::super::dataset::compaction_options();
            let mut commit_fut = Box::pin(lance::dataset::optimize::commit_compaction(
                &mut working,
                vec![rewrite_res],
                Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
                &compaction_opts,
            ));
            tokio::select! {
                res = &mut commit_fut => panic!("compaction bypassed reserve pause: {res:?}"),
                _ = pause.entered.notified() => {}
            }
            let reserved_head = fixture
                .store
                .read_catalog_head(access.bucket(), &ns, &cat_name)
                .await
                .unwrap();
            pause.release.notify_one();
            commit_fut.await.unwrap();
            reserved_head
        };
        let after_rewrite_head = fixture
            .store
            .read_catalog_head(access.bucket(), &ns, &cat_name)
            .await
            .unwrap();

        // Advance Catalog head with `UpdateMetadataConfiguration` (`v8`), adding `"notes"` (`BUILDING`)
        // so `reopen_maintenance_adapter` now binds the newer 2-field `SearchConfiguration`!
        {
            let (adapter, _) = reopen_maintenance_adapter(&fixture).await;
            let index = current_index_spec(&fixture, &access).await;
            let mut req = maintenance_request(&fixture, &access, &index, 180_030).await;
            req.parts.operation = "update-metadata-configuration".into();
            let updated = adapter
                .update_metadata_configuration(
                    &access,
                    req,
                    BTreeMap::from([("notes".to_owned(), None), ("title".to_owned(), Some("en".to_owned()))]),
                )
                .await
                .unwrap();
            assert!(updated.is_building("notes"));
        }

        // Reopen with the NEW `v8` search config and verify `prepare_exact_catalog_candidate` succeeds
        // on historical `ann-build` (`v5`), `reserve-fragments` (`v6`), and `rewrite` (`v7`)!
        let (recovery_adapter, recovery_access) = reopen_maintenance_adapter(&fixture).await;
        let current_v8_index = current_index_spec(&fixture, &recovery_access).await;
        assert_eq!(current_v8_index.search.fields.len(), 2);

        for (op, commit_num, base_h, target_h) in [
            ("ann-build", 180_010_u128, &ann_base_head, &after_ann_head),
            ("reserve-fragments", 180_020_u128, &after_ann_head, &after_reserve_head),
            ("rewrite", 180_021_u128, &after_reserve_head, &after_rewrite_head),
        ] {
            let mut req = maintenance_request(&fixture, &recovery_access, &current_v8_index, commit_num).await;
            req.parts.expected_head = base_h.expected_head();
            req.parts.operation = op.to_owned();
            recovery_adapter
                .prepare_exact_catalog_candidate(req, target_h.metadata(), target_h.format_descriptor())
                .await
                .unwrap_or_else(|err| panic!("historical {op} recovery after UpdateMetadataConfiguration failed: {err:?}"));
        }

        // ── Part B: `TextBuild` zero-remaining-row metadata-only fast activation when pre-build rows are deleted concurrently ──
        let (z_fixture, _, z_access) = maintenance_adapter(super::super::VectorDistanceMetric::Euclidean, 3).await;
        let z_resource =
            CatalogResourceIdentity::try_new(z_access.bucket().clone(), z_access.table_id().clone(), CatalogFormat::Lance)
                .unwrap();
        {
            let (z_adapter, _) = reopen_maintenance_adapter(&z_fixture).await;
            let z_index = current_index_spec(&z_fixture, &z_access).await;
            let mut req = maintenance_request(&z_fixture, &z_access, &z_index, 180_101).await;
            req.parts.operation = "put-vectors".into();
            z_adapter
                .put_vectors(
                    &z_access,
                    req,
                    &[
                        meta_record("z-1", [1.0, 0.0, 0.0], json!({"body": "alpha"})),
                        meta_record("z-2", [0.0, 1.0, 0.0], json!({"body": "beta"})),
                    ],
                )
                .await
                .unwrap();
        }
        // Enable `"body"` on this populated dataset -> enters `BUILDING` (`max_fragment_id == 0`).
        {
            let (z_adapter, _) = reopen_maintenance_adapter(&z_fixture).await;
            let z_index = current_index_spec(&z_fixture, &z_access).await;
            let mut req = maintenance_request(&z_fixture, &z_access, &z_index, 180_102).await;
            req.parts.operation = "update-metadata-configuration".into();
            let s = z_adapter
                .update_metadata_configuration(&z_access, req, BTreeMap::from([("body".to_owned(), Some("en".to_owned()))]))
                .await
                .unwrap();
            assert!(s.is_building("body"));
        }
        // Concurrent foreground `put_vectors` (`z-3`, new fragment `id > max_fragment_id` covered immediately)
        // and `delete_vectors` deleting all pre-build rows (`z-1`, `z-2`) before `build_text_batch` runs!
        {
            let (z_adapter, _) = reopen_maintenance_adapter(&z_fixture).await;
            let z_index = current_index_spec(&z_fixture, &z_access).await;
            let mut req = maintenance_request(&z_fixture, &z_access, &z_index, 180_103).await;
            req.parts.operation = "put-vectors".into();
            z_adapter
                .put_vectors(&z_access, req, &[meta_record("z-3", [0.0, 0.0, 1.0], json!({"body": "gamma"}))])
                .await
                .unwrap();
        }
        {
            let (z_adapter, _) = reopen_maintenance_adapter(&z_fixture).await;
            let z_index = current_index_spec(&z_fixture, &z_access).await;
            let mut req = maintenance_request(&z_fixture, &z_access, &z_index, 180_104).await;
            req.parts.operation = "delete-vectors".into();
            z_adapter
                .delete_vectors(&z_access, req, &["z-1".to_owned(), "z-2".to_owned()])
                .await
                .unwrap();
        }
        // Single `build_text_batch` sees 0 remaining pre-build rows and activates `"body"` via metadata-only commit!
        {
            let (z_adapter, _) = reopen_maintenance_adapter(&z_fixture).await;
            let snap = z_adapter.open_current(&z_access, &z_resource).await.unwrap();
            assert!(snap.info().index.search.is_building("body"));
            let mut req = maintenance_request(&z_fixture, &z_access, &snap.info().index, 180_105).await;
            req.parts.operation = "text-build".into();
            z_adapter.build_text_batch(snap, req).await.unwrap();
        }
        {
            let (z_adapter, _) = reopen_maintenance_adapter(&z_fixture).await;
            let active_snap = z_adapter.open_current(&z_access, &z_resource).await.unwrap();
            assert!(active_snap.info().index.search.build.is_none());
            assert_eq!(active_snap.dataset.manifest().fragments.len(), 1);
            let report = active_snap
                .verify_inverted_index_against_ground_truth()
                .await
                .expect("zero-remaining-row TextBuild fast activation must preserve full ground-truth coverage");
            assert_eq!(report.verified_artifacts, 1);
            assert_eq!(report.field_stats["body"].covered_fragments, 1);
            assert_eq!(report.field_stats["body"].live_rows, 1);
        }
    })
    .await
    .expect("historical recovery and 0-live-row activation test timed out");
}

#[path = "inverted_query_tests.rs"]
mod inverted_query_tests;
