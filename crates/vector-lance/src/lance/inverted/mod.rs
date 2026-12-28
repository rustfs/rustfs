// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Full-text per-field, per-fragment inverted index storage format, incremental builder,
//! fragment coverage tracker, snapshot reader, and ground-truth verifier.

pub(crate) mod builder;
pub(crate) mod coverage;
pub mod format;
pub(super) mod query;

#[cfg(any(test, feature = "test-support"))]
pub use builder::build_ground_truth_from_dataset;
pub use coverage::{FieldInvertedConfiguration, InvertedArtifactRef, InvertedIndexManifest};
pub use format::{
    DeletionFileKind, FragmentBm25Stats, FragmentDeletionState, FragmentInvertedHeader, FragmentInvertedIndex,
    INVERTED_ARTIFACT_FORMAT_VERSION, INVERTED_ARTIFACT_MAGIC, InvertedPosting, InvertedTermEntry, MAX_INVERTED_ARTIFACT_BYTES,
    MAX_TERM_BYTES, RowFieldLength,
};

use std::{
    collections::{BTreeMap, BinaryHeap},
    num::NonZeroUsize,
};

use lance_index::scalar::inverted::{MemBM25Scorer, Scorer};

use crate::{
    lance::{
        DatasetError, LanceManifestError, SearchConfiguration, TextMatch,
        object_store::ManagedObjectStore,
        schema::TEXT_TERMS_COLUMN,
        text::{Frequencies, analyzer, count_terms},
    },
    table_catalog::CatalogResourceIdentity,
};

/// Corpus-wide BM25 statistics aggregated across all covered fragments of a full-text field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldCorpusBm25Stats {
    pub field_name: String,
    pub config_version: u64,
    pub language: Option<String>,
    pub building: bool,
    pub covered_fragments: usize,
    pub live_rows: u64,
    pub num_docs: u64,
    pub total_tokens: u64,
    pub doc_frequencies: BTreeMap<String, u64>,
}

/// Ranked candidate scored directly from persisted inverted index artifacts (without scanning `text_terms`).
#[derive(Debug, Clone, PartialEq)]
pub struct InvertedScoredRow {
    pub row_id: u64,
    pub scores: BTreeMap<String, f32>,
    pub total_score: f64,
}

/// Verified snapshot view over all persisted inverted index artifacts of a committed manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotInvertedIndex {
    pub manifest: InvertedIndexManifest,
    pub search: SearchConfiguration,
    pub total_dataset_fragments: usize,
    pub fragments: BTreeMap<(String, u64), FragmentInvertedIndex>,
}

impl SnapshotInvertedIndex {
    /// Return the decoded [`FragmentInvertedIndex`] for `(field_name, fragment_id)`.
    pub fn fragment(&self, field_name: &str, fragment_id: u64) -> Option<&FragmentInvertedIndex> {
        self.fragments.get(&(field_name.to_owned(), fragment_id))
    }

    /// Return all decoded fragment inverted indices for `field_name` in ascending `fragment_id` order.
    pub fn field_fragments(&self, field_name: &str) -> Vec<&FragmentInvertedIndex> {
        self.fragments
            .iter()
            .filter_map(|((name, _), index)| (name == field_name).then_some(index))
            .collect()
    }

    /// Return the sorted IDs of `fragments` that do not have a persisted inverted index artifact for `field_name`.
    pub fn uncovered_fragment_ids(&self, field_name: &str, fragments: &[lance_table::format::Fragment]) -> Vec<u64> {
        self.manifest.uncovered_fragment_ids(field_name, fragments)
    }

    /// Aggregate exact corpus-wide BM25 statistics for `field_name` across all covered fragments.
    pub fn corpus_bm25_stats(&self, field_name: &str) -> Option<FieldCorpusBm25Stats> {
        let cfg = self.manifest.fields.get(field_name)?;
        let mut covered_fragments = 0_usize;
        let mut live_rows = 0_u64;
        let mut num_docs = 0_u64;
        let mut total_tokens = 0_u64;
        let mut doc_frequencies: BTreeMap<String, u64> = BTreeMap::new();

        for artifact in self.field_fragments(field_name) {
            let stats = artifact.stats();
            covered_fragments += 1;
            live_rows = live_rows.saturating_add(u64::from(stats.live_rows));
            num_docs = num_docs.saturating_add(u64::from(stats.num_docs));
            total_tokens = total_tokens.saturating_add(stats.total_tokens);
            for term_entry in &artifact.terms {
                *doc_frequencies.entry(term_entry.term.clone()).or_default() += u64::from(term_entry.doc_freq);
            }
        }

        Some(FieldCorpusBm25Stats {
            field_name: field_name.to_owned(),
            config_version: cfg.config_version,
            language: cfg.language.clone(),
            building: self.search.is_building(field_name),
            covered_fragments,
            live_rows,
            num_docs,
            total_tokens,
            doc_frequencies,
        })
    }

    /// Evaluate exact multi-field BM25 scores over active covered fields directly from the
    /// persisted inverted index artifacts, matching `lance::text::search` scoring semantics.
    ///
    /// Exact `f64` score ties at the `top_k` boundary are broken deterministically by `row_id`;
    /// callers requiring lexical `key` tie-breaking across tied scores should pass a candidate
    /// window and re-rank via [`rank_inverted_matches_with_keys`].
    ///
    /// # Errors
    /// Returns [`DatasetError::InvalidColumn`] if a queried field is unconfigured or still `BUILDING`,
    /// or [`DatasetError::InvalidQueryLimit`] if `top_k > 10_000`.
    pub fn score_bm25_rows(&self, fields: &[(&str, &str)], top_k: NonZeroUsize) -> Result<Vec<InvertedScoredRow>, DatasetError> {
        if top_k.get() > 10_000 {
            return Err(DatasetError::InvalidQueryLimit);
        }
        let mut field_scorers: BTreeMap<&str, (Vec<String>, MemBM25Scorer)> = BTreeMap::new();
        for &(field_key, query_text) in fields {
            let code = self
                .search
                .fields
                .get(field_key)
                .filter(|_| !self.search.is_building(field_key))
                .ok_or(DatasetError::InvalidColumn {
                    column: TEXT_TERMS_COLUMN,
                })?;
            let mut terms = Frequencies::new();
            count_terms(&mut analyzer(code.as_deref())?, query_text, &mut terms);
            if terms.is_empty() {
                continue;
            }
            let stats = self.corpus_bm25_stats(field_key).ok_or(DatasetError::InvalidColumn {
                column: TEXT_TERMS_COLUMN,
            })?;
            let num_docs = usize::try_from(stats.num_docs).map_err(|_| DatasetError::InvalidOffset)?;
            let mut token_docs = std::collections::HashMap::with_capacity(terms.len());
            let sorted_terms: Vec<String> = terms.into_keys().collect();
            for term in &sorted_terms {
                let df = stats.doc_frequencies.get(term).copied().unwrap_or(0);
                token_docs.insert(term.clone(), usize::try_from(df).map_err(|_| DatasetError::InvalidOffset)?);
            }
            field_scorers.insert(field_key, (sorted_terms, MemBM25Scorer::new(stats.total_tokens, num_docs, token_docs)));
        }
        if field_scorers.is_empty() {
            return Ok(Vec::new());
        }

        // Accumulate per-row, per-field BM25 scores deterministically in sorted term order.
        let mut row_scores: BTreeMap<u64, (BTreeMap<String, f32>, f64)> = BTreeMap::new();
        for (&field_key, (sorted_terms, scorer)) in &field_scorers {
            for fragment in self.field_fragments(field_key) {
                let mut per_offset_score: BTreeMap<u32, f64> = BTreeMap::new();
                for term in sorted_terms {
                    let Some(term_entry) = fragment.lookup_term(term) else {
                        continue;
                    };
                    let q_weight = f64::from(scorer.query_weight(term));
                    for posting in &term_entry.postings {
                        let doc_len = fragment.field_length(posting.row_offset).ok_or(DatasetError::InvalidColumn {
                            column: TEXT_TERMS_COLUMN,
                        })?;
                        let contrib = q_weight * f64::from(scorer.doc_weight(posting.tf, doc_len));
                        *per_offset_score.entry(posting.row_offset).or_default() += contrib;
                    }
                }
                for (row_offset, score) in per_offset_score {
                    if score > 0.0 {
                        let row_id = fragment.row_id(row_offset);
                        let entry = row_scores.entry(row_id).or_default();
                        entry.0.insert(field_key.to_owned(), score as f32);
                        entry.1 += score;
                    }
                }
            }
        }

        #[derive(PartialEq)]
        struct HeapEntry(InvertedScoredRow);
        impl Eq for HeapEntry {}
        impl Ord for HeapEntry {
            fn cmp(&self, other: &Self) -> std::cmp::Ordering {
                other
                    .0
                    .total_score
                    .total_cmp(&self.0.total_score)
                    .then_with(|| self.0.row_id.cmp(&other.0.row_id))
            }
        }
        impl PartialOrd for HeapEntry {
            fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
                Some(self.cmp(other))
            }
        }

        let mut heap = BinaryHeap::with_capacity(top_k.get());
        for (row_id, (scores, total_score)) in row_scores {
            let item = HeapEntry(InvertedScoredRow {
                row_id,
                scores,
                total_score,
            });
            if heap.len() < top_k.get() {
                heap.push(item);
            } else if let Some(mut root) = heap.peek_mut()
                && item < *root
            {
                *root = item;
            }
        }
        Ok(heap.into_sorted_vec().into_iter().map(|entry| entry.0).collect())
    }
}

/// Summary report returned after verifying a committed snapshot's inverted index against a fresh ground-truth rebuild.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvertedGroundTruthReport {
    pub active_fields: Vec<String>,
    pub building_fields: Vec<String>,
    pub verified_artifacts: usize,
    pub field_stats: BTreeMap<String, FieldCorpusBm25Stats>,
}

/// Keep the budgeted input alive until the blocking checksum and validation work exits,
/// even when the caller cancels the waiting task.
async fn read_artifact<T: Send + 'static>(
    objects: &ManagedObjectStore,
    resource: &CatalogResourceIdentity,
    artifact_ref: &InvertedArtifactRef,
    parse: impl FnOnce(&[u8], &[u8; 32]) -> Result<T, LanceManifestError> + Send + 'static,
) -> Result<T, LanceManifestError> {
    let key = artifact_ref.object_key(resource)?;
    let expected_sha256 = artifact_ref.content_sha256_bytes()?;
    let bytes = objects.read_data_bytes(&key, MAX_INVERTED_ARTIFACT_BYTES as u64).await?;
    if bytes.len() as u64 != artifact_ref.size_bytes {
        return Err(LanceManifestError::LengthMismatch {
            expected: artifact_ref.size_bytes,
            actual: bytes.len() as u64,
        });
    }
    objects.check_admission()?;
    let parsed = tokio::task::spawn_blocking(move || parse(&bytes, &expected_sha256))
        .await
        .map_err(|source| LanceManifestError::Storage {
            operation: "verify fragment inverted index artifact",
            source: Box::new(source),
        })??;
    objects.check_admission()?;
    Ok(parsed)
}

/// Validate a candidate for publication or recovery without materializing the dictionary.
pub(in crate::lance) async fn verify_candidate_artifact(
    objects: &ManagedObjectStore,
    resource: &CatalogResourceIdentity,
    artifact_ref: &InvertedArtifactRef,
    expected_language: Option<&str>,
) -> Result<(), LanceManifestError> {
    let control = objects.maintenance_control().cloned();
    let (header, stats, _reservation) = read_artifact(objects, resource, artifact_ref, move |bytes, digest| {
        FragmentInvertedIndex::verify_wire(bytes, digest, |size| {
            control
                .as_ref()
                .map(|control| control.reserve_memory(size as u64))
                .transpose()
                .map_err(LanceManifestError::from)
        })
    })
    .await?;
    artifact_ref.verify_summary(&header, &stats, resource, expected_language)
}

/// Read and verify every inverted index artifact referenced by `inverted_manifest`.
#[cfg(any(test, feature = "test-support"))]
pub(in crate::lance) async fn read_snapshot_inverted_index(
    objects: &ManagedObjectStore,
    resource: &CatalogResourceIdentity,
    inverted_manifest: InvertedIndexManifest,
    search: SearchConfiguration,
    total_dataset_fragments: usize,
) -> Result<SnapshotInvertedIndex, LanceManifestError> {
    let mut fragments = BTreeMap::new();
    for artifact_ref in &inverted_manifest.artifacts {
        let field_cfg = inverted_manifest
            .fields
            .get(&artifact_ref.field_name)
            .ok_or(LanceManifestError::ReferenceMismatch {
                reason: "inverted artifact field configuration is missing",
            })?;
        let decoded = read_artifact(objects, resource, artifact_ref, |bytes, digest| {
            FragmentInvertedIndex::decode(bytes, Some(digest))
        })
        .await?;
        artifact_ref.verify_decoded(&decoded, resource, field_cfg.language.as_deref())?;
        if fragments
            .insert((artifact_ref.field_name.clone(), artifact_ref.fragment_id), decoded)
            .is_some()
        {
            return Err(LanceManifestError::CorruptManifest {
                reason: "duplicate (field, fragment) entry in snapshot inverted index",
            });
        }
    }
    Ok(SnapshotInvertedIndex {
        manifest: inverted_manifest,
        search,
        total_dataset_fragments,
        fragments,
    })
}

/// Helper to convert scored rows + resolved keys into canonical [`TextMatch`] ranking order.
pub fn rank_inverted_matches_with_keys(
    scored_rows: Vec<InvertedScoredRow>,
    keys_by_row_id: &BTreeMap<u64, String>,
    top_k: NonZeroUsize,
) -> Result<Vec<TextMatch>, DatasetError> {
    let mut best = BinaryHeap::with_capacity(top_k.get());
    for row in scored_rows {
        let key = keys_by_row_id.get(&row.row_id).cloned().ok_or(DatasetError::InvalidColumn {
            column: TEXT_TERMS_COLUMN,
        })?;
        let candidate = TextMatch::from_parts(key, row.row_id, row.scores, row.total_score);
        if best.len() < top_k.get() {
            best.push(candidate);
        } else if let Some(mut last) = best.peek_mut()
            && candidate < *last
        {
            *last = candidate;
        }
    }
    Ok(best.into_sorted_vec())
}
