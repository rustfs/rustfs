// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Text search over a single committed dataset, including partially indexed snapshots.

use std::{
    collections::{BTreeMap, BinaryHeap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
};

use lance::{
    Dataset,
    dataset::ProjectionRequest,
    deps::arrow_array::{Array, StringArray},
};
use lance_index::scalar::inverted::{MemBM25Scorer, Scorer};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::{
    FragmentInvertedIndex, InvertedArtifactRef, InvertedIndexManifest, InvertedTermEntry, RowFieldLength, read_artifact,
};
use crate::{
    filter::ValidatedFilter,
    lance::{
        DatasetError, LanceManifestError, SearchConfiguration, TextMatch,
        dataset::{column_array, required_array},
        filter::matches_filter,
        object_store::ManagedObjectStore,
        schema::{FILTER_METADATA_COLUMN, KEY_COLUMN, MAX_SEARCH_FIELDS, TEXT_TERMS_COLUMN},
        text::{self, QueryStatistics},
    },
    table_catalog::CatalogResourceIdentity,
};

// Discard excess projections after collecting corpus statistics. They can be read
// again from the same immutable references when scoring the matching fragments.
pub(in crate::lance) const PROJECTION_CACHE_BYTES: usize = 16 * 1024 * 1024;
const SCORE_WINDOW_ROWS: u32 = 65_536;
const MIB: usize = 1024 * 1024;
// A ten-field fragment can reference ten 64 MiB artifacts. Leave room for one active
// decoder beside those projections and cap smaller simultaneous searches at eight.
const QUERY_BUDGET_MIB: usize = 1024;
const MAX_ACTIVE_SEARCHES: usize = 8;

pub(in crate::lance) fn new_budget() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(QUERY_BUDGET_MIB))
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TextQueryObservation {
    /// Base dataset rows read, including candidate key and metadata lookups.
    pub rows_read: u64,
    /// Rows examined by the statistics and scoring scans of the text column.
    pub text_rows_scanned: u64,
    pub indexed_fragments: u64,
    pub scanned_fragments: u64,
}

pub(in crate::lance) struct TextSource<'a> {
    pub budget: &'a Arc<Semaphore>,
    pub dataset: &'a Dataset,
    pub objects: &'a ManagedObjectStore,
    pub resource: &'a CatalogResourceIdentity,
    pub config: &'a SearchConfiguration,
}

struct Projection {
    lengths: Vec<RowFieldLength>,
    terms: Vec<InvertedTermEntry>,
}

impl Projection {
    fn retained_bytes(&self) -> usize {
        self.lengths.capacity() * size_of::<RowFieldLength>()
            + self.terms.capacity() * size_of::<InvertedTermEntry>()
            + self
                .terms
                .iter()
                .map(|term| term.term.capacity() + term.postings.capacity() * size_of::<super::InvertedPosting>())
                .sum::<usize>()
    }

    async fn score(
        &self,
        scorer: &MemBM25Scorer,
        field: usize,
        range: std::ops::Range<u32>,
        rows: &mut BTreeMap<u32, [f64; MAX_SEARCH_FIELDS]>,
    ) -> Result<(), DatasetError> {
        // Wire order is lexical, the same accumulation order as the scan's BTreeMap.
        let mut since_yield = 0;
        for entry in &self.terms {
            let weight = f64::from(scorer.query_weight(&entry.term));
            let start = entry.postings.partition_point(|p| p.row_offset < range.start);
            let end = entry.postings.partition_point(|p| p.row_offset < range.end);
            for posting in &entry.postings[start..end] {
                let index = self
                    .lengths
                    .binary_search_by_key(&posting.row_offset, |doc| doc.row_offset)
                    .map_err(|_| DatasetError::InvalidColumn {
                        column: TEXT_TERMS_COLUMN,
                    })?;
                let length = self.lengths[index].field_len;
                rows.entry(posting.row_offset).or_default()[field] += weight * f64::from(scorer.doc_weight(posting.tf, length));
                since_yield += 1;
                if since_yield == 4096 {
                    tokio::task::yield_now().await;
                    since_yield = 0;
                }
            }
        }
        Ok(())
    }
}

struct FieldHits<'a> {
    reference: &'a InvertedArtifactRef,
    field: usize,
    cached: Option<Projection>,
}

impl TextSource<'_> {
    // RFSVINV1 authenticates the entire artifact. Validate it on a blocking worker
    // while retaining postings only for the requested terms.
    async fn project(
        &self,
        reference: &InvertedArtifactRef,
        terms: Arc<HashSet<String>>,
        permit: &Arc<OwnedSemaphorePermit>,
    ) -> Result<Projection, DatasetError> {
        let language = self
            .config
            .fields
            .get(&reference.field_name)
            .ok_or(DatasetError::InvalidColumn {
                column: TEXT_TERMS_COLUMN,
            })?;
        // A cancelled caller must not return its capacity while a blocking decoder is still running.
        let permit = permit.clone();
        let (header, stats, projected) = read_artifact(self.objects, self.resource, reference, move |bytes, digest| {
            let _permit = permit;
            let mut selected = Vec::new();
            let (header, stats, lengths, ()) =
                FragmentInvertedIndex::read_wire(bytes, Some(digest), Some(&mut selected), Some(&terms), |scratch| {
                    if scratch > 2 * bytes.len() {
                        return Err(LanceManifestError::ReadLimitExceeded {
                            length: scratch as u64,
                            limit: (2 * bytes.len()) as u64,
                        });
                    }
                    Ok(())
                })?;
            selected.shrink_to_fit();
            let projection = Projection {
                lengths,
                terms: selected,
            };
            Ok((header, stats, projection))
        })
        .await?;
        reference.verify_summary(&header, &stats, self.resource, language.as_deref())?;
        Ok(projected)
    }

    pub(in crate::lance) async fn search(
        &self,
        manifest: &InvertedIndexManifest,
        fields: &[(&str, &str)],
        top_k: NonZeroUsize,
        filter: Option<ValidatedFilter>,
        mut available: usize,
    ) -> Result<(Vec<TextMatch>, TextQueryObservation), DatasetError> {
        let mut stats = text::query_statistics(self.config, fields, top_k)?;
        let mut obs = TextQueryObservation::default();
        if stats.is_empty() {
            return Ok((Vec::new(), obs));
        }
        // Reserve the cache, the largest fragment's projections, and one decoder (wire buffer,
        // validation scratch). Acquire everything at once so competing queries never hold partial grants.
        let mut largest = 0;
        let mut working_set = 0;
        for fragment in self.dataset.manifest().fragments.iter() {
            let mut size = 0usize;
            for reference in stats.keys().filter_map(|field| manifest.artifact_for(field, fragment.id)) {
                let bytes = usize::try_from(reference.size_bytes).map_err(|_| DatasetError::InvalidOffset)?;
                largest = largest.max(bytes);
                size = size.saturating_add(bytes);
            }
            working_set = working_set.max(size);
        }
        let term_bytes = stats.values().fold(0usize, |total, field| {
            total.saturating_add(field.token_docs.len().saturating_mul(size_of::<InvertedTermEntry>()))
        });
        let bytes = available
            .saturating_add(working_set)
            .saturating_add(largest.saturating_mul(3))
            .saturating_add(term_bytes);
        let units = bytes.div_ceil(MIB).max(QUERY_BUDGET_MIB / MAX_ACTIVE_SEARCHES);
        if units > QUERY_BUDGET_MIB {
            return Err(LanceManifestError::ReadLimitExceeded {
                length: bytes as u64,
                limit: (QUERY_BUDGET_MIB * MIB) as u64,
            }
            .into());
        }
        // The caller already pins a snapshot under bucket and GC read locks. Never queue
        // behind another bucket while holding those locks. A saturated request can retry.
        let permit = Arc::new(
            self.budget
                .clone()
                .try_acquire_many_owned(u32::try_from(units).map_err(|_| DatasetError::InvalidOffset)?)
                .map_err(|_| DatasetError::TextQuerySaturated)?,
        );
        let terms: Vec<Arc<HashSet<String>>> = stats
            .values()
            .map(|scorer| Arc::new(scorer.token_docs.keys().cloned().collect()))
            .collect();
        let mut hits = BTreeMap::<u64, Vec<FieldHits<'_>>>::new();
        let mut uncovered = Vec::new();
        // A scan projects the entire text_terms column. Assign a fragment to exactly
        // one path, including when only some of the requested fields are covered.
        for fragment in self.dataset.manifest().fragments.iter() {
            let Some(references) = stats
                .keys()
                .map(|field| manifest.artifact_for(field, fragment.id))
                .collect::<Option<Vec<_>>>()
            else {
                uncovered.push(fragment.clone());
                continue;
            };
            obs.indexed_fragments += 1;
            for (field, (scorer, reference)) in stats.values_mut().zip(references).enumerate() {
                let projected = self.project(reference, terms[field].clone(), &permit).await?;
                scorer.total_tokens = scorer
                    .total_tokens
                    .checked_add(reference.total_tokens)
                    .ok_or(DatasetError::InvalidOffset)?;
                let docs = usize::try_from(reference.num_docs).map_err(|_| DatasetError::InvalidOffset)?;
                scorer.num_docs = scorer.num_docs.checked_add(docs).ok_or(DatasetError::InvalidOffset)?;
                if projected.terms.is_empty() {
                    continue;
                }
                for entry in &projected.terms {
                    let count = scorer.token_docs.get_mut(&entry.term).ok_or(DatasetError::InvalidColumn {
                        column: TEXT_TERMS_COLUMN,
                    })?;
                    *count = count.checked_add(entry.postings.len()).ok_or(DatasetError::InvalidOffset)?;
                }
                let cached = available.checked_sub(projected.retained_bytes()).map(|remaining| {
                    available = remaining;
                    projected
                });
                hits.entry(fragment.id).or_default().push(FieldHits {
                    reference,
                    field,
                    cached,
                });
            }
        }

        let mut best = BinaryHeap::with_capacity(top_k.get());
        if !uncovered.is_empty() {
            obs.scanned_fragments = uncovered.len() as u64;
            let fragments = Some(uncovered.as_slice());
            let counted = text::scan_statistics(self.dataset, fragments, &mut stats).await?;
            let scored = text::scan_matches(self.dataset, fragments, &stats, filter.clone(), top_k, &mut best).await?;
            obs.text_rows_scanned = counted.saturating_add(scored);
            obs.rows_read = obs.text_rows_scanned;
        }

        let mut ranking = Ranking {
            dataset: self.dataset,
            stats: &stats,
            filter: filter.as_ref(),
            top_k,
            best,
            pending: Vec::new(),
            rows_read: 0,
        };
        for (fragment_id, matches) in hits {
            let mut projections = Vec::with_capacity(matches.len());
            for hit in matches {
                let projection = match hit.cached {
                    Some(projection) => projection,
                    None => self.project(hit.reference, terms[hit.field].clone(), &permit).await?,
                };
                projections.push((hit.field, &stats[hit.reference.field_name.as_str()], projection));
            }
            let mut end = 0;
            while let Some(start) = projections
                .iter()
                .filter_map(|(_, _, projection)| {
                    let lengths = &projection.lengths;
                    lengths
                        .get(lengths.partition_point(|row| row.row_offset < end))
                        .map(|row| row.row_offset)
                })
                .min()
            {
                end = start.saturating_add(SCORE_WINDOW_ROWS);
                let mut rows = BTreeMap::new();
                for (field, scorer, projected) in &projections {
                    projected.score(scorer, *field, start..end, &mut rows).await?;
                }
                for (offset, scores) in rows {
                    let row_id = (fragment_id << 32) | u64::from(offset);
                    ranking.push(row_id, scores).await?;
                }
            }
        }
        ranking.flush().await?;
        obs.rows_read = obs.rows_read.saturating_add(ranking.rows_read);
        Ok((ranking.best.into_sorted_vec(), obs))
    }
}

struct Ranking<'a> {
    dataset: &'a Dataset,
    stats: &'a QueryStatistics<'a>,
    filter: Option<&'a ValidatedFilter>,
    top_k: NonZeroUsize,
    best: BinaryHeap<TextMatch>,
    pending: Vec<(u64, [f64; MAX_SEARCH_FIELDS], f64)>,
    rows_read: u64,
}

impl Ranking<'_> {
    async fn push(&mut self, row_id: u64, scores: [f64; MAX_SEARCH_FIELDS]) -> Result<(), DatasetError> {
        let total = scores.iter().sum::<f64>();
        // Ties must reach the key comparison before the top-k cutoff.
        if total <= 0.0
            || (self.best.len() == self.top_k.get() && self.best.peek().is_some_and(|last| total < last.total_score()))
        {
            return Ok(());
        }
        self.pending.push((row_id, scores, total));
        // Filter metadata can be 40 KiB per row. Keep both projections near 4 MiB.
        let batch_size = if self.filter.is_some() { 64 } else { 1024 };
        if self.pending.len() >= batch_size {
            self.flush().await?;
        }
        Ok(())
    }

    async fn flush(&mut self) -> Result<(), DatasetError> {
        if self.pending.is_empty() {
            return Ok(());
        }
        let mut columns = vec![KEY_COLUMN];
        if self.filter.is_some() {
            columns.push(FILTER_METADATA_COLUMN);
        }
        let ids: Vec<_> = self.pending.iter().map(|row| row.0).collect();
        let projection = ProjectionRequest::from_columns(columns, self.dataset.schema());
        let batch = self.dataset.take_rows(&ids, projection).await?;
        if batch.num_rows() != ids.len() {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "inverted index candidate is not live in the committed fragment",
            }
            .into());
        }
        self.rows_read = self.rows_read.saturating_add(ids.len() as u64);
        let keys = required_array::<StringArray>(&batch, KEY_COLUMN)?;
        let metadata = self
            .filter
            .map(|_| column_array::<StringArray>(&batch, FILTER_METADATA_COLUMN))
            .transpose()?;
        for (i, (row_id, values, total)) in self.pending.drain(..).enumerate() {
            if let (Some(filter), Some(column)) = (self.filter, metadata) {
                let bytes = column.is_valid(i).then(|| column.value(i).as_bytes());
                if !matches_filter(bytes, filter)? {
                    continue;
                }
            }
            let scores = self
                .stats
                .keys()
                .zip(values)
                .filter(|(_, score)| *score > 0.0)
                .map(|(key, score)| ((*key).to_owned(), score as f32))
                .collect();
            let candidate = TextMatch::from_parts(keys.value(i).to_owned(), row_id, scores, total);
            text::rank(&mut self.best, candidate, self.top_k);
        }
        Ok(())
    }
}
