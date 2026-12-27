// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Text search over a single committed dataset, including partially indexed snapshots.

use std::{
    collections::{BTreeMap, BinaryHeap, HashSet},
    num::NonZeroUsize,
    sync::Arc,
    time::Duration,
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
// Reserve room for the projection cache and a small decoder while the snapshot
// is unknown. Only this initial reservation can wait, before taking catalog locks.
const QUERY_BUDGET_MIB: usize = 1024;
const UPFRONT_MIB: u32 = 32;
const ADMISSION_TIMEOUT: Duration = Duration::from_millis(250);

pub(in crate::lance) fn new_budget() -> Arc<Semaphore> {
    Arc::new(Semaphore::new(QUERY_BUDGET_MIB))
}

/// Initial reservation for a single text or hybrid search. Dropping it returns
/// the capacity to the originating node, including on cancellation.
pub struct TextQueryPermit(OwnedSemaphorePermit);

impl TextQueryPermit {
    pub(in crate::lance) async fn acquire(budget: &Arc<Semaphore>) -> Result<Self, DatasetError> {
        tokio::time::timeout(ADMISSION_TIMEOUT, budget.clone().acquire_many_owned(UPFRONT_MIB))
            .await
            .map_err(|_| DatasetError::TextQuerySaturated)?
            .map(Self)
            .map_err(|_| DatasetError::TextQuerySaturated)
    }

    // Snapshot readers already hold bucket and GC guards. Return unused capacity
    // immediately and never queue for additional permits under those guards.
    fn resize(budget: &Arc<Semaphore>, upfront: Option<Self>, bytes: usize) -> Result<OwnedSemaphorePermit, DatasetError> {
        let units = bytes.div_ceil(MIB);
        if units > QUERY_BUDGET_MIB {
            return Err(LanceManifestError::ReadLimitExceeded {
                length: bytes as u64,
                limit: (QUERY_BUDGET_MIB * MIB) as u64,
            }
            .into());
        }
        let reserve = |count| {
            budget
                .clone()
                .try_acquire_many_owned(u32::try_from(count).map_err(|_| DatasetError::InvalidOffset)?)
                .map_err(|_| DatasetError::TextQuerySaturated)
        };
        let Some(Self(mut permit)) = upfront.filter(|p| Arc::ptr_eq(p.0.semaphore(), budget)) else {
            return reserve(units);
        };
        let held = permit.num_permits();
        if units > held {
            permit.merge(reserve(units - held)?);
        } else if units < held {
            drop(permit.split(held - units));
        }
        Ok(permit)
    }
}

pub(in crate::lance) struct TextPlan<'a> {
    stats: QueryStatistics<'a>,
    available: usize,
    permit: Arc<OwnedSemaphorePermit>,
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

    pub(in crate::lance) fn prepare<'a>(
        &self,
        manifest: &InvertedIndexManifest,
        fields: &[(&'a str, &str)],
        top_k: NonZeroUsize,
        available: usize,
        upfront: Option<TextQueryPermit>,
    ) -> Result<Option<TextPlan<'a>>, DatasetError> {
        let stats = text::query_statistics(self.config, fields, top_k)?;
        if stats.is_empty() {
            return Ok(None);
        }
        // Include the cache, the largest fragment's projections, and one decoder
        // (wire buffer and validation scratch). Uncovered fragments use the scan.
        let mut largest = 0;
        let mut working_set = 0;
        'fragments: for fragment in self.dataset.manifest().fragments.iter() {
            let mut size = 0usize;
            let mut decoder = 0;
            for field in stats.keys() {
                let Some(reference) = manifest.artifact_for(field, fragment.id) else {
                    continue 'fragments;
                };
                let bytes = usize::try_from(reference.size_bytes).map_err(|_| DatasetError::InvalidOffset)?;
                decoder = decoder.max(bytes);
                size = size.saturating_add(bytes);
            }
            largest = largest.max(decoder);
            working_set = working_set.max(size);
        }
        let term_bytes = stats.values().fold(0usize, |total, field| {
            total.saturating_add(field.token_docs.len().saturating_mul(size_of::<InvertedTermEntry>()))
        });
        let bytes = available
            .saturating_add(working_set)
            .saturating_add(largest.saturating_mul(3))
            .saturating_add(term_bytes);
        let permit = TextQueryPermit::resize(self.budget, upfront, bytes)?;
        Ok(Some(TextPlan {
            stats,
            available,
            permit: Arc::new(permit),
        }))
    }

    pub(in crate::lance) async fn search(
        &self,
        manifest: &InvertedIndexManifest,
        plan: Option<TextPlan<'_>>,
        top_k: NonZeroUsize,
        filter: Option<ValidatedFilter>,
    ) -> Result<(Vec<TextMatch>, TextQueryObservation), DatasetError> {
        let mut obs = TextQueryObservation::default();
        let Some(TextPlan {
            mut stats,
            mut available,
            permit,
        }) = plan
        else {
            return Ok((Vec::new(), obs));
        };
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

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn text_admission_waits_only_upfront_and_releases_cancelled_reservations() {
        let budget = new_budget();
        let mut held = budget
            .clone()
            .try_acquire_many_owned(u32::try_from(QUERY_BUDGET_MIB).expect("bounded budget"))
            .expect("idle budget");
        let start = tokio::time::Instant::now();
        assert!(matches!(TextQueryPermit::acquire(&budget).await, Err(DatasetError::TextQuerySaturated)));
        assert_eq!(start.elapsed(), ADMISSION_TIMEOUT);

        {
            let cancelled = TextQueryPermit::acquire(&budget);
            tokio::pin!(cancelled);
            assert!(futures::poll!(&mut cancelled).is_pending());
            drop(held.split(1));
        }
        assert_eq!(budget.available_permits(), 1);

        let pending = TextQueryPermit::acquire(&budget);
        tokio::pin!(pending);
        assert!(futures::poll!(&mut pending).is_pending());
        drop(held.split(UPFRONT_MIB as usize - 1));
        let upfront = pending.await.expect("capacity released during wait");
        assert!(matches!(
            TextQueryPermit::resize(&budget, Some(upfront), (UPFRONT_MIB as usize + 1) * MIB),
            Err(DatasetError::TextQuerySaturated)
        ));
        assert_eq!(budget.available_permits(), UPFRONT_MIB as usize);
        drop(held);
        assert_eq!(budget.available_permits(), QUERY_BUDGET_MIB);
    }

    #[tokio::test]
    async fn text_reservations_track_concurrent_small_and_large_queries() {
        let budget = new_budget();
        let mut active = Vec::new();
        for _ in 0..16 {
            let permit = TextQueryPermit::acquire(&budget).await.expect("small query");
            active.push(TextQueryPermit::resize(&budget, Some(permit), PROJECTION_CACHE_BYTES + 1).expect("small decoder"));
        }
        assert_eq!(budget.available_permits(), QUERY_BUDGET_MIB - 16 * 17);
        let permit = TextQueryPermit::acquire(&budget).await.expect("large query");
        let large = TextQueryPermit::resize(&budget, Some(permit), 256 * MIB).expect("large decoder");
        assert_eq!(budget.available_permits(), QUERY_BUDGET_MIB - 16 * 17 - 256);
        drop((large, active));
        assert_eq!(budget.available_permits(), QUERY_BUDGET_MIB);
    }
}
