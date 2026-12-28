// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BinaryHeap},
    num::NonZeroUsize,
};

use futures::TryStreamExt;
use lance::{
    Dataset,
    deps::arrow_array::{Array, StringArray, UInt64Array, builder::StringBuilder},
};
use lance_index::scalar::inverted::{MemBM25Scorer, Scorer};
use lance_table::format::Fragment;
use lance_tokenizer::{IcuTokenizer, Language, LowerCaser, RemoveLongFilter, Stemmer, StopWordFilter, TextAnalyzer, TokenStream};
use serde_json::Value;

use super::{
    DatasetError, SearchConfiguration, VectorRecord,
    dataset::{column_array, execute_scanner_with_plan, plan_dataset_rows_read, required_array},
    filter::filter_expr,
    schema::{KEY_COLUMN, TEXT_TERMS_COLUMN},
};
use crate::filter::ValidatedFilter;

pub(super) type Frequencies = BTreeMap<String, u32>;
type DocumentTerms = BTreeMap<String, Frequencies>;

pub(super) fn analyzer(code: Option<&str>) -> Result<TextAnalyzer, DatasetError> {
    let mut builder = TextAnalyzer::builder(IcuTokenizer::default().into_streaming())
        .filter(RemoveLongFilter::limit(256))
        .filter(LowerCaser)
        .dynamic();
    let language = match code {
        None => return Ok(builder.build()),
        Some("de") => Language::German,
        Some("en") => Language::English,
        Some("es") => Language::Spanish,
        Some("fr") => Language::French,
        Some("it") => Language::Italian,
        Some("nl") => Language::Dutch,
        Some("pt") => Language::Portuguese,
        Some(code @ ("zh" | "ja" | "ko")) => {
            let words = stop_words::lookup(code).ok_or(DatasetError::InvalidColumn {
                column: TEXT_TERMS_COLUMN,
            })?;
            return Ok(builder
                .filter(StopWordFilter::remove(words.iter().map(|w| (*w).to_owned())))
                .build());
        }
        _ => {
            return Err(DatasetError::InvalidColumn {
                column: TEXT_TERMS_COLUMN,
            });
        }
    };
    if let Some(filter) = StopWordFilter::new(language) {
        builder = builder.filter_dynamic(filter);
    }
    Ok(builder.filter(Stemmer::new(language)).build())
}

pub(super) fn count_terms(analyzer: &mut TextAnalyzer, text: &str, counts: &mut Frequencies) {
    let mut stream = analyzer.token_stream(text);
    while stream.advance() {
        *counts.entry(stream.token().text.clone()).or_default() += 1;
    }
}

pub(super) fn extract_field_terms(analyzer: &mut TextAnalyzer, value: Option<&Value>, counts: &mut Frequencies) {
    match value {
        Some(Value::String(text)) => count_terms(analyzer, text, counts),
        Some(Value::Array(items)) => {
            for text in items.iter().filter_map(Value::as_str) {
                count_terms(analyzer, text, counts);
            }
        }
        _ => {}
    }
}

pub(super) fn index_batch(records: &[VectorRecord], config: &SearchConfiguration) -> Result<StringArray, DatasetError> {
    let mut analyzers = config
        .fields
        .iter()
        .map(|(key, code)| Ok((key, analyzer(code.as_deref())?)))
        .collect::<Result<Vec<_>, DatasetError>>()?;
    let mut column = StringBuilder::new();
    for record in records {
        let mut document = DocumentTerms::new();
        for (key, analyzer) in &mut analyzers {
            let mut counts = Frequencies::new();
            extract_field_terms(analyzer, record.metadata.as_ref().and_then(|m| m.get(*key)), &mut counts);
            if !counts.is_empty() {
                document.insert((*key).clone(), counts);
            }
        }
        if document.is_empty() {
            column.append_null();
        } else {
            column.append_value(serde_json::to_string(&document)?);
        }
    }
    Ok(column.finish())
}

#[derive(Debug)]
pub struct TextMatch {
    pub key: String,
    pub row_id: u64,
    pub scores: BTreeMap<String, f32>,
    total: f64,
}

impl TextMatch {
    pub(super) fn from_parts(key: String, row_id: u64, scores: BTreeMap<String, f32>, total: f64) -> Self {
        Self {
            key,
            row_id,
            scores,
            total,
        }
    }

    pub fn total_score(&self) -> f64 {
        self.total
    }
}

// Keep the least relevant candidate at the heap root, breaking ties by key.
impl Ord for TextMatch {
    fn cmp(&self, other: &Self) -> Ordering {
        other.total.total_cmp(&self.total).then_with(|| self.key.cmp(&other.key))
    }
}
impl PartialOrd for TextMatch {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for TextMatch {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for TextMatch {}

pub(super) fn field_length(counts: &Frequencies) -> Result<u32, DatasetError> {
    counts
        .values()
        .try_fold(0_u32, |n, count| n.checked_add(*count))
        .ok_or(DatasetError::InvalidColumn {
            column: TEXT_TERMS_COLUMN,
        })
}

pub(super) async fn search(
    dataset: &Dataset,
    config: &SearchConfiguration,
    fields: &[(&str, &str)],
    top_k: NonZeroUsize,
    filter: Option<ValidatedFilter>,
) -> Result<Vec<TextMatch>, DatasetError> {
    search_with_rows_read(dataset, config, fields, top_k, filter)
        .await
        .map(|(matches, _)| matches)
}

pub(super) async fn search_with_rows_read(
    dataset: &Dataset,
    config: &SearchConfiguration,
    fields: &[(&str, &str)],
    top_k: NonZeroUsize,
    filter: Option<ValidatedFilter>,
) -> Result<(Vec<TextMatch>, u64), DatasetError> {
    let mut stats = query_statistics(config, fields, top_k)?;
    if stats.is_empty() {
        return Ok((Vec::new(), 0));
    }
    let rows = scan_statistics(dataset, None, &mut stats).await?;
    let mut best = BinaryHeap::with_capacity(top_k.get());
    let scored = scan_matches(dataset, None, &stats, filter, top_k, &mut best).await?;
    Ok((best.into_sorted_vec(), rows.saturating_add(scored)))
}

pub(super) type QueryStatistics<'a> = BTreeMap<&'a str, MemBM25Scorer>;

pub(super) fn query_statistics<'a>(
    config: &SearchConfiguration,
    fields: &[(&'a str, &str)],
    top_k: NonZeroUsize,
) -> Result<QueryStatistics<'a>, DatasetError> {
    if top_k.get() > 10_000 {
        return Err(DatasetError::InvalidQueryLimit);
    }
    let mut stats = BTreeMap::new();
    for &(key, text) in fields {
        let code = config
            .fields
            .get(key)
            .filter(|_| !config.is_building(key))
            .ok_or(DatasetError::InvalidColumn {
                column: TEXT_TERMS_COLUMN,
            })?;
        let mut terms = Frequencies::new();
        count_terms(&mut analyzer(code.as_deref())?, text, &mut terms);
        if !terms.is_empty() {
            stats.insert(key, MemBM25Scorer::new(0, 0, terms.into_keys().map(|term| (term, 0)).collect()));
        }
    }
    Ok(stats)
}

pub(super) async fn scan_statistics(
    dataset: &Dataset,
    fragments: Option<&[Fragment]>,
    stats: &mut QueryStatistics<'_>,
) -> Result<u64, DatasetError> {
    // BM25 document frequencies describe the whole committed field. Filtering applies only to candidate selection.
    let mut scan = dataset.scan();
    if let Some(fragments) = fragments {
        scan.with_fragments(fragments.to_vec());
    }
    scan.project(&[TEXT_TERMS_COLUMN])?
        .batch_size(128)
        .batch_size_bytes(2 * 1024 * 1024)
        .batch_readahead(1)
        .fragment_readahead(1);
    let (stats_plan, mut stream) = execute_scanner_with_plan(&scan, Some(128)).await?;
    let mut stats_yielded: u64 = 0;
    while let Some(batch) = stream.try_next().await? {
        stats_yielded = stats_yielded.saturating_add(batch.num_rows() as u64);
        let terms = column_array::<StringArray>(&batch, TEXT_TERMS_COLUMN)?;
        for json in terms.iter().flatten() {
            let document: DocumentTerms = serde_json::from_str(json)?;
            for (key, field) in stats.iter_mut() {
                if let Some(counts) = document.get(*key) {
                    field.total_tokens += u64::from(field_length(counts)?);
                    field.num_docs += 1;
                    for (term, df) in &mut field.token_docs {
                        *df += usize::from(counts.contains_key(term));
                    }
                }
            }
        }
        tokio::task::yield_now().await;
    }
    drop(stream);
    Ok(plan_dataset_rows_read(stats_plan.as_ref()).max(stats_yielded))
}

pub(super) async fn scan_matches(
    dataset: &Dataset,
    fragments: Option<&[Fragment]>,
    stats: &QueryStatistics<'_>,
    filter: Option<ValidatedFilter>,
    top_k: NonZeroUsize,
    best: &mut BinaryHeap<TextMatch>,
) -> Result<u64, DatasetError> {
    let mut scan = dataset.scan();
    if let Some(fragments) = fragments {
        scan.with_fragments(fragments.to_vec());
    }
    scan.project(&[KEY_COLUMN, TEXT_TERMS_COLUMN])?
        .with_row_id()
        .batch_size(128)
        .batch_size_bytes(2 * 1024 * 1024)
        .batch_readahead(1)
        .fragment_readahead(1);
    if let Some(filter) = filter {
        scan.filter_expr(filter_expr(filter));
    }
    let (score_plan, mut stream) = execute_scanner_with_plan(&scan, Some(128)).await?;
    let mut score_yielded: u64 = 0;
    while let Some(batch) = stream.try_next().await? {
        score_yielded = score_yielded.saturating_add(batch.num_rows() as u64);
        let terms = column_array::<StringArray>(&batch, TEXT_TERMS_COLUMN)?;
        let keys = required_array::<StringArray>(&batch, KEY_COLUMN)?;
        let ids = required_array::<UInt64Array>(&batch, "_rowid")?;
        for row in 0..batch.num_rows() {
            if terms.is_null(row) {
                continue;
            }
            let document: DocumentTerms = serde_json::from_str(terms.value(row))?;
            let mut scores = BTreeMap::new();
            let mut total = 0.0;
            for (key, field) in stats {
                if let Some(counts) = document.get(*key) {
                    let length = field_length(counts)?;
                    // BTreeMap iteration makes the accumulation order independent of hash seeds.
                    let score: f64 = counts
                        .iter()
                        .filter(|(term, _)| field.token_docs.contains_key(*term))
                        .map(|(term, &tf)| f64::from(field.query_weight(term)) * f64::from(field.doc_weight(tf, length)))
                        .sum();
                    if score > 0.0 {
                        scores.insert((*key).to_owned(), score as f32);
                        total += score;
                    }
                }
            }
            if scores.is_empty() {
                continue;
            }
            let candidate = TextMatch {
                key: keys.value(row).to_owned(),
                row_id: ids.value(row),
                scores,
                total,
            };
            rank(best, candidate, top_k);
        }
        tokio::task::yield_now().await;
    }
    drop(stream);
    Ok(plan_dataset_rows_read(score_plan.as_ref()).max(score_yielded))
}

pub(super) fn rank(best: &mut BinaryHeap<TextMatch>, candidate: TextMatch, top_k: NonZeroUsize) {
    if best.len() < top_k.get() {
        best.push(candidate);
    } else if let Some(mut last) = best.peek_mut()
        && candidate < *last
    {
        *last = candidate;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    proptest::proptest! {
        #[test]
        fn searchable_metadata_preserves_query_terms(text in ".{0,512}") {
            let config = SearchConfiguration { fields: BTreeMap::from([("field".to_owned(), None)]), ..Default::default() };
            let record = VectorRecord { key:"key".into(), data:vec![0.0], metadata:Some(serde_json::Map::from_iter([
                ("field".to_owned(), Value::String(text.clone()))
            ])) };
            let batch = index_batch(&[record], &config).expect("index text");
            let mut query = Frequencies::new();
            count_terms(&mut analyzer(None).expect("query analyzer"), &text, &mut query);
            if query.is_empty() {
                proptest::prop_assert!(batch.is_null(0));
            } else {
                let decoded: DocumentTerms = serde_json::from_str(batch.value(0)).expect("token frequencies");
                proptest::prop_assert_eq!(&decoded["field"], &query);
            }
        }
    }

    #[test]
    fn analyzer_uses_unicode_boundaries_and_excludes_tokens_over_255_bytes() {
        let mut analyzer = analyzer(None).expect("standard analyzer");
        let mut terms = Frequencies::new();
        let allowed = "x".repeat(255);
        count_terms(&mut analyzer, &format!("ÉTÉ, Café! {allowed} {}", "x".repeat(256)), &mut terms);
        assert_eq!(terms, BTreeMap::from([("été".into(), 1), ("café".into(), 1), (allowed, 1)]));
    }

    #[test]
    fn configured_analyzers_process_text_for_all_modeled_languages() {
        for (code, text) in [
            ("de", "Bücher"),
            ("en", "running"),
            ("fr", "jardins"),
            ("es", "libros"),
            ("pt", "livros"),
            ("it", "libri"),
            ("nl", "boeken"),
            ("zh", "图书馆"),
            ("ja", "図書館"),
            ("ko", "도서관"),
        ] {
            let mut terms = Frequencies::new();
            count_terms(&mut analyzer(Some(code)).expect("language analyzer"), text, &mut terms);
            assert!(!terms.is_empty(), "{code}");
        }
        let mut terms = Frequencies::new();
        count_terms(&mut analyzer(Some("en")).unwrap(), "the running fox", &mut terms);
        assert_eq!(terms, BTreeMap::from([("run".into(), 1), ("fox".into(), 1)]));
    }
}
