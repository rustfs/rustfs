// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read a source vector and rank its neighbors against one admitted snapshot.

use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::collections::HashSet;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueryByKey {
    pub(crate) key: String,
    pub(crate) top_k: i32,
    pub(crate) filter: Option<Value>,
    pub(crate) text: Option<TextClause>,
    pub(crate) return_metadata: bool,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TextClause {
    pub(crate) metadata_key: String,
    pub(crate) text: String,
}

/// The Admin page scope authenticates these opaque claims before use.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct QueryCursor {
    revision: [u8; 32],
    ranking: [u8; 32],
    offset: usize,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct QueryByKeyPage {
    pub(crate) matches: Vec<VectorMatch>,
    pub(crate) distance_metric: dto::DistanceMetric,
    #[serde(skip)]
    pub(crate) next: Option<QueryCursor>,
}

#[derive(Serialize)]
pub(crate) struct VectorMatch {
    key: String,
    #[serde(skip_serializing_if = "Option::is_none", serialize_with = "serialize_distance")]
    distance: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bm25: Option<f32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    fused: Option<f64>,
}

fn serialize_distance<S: serde::Serializer>(value: &Option<f32>, serializer: S) -> Result<S::Ok, S::Error> {
    match value {
        Some(n) if *n == f32::INFINITY => serializer.serialize_str("Infinity"),
        Some(n) if n.is_finite() => serializer.serialize_f32(*n),
        Some(_) => Err(serde::ser::Error::custom("invalid vector distance")),
        None => serializer.serialize_none(),
    }
}

impl<B: TableCatalogObjectBackend> VectorService<B> {
    pub(crate) fn query_by_key<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        key: String,
        page_size: usize,
        cursor: Option<QueryCursor>,
    ) -> BoxFuture<'a, Result<QueryByKeyPage, VectorServiceError>> {
        Box::pin(async move {
            let Request::QueryVectors(input) = context.request() else {
                return Err(VectorServiceError::InvalidContext("expected an admitted key query"));
            };
            input.validate_key_query(&key, context.bucket().region())?;
            if !(1..=500).contains(&page_size) {
                return Err(ProtocolError::validation("pageSize", "must be between 1 and 500").into());
            }
            let top_k = usize::try_from(input.top_k)
                .ok()
                .and_then(NonZeroUsize::new)
                .ok_or_else(|| ProtocolError::validation("topK", "must be between 1 and 10000"))?;
            let fields = input
                .query_texts
                .iter()
                .flatten()
                .map(|q| (q.metadata_key.as_str(), q.text.as_str()))
                .collect::<Vec<_>>();
            // Key cursors recompute the ranking on every page. Reserve text capacity before taking index guards.
            let text_permit = if fields.is_empty() {
                None
            } else {
                Some(
                    self.numeric_proof_cache
                        .acquire_text_query_upfront()
                        .await
                        .map_err(text_query_error)?,
                )
            };
            let bound = self.bind_current_index(context).await?;
            let head = bound.entry.head().expected_head();
            let snapshot = bound.engine.open_catalog_entry(&bound.access, &bound.entry).await?;

            // The durable Catalog generation covers every source write, even a
            // same-value overwrite. The resource binding includes both incarnations.
            let revision = pagination::digest(&(
                "rustfs-query-by-key-v1",
                self.page_binding(context, &bound)?,
                &key,
                head.generation().get(),
                head.version_token().as_str(),
                snapshot.snapshot_version(),
                snapshot.snapshot_digest(),
            ))?;
            if cursor
                .as_ref()
                .is_some_and(|c| c.revision != revision || c.offset == 0 || c.offset >= top_k.get())
            {
                return Err(PaginationError::InvalidToken.into());
            }
            let search = &bound.index.search;
            if fields.iter().any(|(field, _)| {
                search.mode != VectorIndexMode::Enhanced || search.is_building(field) || !search.fields.contains_key(*field)
            }) {
                return Err(ProtocolError::validation("text", "requires an active text search field").into());
            }
            let filter = input
                .filter
                .as_ref()
                .map(|filter| ValidatedFilter::parse(filter, &bound.index.non_filterable_metadata_keys))
                .transpose()?;
            let (source_rows, used_key_btree) = snapshot
                .get_with_observation(
                    std::slice::from_ref(&key),
                    VectorProjection {
                        data: true,
                        metadata: false,
                    },
                )
                .await?;
            crate::table_catalog::record_vector_key_lookup(true, used_key_btree);
            let source = match source_rows.as_slice() {
                [] => return Err(ProtocolError::new(ErrorCode::NotFound, "Vector not found").into()),
                [
                    ProjectedVector {
                        key: found,
                        data: Some(data),
                        metadata: None,
                    },
                ] if *found == key => data.as_slice(),
                _ => return Err(VectorServiceError::InvalidContext("invalid source vector projection")),
            };
            #[cfg(test)]
            bound.engine.pause_query_snapshot(&snapshot, &head).await;
            let (candidates, _) = snapshot
                .query_matches_with_observation(Some(source), &fields, top_k, filter, text_permit)
                .await
                .map_err(text_query_error)?;
            if candidates.len() > top_k.get() {
                return Err(VectorServiceError::InvalidContext("query returned too many candidates"));
            }
            let ranking = ranking_digest(source, &candidates, fields.first().map(|(key, _)| *key))?;
            let start = cursor.as_ref().map_or(0, |c| c.offset);
            if cursor
                .as_ref()
                .is_some_and(|c| c.ranking != ranking || start >= candidates.len())
            {
                return Err(PaginationError::InvalidToken.into());
            }
            let end = (start + page_size).min(candidates.len());
            let next = (end < candidates.len()).then_some(QueryCursor {
                revision,
                ranking,
                offset: end,
            });
            let page = candidates.into_iter().skip(start).take(page_size).collect::<Vec<_>>();
            let mut metadata = if input.return_metadata == Some(true) && !page.is_empty() {
                let locators = page.iter().map(|candidate| candidate.locator).collect::<Vec<_>>();
                let rows = snapshot
                    .hydrate_rows(
                        &locators,
                        VectorProjection {
                            data: false,
                            metadata: true,
                        },
                    )
                    .await?;
                if rows.len() != page.len()
                    || rows
                        .iter()
                        .zip(&page)
                        .any(|(row, candidate)| row.key != candidate.key || row.data.is_some())
                {
                    return Err(VectorServiceError::InvalidContext("metadata did not match ranked candidates"));
                }
                rows.into_iter()
            } else {
                Vec::new().into_iter()
            };
            let current = self.catalog.read_catalog_head_with_guard(&bound.guard).await?;
            bound.guard.check_held()?;
            if current.expected_head() != head {
                return Err(if cursor.is_some() {
                    PaginationError::InvalidToken.into()
                } else {
                    VectorServiceError::InvalidContext("index changed during query")
                });
            }
            let matches = page
                .into_iter()
                .map(|candidate| VectorMatch {
                    key: candidate.key,
                    distance: candidate
                        .distance_f64
                        .map(|d| if d > f64::from(f32::MAX) { f32::INFINITY } else { d as f32 }),
                    metadata: metadata.next().and_then(|row| row.metadata).map(Value::Object),
                    bm25: candidate.bm25.into_values().next(),
                    fused: candidate.fused,
                })
                .collect();
            Ok(QueryByKeyPage {
                matches,
                distance_metric: public_metric(snapshot.distance_metric()),
                next,
            })
        })
    }
}

/// Re-execution must reproduce every rank and score, including ties and
/// candidates outside this page. Hash one row at a time to bound scratch space.
fn ranking_digest(source: &[f32], candidates: &[QueryMatch], text_field: Option<&str>) -> Result<[u8; 32], VectorServiceError> {
    let mut seen = HashSet::with_capacity(candidates.len());
    let mut digest = Sha256::new();
    digest.update((source.len() as u64).to_be_bytes());
    for value in source {
        digest.update(value.to_be_bytes());
    }
    let mut encoded = Vec::new();
    for candidate in candidates {
        let bm25 = candidate.bm25.first_key_value();
        if !seen.insert(&candidate.key)
            || candidate.distance_f64.is_none() && bm25.is_none()
            || candidate.distance_f64.is_some_and(|n| n.is_nan() || n < 0.0)
            || candidate.fused.is_some_and(|n| !n.is_finite())
            || candidate.bm25.len() > 1
            || bm25.is_some_and(|(field, n)| Some(field.as_str()) != text_field || !n.is_finite())
        {
            return Err(VectorServiceError::InvalidContext("invalid query ranking"));
        }
        encoded.clear();
        serde_json::to_writer(
            &mut encoded,
            &(
                &candidate.key,
                candidate.locator,
                candidate.distance_f64.map(f64::to_bits),
                bm25.map(|(_, n)| n.to_bits()),
                candidate.fused.map(f64::to_bits),
            ),
        )
        .map_err(PaginationError::Encoding)?;
        digest.update(&encoded);
    }
    Ok(digest.finalize().into())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(key: &str) -> QueryMatch {
        QueryMatch {
            key: key.into(),
            locator: engine::EngineRowLocator::from_raw(0),
            distance_f64: Some(1.0),
            bm25: BTreeMap::new(),
            fused: None,
        }
    }

    #[test]
    fn query_by_key_ranking_binds_source_ties_and_scores() {
        let mut rows = [candidate("a"), candidate("b")];
        let digest = ranking_digest(&[1.0], &rows, None).unwrap();
        assert_ne!(ranking_digest(&[2.0], &rows, None).unwrap(), digest);
        rows.reverse();
        assert_ne!(ranking_digest(&[1.0], &rows, None).unwrap(), digest);
        rows.reverse();
        rows[1].distance_f64 = Some(1.0 + f64::EPSILON);
        assert_ne!(ranking_digest(&[1.0], &rows, None).unwrap(), digest);
        rows[1].key = "a".into();
        assert!(ranking_digest(&[1.0], &rows, None).is_err());
    }

    #[test]
    fn query_by_key_only_accepts_positive_infinity_for_distance() {
        let mut row = candidate("item");
        row.distance_f64 = Some(f64::INFINITY);
        assert!(ranking_digest(&[1.0], std::slice::from_ref(&row), None).is_ok());
        let output = VectorMatch {
            key: row.key.clone(),
            distance: Some(f32::INFINITY),
            bm25: None,
            metadata: None,
            fused: None,
        };
        assert_eq!(
            serde_json::to_value(output).unwrap(),
            serde_json::json!({"key": "item", "distance": "Infinity"})
        );
        for invalid in [f64::NEG_INFINITY, f64::NAN] {
            row.distance_f64 = Some(invalid);
            assert!(ranking_digest(&[1.0], std::slice::from_ref(&row), None).is_err());
        }
        row.distance_f64 = None;
        row.bm25.insert("title".into(), 1.0);
        assert!(ranking_digest(&[1.0], std::slice::from_ref(&row), Some("title")).is_ok());
        assert!(ranking_digest(&[1.0], std::slice::from_ref(&row), Some("other")).is_err());
        row.fused = Some(f64::INFINITY);
        assert!(ranking_digest(&[1.0], std::slice::from_ref(&row), Some("title")).is_err());
        row.fused = None;
        row.bm25.insert("title".into(), f32::INFINITY);
        assert!(ranking_digest(&[1.0], &[row], Some("title")).is_err());
    }
}
