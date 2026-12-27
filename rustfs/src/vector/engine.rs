// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Strict engine-neutral boundary for S3 Vectors service and pagination layers.

use std::{
    collections::BTreeMap,
    num::{NonZeroU8, NonZeroU64, NonZeroUsize},
    sync::Arc,
};

use futures::{future::BoxFuture, stream::BoxStream};
use serde::{Deserialize, Serialize};

use crate::{
    storage_api::vector::ManagedObjectAccess,
    table_catalog::{
        CatalogFormat, CatalogMetadataRef, CatalogName, CatalogResourceIdentity, PreparedCatalogCommit,
        TableCatalogObjectBackend, VectorCatalogEntry,
    },
};

use super::{filter::ValidatedFilter, model::VectorDistanceMetric};

pub(crate) use super::lance::{
    DatasetError as VectorDatasetError, LIST_VECTORS_MAX_PROCESSED_BYTES, LanceManifestError as VectorManifestError,
    LanceNumericProofCache as VectorEngineCache, LanceOperationContext as VectorOperationContext, ListVectorsMemoryBudget,
    ListVectorsPagePermit, ManagedManifestObjects as ManagedVectorObjects, ManagedObjectIoSnapshot as VectorIoSnapshot,
    ManifestIoLimits as VectorIoLimits, ManifestPrepareRequest as VectorPrepareRequest, MeteredVectorBatch, ProjectedVector,
    SearchConfiguration, TextQueryPermit, VectorIndexManifestSpec as VectorIndexSpec, VectorIndexMode, VectorProjection,
    VectorRecord, decode_initialization_payload, encode_initialization_payload, estimate_decoded_vector_bytes,
    plan_initial_manifest, validate_record_keys,
};
#[cfg(test)]
pub(crate) use super::lance::{LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES, LIST_VECTORS_MAX_DECODED_BYTES};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueryExecutionObservation {
    pub mode: crate::table_catalog::VectorQueryMode,
    pub index_state: crate::table_catalog::VectorQueryIndexState,
    pub ann_index_kind: Option<crate::table_catalog::VectorIndexKind>,
    pub index_built: bool,
    pub index_used: bool,
    pub fallback_reason: crate::table_catalog::VectorQueryFallbackReason,
    pub rows_read: u64,
    pub text: crate::table_catalog::VectorTextQueryStats,
}

/// Opaque snapshot-scoped row locator used by pagination and metadata hydration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub(crate) struct EngineRowLocator(u64);

impl EngineRowLocator {
    pub(crate) const fn from_raw(value: u64) -> Self {
        Self(value)
    }

    pub(crate) const fn into_raw(self) -> u64 {
        self.0
    }
}

/// Engine-neutral ranked candidate returned by `QueryVectors`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct QueryMatch {
    pub key: String,
    pub locator: EngineRowLocator,
    pub distance_f64: Option<f64>,
    pub bm25: BTreeMap<String, f32>,
    pub fused: Option<f64>,
}

#[async_trait::async_trait]
pub(crate) trait VectorSnapshotOps: Send + Sync {
    fn distance_metric(&self) -> VectorDistanceMetric;
    fn snapshot_version(&self) -> u64;
    fn snapshot_digest(&self) -> [u8; 32];
    fn io_snapshot(&self) -> VectorIoSnapshot;

    #[cfg(test)]
    async fn get(&self, keys: &[String], projection: VectorProjection) -> Result<Vec<ProjectedVector>, VectorDatasetError>;

    async fn get_with_observation(
        &self,
        keys: &[String],
        projection: VectorProjection,
    ) -> Result<(Vec<ProjectedVector>, bool), VectorDatasetError>;

    async fn list_metered_stream(
        &self,
        offset: u64,
        stride: NonZeroU8,
        projection: VectorProjection,
        max_rows: Option<NonZeroUsize>,
        budget: Option<Arc<ListVectorsMemoryBudget>>,
    ) -> Result<BoxStream<'static, Result<MeteredVectorBatch, VectorDatasetError>>, VectorDatasetError>;

    async fn query_matches_with_observation(
        &self,
        query: Option<&[f32]>,
        fields: &[(&str, &str)],
        top_k: NonZeroUsize,
        filter: Option<ValidatedFilter>,
        text_permit: Option<TextQueryPermit>,
    ) -> Result<(Vec<QueryMatch>, QueryExecutionObservation), VectorDatasetError>;

    async fn hydrate_rows(
        &self,
        locators: &[EngineRowLocator],
        projection: VectorProjection,
    ) -> Result<Vec<ProjectedVector>, VectorDatasetError>;
}

pub(crate) const fn default_catalog_format() -> CatalogFormat {
    CatalogFormat::Lance
}

pub(crate) fn index_from_catalog<B: TableCatalogObjectBackend>(
    entry: &VectorCatalogEntry,
) -> Result<VectorIndexSpec, VectorManifestError> {
    super::lance::LanceManifestAdapter::<B>::index_from_catalog(entry)
}

/// All writers, including background work and candidate recovery, use the same activation policy.
pub(crate) fn guarded_lance_adapter<B: TableCatalogObjectBackend>(
    context: VectorOperationContext<B>,
    name: CatalogName,
    index: VectorIndexSpec,
    limits: VectorIoLimits,
    cache: Arc<VectorEngineCache>,
) -> Result<super::lance::LanceManifestAdapter<B>, VectorManifestError> {
    super::lance::LanceManifestAdapter::new_guarded(context, name, index, limits)?
        .with_inverted_index_activation(inverted_index_activation_enabled())?
        .with_numeric_proof_cache(cache)
}

fn inverted_index_activation_enabled() -> bool {
    rustfs_utils::get_env_bool(rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_WRITE, false)
        && rustfs_utils::get_env_bool(rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_FLEET_CONFIRMED, false)
}

pub(crate) struct VectorEngine<B: TableCatalogObjectBackend> {
    inner: super::lance::LanceManifestAdapter<B>,
}

impl<B: TableCatalogObjectBackend> VectorEngine<B> {
    pub(crate) fn new_guarded(
        context: VectorOperationContext<B>,
        name: CatalogName,
        index: VectorIndexSpec,
        limits: VectorIoLimits,
        cache: Arc<VectorEngineCache>,
    ) -> Result<Self, VectorManifestError> {
        let inner = guarded_lance_adapter(context, name, index, limits, cache)?;
        Ok(Self { inner })
    }

    pub(crate) fn prepare_reserved_initial_manifest<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: VectorPrepareRequest,
        reserved: &'a CatalogMetadataRef,
    ) -> BoxFuture<'a, Result<PreparedCatalogCommit, VectorManifestError>> {
        Box::pin(async move {
            let plan = plan_initial_manifest(&request.parts.resource_identity, &request.index, &request.parts.commit_id).await?;
            plan.verify_reserved_reference(reserved)?;
            self.inner.prepare_initial_manifest(access, request, &plan, reserved).await
        })
    }

    pub(crate) fn open_catalog_entry<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        entry: &'a VectorCatalogEntry,
    ) -> BoxFuture<'a, Result<VectorSnapshot<B>, VectorManifestError>> {
        Box::pin(async move {
            let snapshot = self.inner.open_catalog_entry(access, entry).await?;
            Ok(VectorSnapshot { inner: snapshot })
        })
    }

    pub(crate) fn open_committed_version<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        resource: &'a CatalogResourceIdentity,
        version: NonZeroU64,
    ) -> BoxFuture<'a, Result<VectorSnapshot<B>, VectorManifestError>> {
        Box::pin(async move {
            let snapshot = self.inner.open_committed_version(access, resource, version).await?;
            Ok(VectorSnapshot { inner: snapshot })
        })
    }

    pub(crate) fn update_metadata_configuration<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: VectorPrepareRequest,
        fields: BTreeMap<String, Option<String>>,
    ) -> BoxFuture<'a, Result<SearchConfiguration, VectorDatasetError>> {
        self.inner.update_metadata_configuration(access, request, fields)
    }

    pub(crate) fn put_vectors<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: VectorPrepareRequest,
        records: &'a [VectorRecord],
    ) -> BoxFuture<'a, Result<VectorSnapshot<B>, VectorDatasetError>> {
        Box::pin(async move {
            let snapshot = self.inner.put_vectors(access, request, records).await?;
            Ok(VectorSnapshot { inner: snapshot })
        })
    }

    pub(crate) fn delete_vectors<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: VectorPrepareRequest,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<VectorSnapshot<B>, VectorDatasetError>> {
        Box::pin(async move {
            let snapshot = self.inner.delete_vectors(access, request, keys).await?;
            Ok(VectorSnapshot { inner: snapshot })
        })
    }

    #[cfg(test)]
    pub(crate) async fn pause_query_snapshot(
        &self,
        snapshot: &VectorSnapshot<B>,
        head: &crate::table_catalog::CatalogExpectedHead,
    ) {
        self.inner.pause_query_snapshot(&snapshot.inner, head).await;
    }
}

pub(crate) struct VectorSnapshot<B: TableCatalogObjectBackend> {
    inner: super::lance::DatasetSnapshot<B>,
}

#[async_trait::async_trait]
impl<B: TableCatalogObjectBackend> VectorSnapshotOps for VectorSnapshot<B> {
    fn distance_metric(&self) -> VectorDistanceMetric {
        self.inner.info().index.distance_metric
    }

    fn snapshot_version(&self) -> u64 {
        self.inner.info().manifest_version
    }

    fn snapshot_digest(&self) -> [u8; 32] {
        *self.inner.info().reference.content_sha256().as_bytes()
    }

    fn io_snapshot(&self) -> VectorIoSnapshot {
        self.inner.io_snapshot()
    }

    #[cfg(test)]
    async fn get(&self, keys: &[String], projection: VectorProjection) -> Result<Vec<ProjectedVector>, VectorDatasetError> {
        self.inner.get(keys, projection).await
    }

    async fn get_with_observation(
        &self,
        keys: &[String],
        projection: VectorProjection,
    ) -> Result<(Vec<ProjectedVector>, bool), VectorDatasetError> {
        self.inner.get_with_observation(keys, projection).await
    }

    async fn list_metered_stream(
        &self,
        offset: u64,
        stride: NonZeroU8,
        projection: VectorProjection,
        max_rows: Option<NonZeroUsize>,
        budget: Option<Arc<ListVectorsMemoryBudget>>,
    ) -> Result<BoxStream<'static, Result<MeteredVectorBatch, VectorDatasetError>>, VectorDatasetError> {
        self.inner
            .list_metered_stream(offset, stride, projection, max_rows, budget)
            .await
    }

    async fn query_matches_with_observation(
        &self,
        query: Option<&[f32]>,
        fields: &[(&str, &str)],
        top_k: NonZeroUsize,
        filter: Option<ValidatedFilter>,
        text_permit: Option<TextQueryPermit>,
    ) -> Result<(Vec<QueryMatch>, QueryExecutionObservation), VectorDatasetError> {
        use crate::table_catalog::{
            VectorIndexKind, VectorQueryFallbackReason, VectorQueryIndexState, VectorQueryMode, VectorTextQueryStats,
        };

        // Finish sizing the text reservation before starting potentially expensive
        // vector work. A saturated hybrid request must not run either search.
        let text_search = if fields.is_empty() {
            None
        } else {
            Some(self.inner.prepare_text_search(fields, top_k, filter.clone(), text_permit)?)
        };
        let (vector_matches, vector_obs) = if let Some(query) = query {
            let (rows, obs) = self.inner.query_matches_with_observation(query, top_k, filter).await?;
            (rows, Some(obs))
        } else {
            (Vec::new(), None)
        };
        let vectors: Vec<_> = vector_matches
            .into_iter()
            .map(|row| QueryMatch {
                key: row.key,
                locator: EngineRowLocator::from_raw(row.row_id),
                distance_f64: Some(row.distance_f64),
                bm25: BTreeMap::new(),
                fused: None,
            })
            .collect();
        let Some(text_search) = text_search else {
            let obs = vector_obs.map_or(
                QueryExecutionObservation {
                    mode: VectorQueryMode::ExactScan,
                    index_state: VectorQueryIndexState::NotEligible,
                    ann_index_kind: None,
                    index_built: false,
                    index_used: false,
                    fallback_reason: VectorQueryFallbackReason::None,
                    rows_read: 0,
                    text: VectorTextQueryStats::default(),
                },
                |obs| QueryExecutionObservation {
                    mode: if obs.index_used {
                        VectorQueryMode::Ann
                    } else {
                        VectorQueryMode::ExactScan
                    },
                    index_state: obs.index_state,
                    ann_index_kind: obs.ann_index_kind,
                    index_built: obs.index_built,
                    index_used: obs.index_used,
                    fallback_reason: obs.fallback_reason,
                    rows_read: obs.rows_read,
                    text: VectorTextQueryStats::default(),
                },
            );
            return Ok((vectors, obs));
        };
        let (text_matches, text_obs) = text_search.await?;
        let text = VectorTextQueryStats {
            text_rows_scanned: text_obs.text_rows_scanned,
            indexed_fragments: text_obs.indexed_fragments,
            scanned_fragments: text_obs.scanned_fragments,
        };
        let texts = text_matches.into_iter().map(|row| QueryMatch {
            key: row.key,
            locator: EngineRowLocator::from_raw(row.row_id),
            distance_f64: None,
            bm25: row.scores,
            fused: None,
        });
        let Some(vector_obs) = vector_obs else {
            let index_used = text.indexed_fragments > 0;
            return Ok((
                texts.collect(),
                QueryExecutionObservation {
                    mode: VectorQueryMode::FullText,
                    index_state: if index_used {
                        VectorQueryIndexState::QueryUsedIndex
                    } else {
                        VectorQueryIndexState::NotEligible
                    },
                    ann_index_kind: Some(VectorIndexKind::FullText),
                    index_built: index_used,
                    index_used,
                    fallback_reason: VectorQueryFallbackReason::None,
                    rows_read: text_obs.rows_read,
                    text,
                },
            ));
        };

        // Equal weight for the two independent one-based ranks.
        const RRF_K: f64 = 60.0;
        let reciprocal = |position: usize| 1.0 / (RRF_K + (position + 1) as f64);
        let mut merged = BTreeMap::new();
        for (rank, mut row) in vectors.into_iter().enumerate() {
            row.fused = Some(reciprocal(rank));
            merged.insert(row.key.clone(), row);
        }
        for (rank, text) in texts.enumerate() {
            use std::collections::btree_map::Entry;
            match merged.entry(text.key.clone()) {
                Entry::Occupied(mut entry) => {
                    let row = entry.get_mut();
                    row.bm25 = text.bm25;
                    *row.fused.get_or_insert(0.0) += reciprocal(rank);
                }
                Entry::Vacant(entry) => {
                    entry.insert(QueryMatch {
                        fused: Some(reciprocal(rank)),
                        ..text
                    });
                }
            }
        }
        let mut matches: Vec<_> = merged.into_values().collect();
        matches.sort_unstable_by(|a, b| {
            b.fused
                .unwrap_or_default()
                .total_cmp(&a.fused.unwrap_or_default())
                .then_with(|| a.key.cmp(&b.key))
        });
        matches.truncate(top_k.get());
        Ok((
            matches,
            QueryExecutionObservation {
                mode: VectorQueryMode::Hybrid,
                index_state: vector_obs.index_state,
                ann_index_kind: vector_obs.ann_index_kind,
                index_built: vector_obs.index_built,
                index_used: vector_obs.index_used,
                fallback_reason: vector_obs.fallback_reason,
                rows_read: vector_obs.rows_read.saturating_add(text_obs.rows_read),
                text,
            },
        ))
    }

    async fn hydrate_rows(
        &self,
        locators: &[EngineRowLocator],
        projection: VectorProjection,
    ) -> Result<Vec<ProjectedVector>, VectorDatasetError> {
        let row_ids: Vec<u64> = locators.iter().map(|locator| locator.into_raw()).collect();
        self.inner.take_rows(&row_ids, projection).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[serial_test::serial]
    fn inverted_index_activation_requires_write_and_fleet_confirmation() {
        for (write, confirmed, expected) in [
            (None, None, false),
            (Some("true"), None, false),
            (None, Some("true"), false),
            (Some("true"), Some("invalid"), false),
            (Some("true"), Some("true"), true),
        ] {
            temp_env::with_vars(
                [
                    (rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_WRITE, write),
                    (rustfs_config::ENV_S3VECTORS_INVERTED_INDEX_FLEET_CONFIRMED, confirmed),
                ],
                || assert_eq!(inverted_index_activation_enabled(), expected),
            );
        }
    }

    #[test]
    fn engine_row_locator_preserves_transparent_wire_encoding() {
        let locator = EngineRowLocator::from_raw((42_u64 << 32) | 17);
        assert_eq!(locator.into_raw(), (42_u64 << 32) | 17);
        let encoded = serde_json::to_string(&locator).unwrap();
        assert_eq!(encoded, ((42_u64 << 32) | 17).to_string());
        let decoded: EngineRowLocator = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, locator);
    }
}
