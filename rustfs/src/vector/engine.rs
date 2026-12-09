// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Strict engine-neutral boundary for S3 Vectors service and pagination layers.

use std::{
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
    DatasetError as VectorDatasetError, LanceManifestError as VectorManifestError, LanceNumericProofCache as VectorEngineCache,
    LanceOperationContext as VectorOperationContext, ManagedManifestObjects as ManagedVectorObjects,
    ManifestIoLimits as VectorIoLimits, ManifestPrepareRequest as VectorPrepareRequest, ProjectedVector,
    VectorIndexManifestSpec as VectorIndexSpec, VectorProjection, VectorRecord, decode_initialization_payload,
    encode_initialization_payload, plan_initial_manifest, validate_record_keys,
};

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
    pub distance_f64: f64,
}

#[async_trait::async_trait]
pub(crate) trait VectorSnapshotOps: Send + Sync {
    fn distance_metric(&self) -> VectorDistanceMetric;
    fn snapshot_version(&self) -> u64;
    fn snapshot_digest(&self) -> [u8; 32];

    async fn get(&self, keys: &[String], projection: VectorProjection) -> Result<Vec<ProjectedVector>, VectorDatasetError>;

    async fn list_stream(
        &self,
        offset: u64,
        stride: NonZeroU8,
        projection: VectorProjection,
    ) -> Result<BoxStream<'static, Result<Vec<ProjectedVector>, VectorDatasetError>>, VectorDatasetError>;

    async fn query_matches(
        &self,
        query: &[f32],
        top_k: NonZeroUsize,
        filter: Option<ValidatedFilter>,
    ) -> Result<Vec<QueryMatch>, VectorDatasetError>;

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
        let inner =
            super::lance::LanceManifestAdapter::new_guarded(context, name, index, limits)?.with_numeric_proof_cache(cache)?;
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

    async fn get(&self, keys: &[String], projection: VectorProjection) -> Result<Vec<ProjectedVector>, VectorDatasetError> {
        self.inner.get(keys, projection).await
    }

    async fn list_stream(
        &self,
        offset: u64,
        stride: NonZeroU8,
        projection: VectorProjection,
    ) -> Result<BoxStream<'static, Result<Vec<ProjectedVector>, VectorDatasetError>>, VectorDatasetError> {
        self.inner.list_stream(offset, stride, projection).await
    }

    async fn query_matches(
        &self,
        query: &[f32],
        top_k: NonZeroUsize,
        filter: Option<ValidatedFilter>,
    ) -> Result<Vec<QueryMatch>, VectorDatasetError> {
        let matches: Vec<super::lance::QueryMatch> = self.inner.query_matches(query, top_k, filter).await?;
        Ok(matches
            .into_iter()
            .map(|candidate| QueryMatch {
                key: candidate.key,
                locator: EngineRowLocator::from_raw(candidate.row_id),
                distance_f64: candidate.distance_f64,
            })
            .collect())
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
    fn engine_row_locator_preserves_transparent_wire_encoding() {
        let locator = EngineRowLocator::from_raw((42_u64 << 32) | 17);
        assert_eq!(locator.into_raw(), (42_u64 << 32) | 17);
        let encoded = serde_json::to_string(&locator).unwrap();
        assert_eq!(encoded, ((42_u64 << 32) | 17).to_string());
        let decoded: EngineRowLocator = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, locator);
    }
}
