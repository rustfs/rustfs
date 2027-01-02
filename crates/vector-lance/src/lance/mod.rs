// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod commit;
mod dataset;
mod files;
mod filter;
mod initial;
pub mod inverted;
mod list_budget;
mod manifest;
mod object_store;
mod schema;
mod spill;

#[cfg(any(test, feature = "test-support"))]
pub use commit::CommittedManifestInfo;
pub use commit::{
    DatasetSnapshot, LanceManifestAdapter, LanceNumericProofCache, LanceOperationContext, MaintenancePublicationAuthorizer,
    ManifestPrepareRequest,
};
pub use dataset::{
    DatasetError, MeteredVectorBatch, ProjectedVector, QueryMatch, VectorProjection, VectorRecord, VectorSearchObservation,
    validate_record_keys,
};
pub use initial::{decode_initialization_payload, encode_initialization_payload, plan_initial_manifest};
pub use inverted::{
    DeletionFileKind, FieldCorpusBm25Stats, FieldInvertedConfiguration, FragmentBm25Stats, FragmentDeletionState,
    FragmentInvertedHeader, FragmentInvertedIndex, InvertedArtifactRef, InvertedGroundTruthReport, InvertedIndexManifest,
    InvertedPosting, InvertedScoredRow, InvertedTermEntry, RowFieldLength, SnapshotInvertedIndex,
};
pub use list_budget::{
    LIST_VECTORS_DEFAULT_ACQUIRE_TIMEOUT, LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES, LIST_VECTORS_MAX_DECODED_BYTES,
    LIST_VECTORS_MAX_PROCESSED_BYTES, ListVectorsBudgetError, ListVectorsMemoryBudget, ListVectorsPagePermit,
    estimate_decoded_vector_bytes, estimate_list_page_memory_bytes,
};
pub use object_store::ManagedObjectIoSnapshot;
#[cfg(any(test, feature = "test-support"))]
pub use schema::VectorDistanceMetric;
pub use schema::{SearchConfiguration, TextBuild, VectorIndexManifestSpec, VectorIndexMode};
mod text;
pub use inverted::query::{TextQueryObservation, TextQueryPermit};
pub use text::TextMatch;

use std::{
    num::{NonZeroU64, NonZeroUsize},
    ops::Range,
    sync::Arc,
};

use crate::storage_api::vector::ManagedObjectAccess;
use bytes::Bytes;
use uuid::Uuid;

use crate::table_catalog::{CatalogObjectKey, TableCatalogObject, TableCatalogObjectMetadata};

#[derive(Debug, Clone, Copy)]
pub struct ManifestIoLimits {
    pub max_manifest_bytes: NonZeroU64,
    pub max_concurrent_reads: NonZeroUsize,
}

#[async_trait::async_trait]
pub trait ManagedManifestObjects: Send + Sync {
    #[cfg(any(test, feature = "test-support"))]
    fn fault_instance_id(&self) -> Option<Uuid> {
        None
    }

    async fn create_only(
        &self,
        access: &ManagedObjectAccess,
        key: &CatalogObjectKey,
        content: Bytes,
    ) -> Result<TableCatalogObjectMetadata, LanceManifestError>;

    async fn create_multipart(
        &self,
        access: &ManagedObjectAccess,
        key: &CatalogObjectKey,
    ) -> Result<Arc<dyn ManagedDatasetMultipart>, LanceManifestError>;

    async fn get(
        &self,
        access: &ManagedObjectAccess,
        key: &CatalogObjectKey,
        range: Option<Range<u64>>,
        expected_body_revision: Option<Uuid>,
    ) -> Result<TableCatalogObject, LanceManifestError>;

    async fn head(
        &self,
        access: &ManagedObjectAccess,
        key: &CatalogObjectKey,
    ) -> Result<TableCatalogObjectMetadata, LanceManifestError>;
}

/// An upload bound to one authorized object and its operation guard.
///
/// Accepted writes must retain the complete Catalog operation guard until their
/// storage work finishes, including when the caller is cancelled. Completion
/// returns the actual committed identity, and successful completion is retryable.
/// Abort only removes this upload's staging data and preserves a completed object.
#[async_trait::async_trait]
pub trait ManagedDatasetMultipart: Send + Sync {
    async fn put_part(&self, part_number: u16, content: Vec<Bytes>, size: u64) -> Result<(), LanceManifestError>;
    async fn complete(&self, expected_parts: u16) -> Result<TableCatalogObjectMetadata, LanceManifestError>;
    async fn abort(&self) -> Result<(), LanceManifestError>;
}

#[cfg(test)]
mod golden_corpus_tests;
#[cfg(test)]
mod tests;

#[derive(Debug, thiserror::Error)]
pub enum LanceManifestError {
    #[error("corrupt Lance manifest: {reason}")]
    CorruptManifest { reason: &'static str },
    #[error("unsupported Lance format: {reason}")]
    UnsupportedFormat { reason: &'static str },
    #[error("Lance schema mismatch: {reason}")]
    SchemaMismatch { reason: &'static str },
    #[error("Lance resource binding mismatch: {reason}")]
    ResourceMismatch { reason: &'static str },
    #[error("Lance manifest version mismatch: expected {expected}, found {actual}")]
    VersionMismatch { expected: u64, actual: u64 },
    #[error("Lance manifest SHA-256 does not match its reference")]
    DigestMismatch,
    #[error("Lance manifest length mismatch: expected {expected}, found {actual}")]
    LengthMismatch { expected: u64, actual: u64 },
    #[error("Lance manifest length {length} exceeds the read limit {limit}")]
    ReadLimitExceeded { length: u64, limit: u64 },
    #[error("Lance operation {operation} failed")]
    Engine {
        operation: &'static str,
        #[source]
        source: lance_core::Error,
    },
    #[error("Lance memory object operation failed")]
    ObjectStore(#[from] object_store_lance::Error),
    #[error("Lance manifest protobuf decoding failed")]
    Protobuf {
        #[source]
        source: prost::DecodeError,
    },
    #[error("Lance format descriptor JSON is invalid")]
    DescriptorJson(#[from] serde_json::Error),
    #[error("Lance version {version} is not committed")]
    VersionNotCommitted { version: u64 },
    #[error("the expected Catalog head changed before Lance publication")]
    ExpectedHeadConflict,
    #[error(transparent)]
    Budget(#[from] crate::table_catalog::VectorMaintenanceBudgetError),
    #[error("Lance catalog operation failed")]
    Catalog(#[from] crate::table_catalog::TableCatalogStoreError),
    #[error("managed Lance object access was denied")]
    ManagedAccessDenied(#[from] crate::storage_api::vector::BucketIdentityError),
    #[error("Lance object reference mismatch: {reason}")]
    ReferenceMismatch { reason: &'static str },
    #[error("Lance candidate already exists: {key}")]
    CandidateAlreadyExists { key: String },
    #[error("Lance object was not found: {key}")]
    ObjectNotFound { key: String },
    #[error("managed object operation {operation} failed")]
    Storage {
        operation: &'static str,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}

impl LanceManifestError {
    const fn corrupt_manifest(reason: &'static str) -> Self {
        Self::CorruptManifest { reason }
    }

    fn unsupported_format(reason: &'static str) -> Self {
        Self::UnsupportedFormat { reason }
    }

    fn schema_mismatch(reason: &'static str) -> Self {
        Self::SchemaMismatch { reason }
    }

    fn resource_mismatch(reason: &'static str) -> Self {
        Self::ResourceMismatch { reason }
    }

    fn reference_mismatch(reason: &'static str) -> Self {
        Self::ReferenceMismatch { reason }
    }

    fn engine(operation: &'static str, source: lance_core::Error) -> Self {
        Self::Engine { operation, source }
    }
}
