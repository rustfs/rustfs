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

use std::{
    collections::{BTreeMap, VecDeque},
    fmt,
    num::{NonZeroU8, NonZeroU64},
    sync::{Arc, Mutex, OnceLock},
};

use crate::storage_api::vector::ManagedObjectAccess;
use async_trait::async_trait;
use futures::{
    FutureExt as _, StreamExt,
    future::BoxFuture,
    stream::{self, BoxStream},
};
use lance::{
    Dataset,
    dataset::builder::DatasetBuilder,
    session::{CacheSpec, Session},
};
use lance_core::cache::{CacheBackend, QuickCacheBackend, QuickCacheShardPolicy};
use lance_io::object_store::{ObjectStore, ObjectStoreRegistry};
#[cfg(any(test, feature = "test-support"))]
use lance_table::io::commit::write_manifest_file_to_path;
use lance_table::{
    format::{IndexMetadata, Manifest, Transaction},
    io::commit::{CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter, PredecessorIdentity},
};
use object_store_lance::{ObjectStore as ObjectStoreTrait, path::Path};
use prost::Message;
use sha2::{Digest, Sha256};

use crate::table_catalog::{
    CatalogCommitParts, CatalogEntryUpdates, CatalogExpectedHead, CatalogFormat, CatalogFormatDescriptor, CatalogHead,
    CatalogMetadataRef, CatalogName, CatalogObjectKey, CatalogResourceIdentity, CatalogRetirementValidation, Namespace,
    ObjectTableCatalogStore, PreparedCatalogCommit, TableCatalogObjectBackend, TableCatalogStore, TableCatalogStoreError,
    VectorCatalogOperationGuard, VectorIndexDefinitionV1,
};

#[cfg(any(test, feature = "test-support"))]
use super::manifest::{empty_manifest, manifest_metadata};
use super::{
    LanceManifestError, ManagedManifestObjects, ManifestIoLimits, VectorIndexManifestSpec,
    dataset::{self, DatasetError, ProjectedVector, VectorProjection, VectorRecord},
    manifest::{LanceManifestDescriptorV1, ValidatedLanceManifest, encode_manifest},
    object_store::{ManagedObjectStore, ManagedStoreProvider},
    schema,
    spill::EncryptedSpillStore,
};

pub struct ManifestPrepareRequest {
    pub parts: CatalogCommitParts,
    pub index: VectorIndexManifestSpec,
}

#[derive(Debug, Clone)]
pub struct CommittedManifestInfo {
    pub reference: CatalogMetadataRef,
    pub manifest_version: u64,
    pub index: VectorIndexManifestSpec,
}

pub struct LanceManifestAdapter<B: TableCatalogObjectBackend> {
    inner: Arc<AdapterState<B>>,
}

#[derive(Default)]
struct WriteMetadata {
    numeric_eligible: Option<bool>,
    search: Option<super::SearchConfiguration>,
}

struct AdapterState<B: TableCatalogObjectBackend> {
    catalog: Arc<ObjectTableCatalogStore<B>>,
    objects: Arc<ManagedObjectStore>,
    resource: CatalogResourceIdentity,
    namespace: Namespace,
    name: CatalogName,
    index: VectorIndexManifestSpec,
    limits: ManifestIoLimits,
    session: Arc<Session>,
    uri: String,
    guard: Option<Arc<VectorCatalogOperationGuard>>,
    definition: Option<VectorIndexDefinitionV1>,
    numeric_proofs: Arc<LanceNumericProofCache>,
    inverted_index_activation: bool,
    maintenance_publication: Option<Arc<dyn MaintenancePublicationAuthorizer>>,
    #[cfg(test)]
    ann_completions: std::sync::atomic::AtomicUsize,
}

/// Application-owned admission for each maintenance Catalog publication.
#[async_trait]
pub trait MaintenancePublicationAuthorizer: Send + Sync {
    /// Recheck the bound resource and current write authority while retaining the original owners.
    async fn authorize(
        &self,
        resource: &CatalogResourceIdentity,
        candidate: &CatalogMetadataRef,
    ) -> Result<(), LanceManifestError>;
}

pub struct LanceOperationContext<B: TableCatalogObjectBackend> {
    pub catalog: Arc<ObjectTableCatalogStore<B>>,
    pub objects: Arc<dyn ManagedManifestObjects>,
    pub access: ManagedObjectAccess,
    pub guard: Arc<VectorCatalogOperationGuard>,
    pub definition: VectorIndexDefinitionV1,
}

const SHARED_INDEX_CACHE_BYTES: usize = 64 * 1024 * 1024;
const SHARED_METADATA_CACHE_BYTES: usize = 16 * 1024 * 1024;
const NUMERIC_PROOF_CACHE_CAPACITY: usize = 1024;
const VALIDATED_SNAPSHOT_CACHE_CAPACITY: usize = 1024;
// Reserve room for the deque's maximum backing allocation even after entries have been evicted.
const VALIDATED_SNAPSHOT_BINDING_BYTES: usize =
    16 * 1024 * 1024 - VALIDATED_SNAPSHOT_CACHE_CAPACITY * size_of::<CachedValidatedSnapshot>();

type SharedSessionCaches = (Arc<dyn CacheBackend>, Arc<dyn CacheBackend>);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ValidatedSnapshotCacheKey {
    owner: uuid::Uuid,
    descriptor_sha256: [u8; 32],
}

struct CachedSnapshotObject {
    key: Box<str>,
    metadata: crate::table_catalog::TableCatalogObjectMetadata,
}

// The Catalog descriptor binds the resource, schema, encryption and exact manifest identity.
// Once validated, only the data-object bindings are needed to reopen the snapshot.
struct CachedValidatedSnapshot {
    key: ValidatedSnapshotCacheKey,
    objects: Arc<[CachedSnapshotObject]>,
    bytes: usize,
}

impl CachedValidatedSnapshot {
    fn try_build(
        key: ValidatedSnapshotCacheKey,
        objects: impl ExactSizeIterator<Item = Result<CachedSnapshotObject, LanceManifestError>>,
        budget: usize,
    ) -> Result<Option<Self>, LanceManifestError> {
        // The slice allocation contains the Arc counters and the inline portion of every object.
        let mut bytes = (2 * size_of::<usize>()).saturating_add(objects.len().saturating_mul(size_of::<CachedSnapshotObject>()));
        if bytes > budget {
            return Ok(None);
        }
        let mut bindings = Vec::with_capacity(objects.len());
        for object in objects {
            let object = object?;
            bytes = bytes
                .saturating_add(object.key.len())
                .saturating_add(object.metadata.etag.as_ref().map_or(0, String::capacity));
            if bytes > budget {
                return Ok(None);
            }
            bindings.push(object);
        }
        Ok(Some(Self {
            key,
            objects: bindings.into(),
            bytes,
        }))
    }
}

#[derive(Default)]
struct ValidatedSnapshotCache {
    entries: VecDeque<CachedValidatedSnapshot>,
    bytes: usize,
}

// Embedded servers have separate storage owners and share the same process memory budget.
static VALIDATED_SNAPSHOTS: std::sync::LazyLock<parking_lot::Mutex<ValidatedSnapshotCache>> =
    std::sync::LazyLock::new(Default::default);

impl ValidatedSnapshotCache {
    fn get(&mut self, key: ValidatedSnapshotCacheKey) -> Option<Arc<[CachedSnapshotObject]>> {
        let position = self.entries.iter().position(|entry| entry.key == key)?;
        let entry = self.entries.remove(position)?;
        let objects = entry.objects.clone();
        self.entries.push_back(entry);
        Some(objects)
    }

    fn insert(&mut self, entry: CachedValidatedSnapshot, budget: usize) {
        if entry.bytes > budget {
            return;
        }
        if let Some(position) = self.entries.iter().position(|existing| existing.key == entry.key)
            && let Some(previous) = self.entries.remove(position)
        {
            self.bytes -= previous.bytes;
        }
        while (self.bytes > budget - entry.bytes || self.entries.len() >= VALIDATED_SNAPSHOT_CACHE_CAPACITY)
            && let Some(oldest) = self.entries.pop_front()
        {
            self.bytes -= oldest.bytes;
        }
        self.bytes += entry.bytes;
        self.entries.push_back(entry);
    }

    fn remove_owner(&mut self, owner: uuid::Uuid) {
        self.entries.retain(|entry| {
            if entry.key.owner == owner {
                self.bytes -= entry.bytes;
                return false;
            }
            true
        });
    }
}

#[derive(Default)]
pub struct LanceNumericProofCache {
    entries: Mutex<VecDeque<([u8; 32], Option<usize>)>>,
    base_index_proofs: Mutex<VecDeque<([u8; 32], usize)>>,
    snapshot_owner: OnceLock<uuid::Uuid>,
    session_caches: std::sync::OnceLock<SharedSessionCaches>,
    spill_store: std::sync::OnceLock<Arc<EncryptedSpillStore>>,
    list_vectors_budget: std::sync::OnceLock<Arc<super::ListVectorsMemoryBudget>>,
    text_query_budget: OnceLock<Arc<tokio::sync::Semaphore>>,
}

impl Drop for LanceNumericProofCache {
    fn drop(&mut self) {
        if let Some(owner) = self.snapshot_owner.get() {
            VALIDATED_SNAPSHOTS.lock().remove_owner(*owner);
        }
    }
}

impl LanceNumericProofCache {
    /// Reserve text query capacity before binding an index or acquiring its read guards.
    ///
    /// # Errors
    /// Returns `DatasetError::TextQuerySaturated` if capacity remains unavailable
    /// until the admission deadline. Cancelling the wait releases queued capacity.
    pub async fn acquire_text_query_upfront(&self) -> Result<super::TextQueryPermit, DatasetError> {
        let budget = self.text_query_budget.get_or_init(super::inverted::query::new_budget);
        super::TextQueryPermit::acquire(budget).await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn saturate_text_query_budget_for_test(&self) -> tokio::sync::OwnedSemaphorePermit {
        let budget = self.text_query_budget.get_or_init(super::inverted::query::new_budget);
        budget
            .clone()
            .try_acquire_many_owned(u32::try_from(budget.available_permits()).expect("bounded query capacity"))
            .expect("idle query budget")
    }

    pub fn list_vectors_budget(&self) -> Arc<super::ListVectorsMemoryBudget> {
        Arc::clone(
            self.list_vectors_budget
                .get_or_init(|| Arc::new(super::ListVectorsMemoryBudget::default())),
        )
    }

    fn get_entry(&self, key: &[u8; 32]) -> Result<Option<Option<usize>>, LanceManifestError> {
        let mut cache = self.entries.lock().map_err(|_| LanceManifestError::ReferenceMismatch {
            reason: "numeric proof cache is unavailable",
        })?;
        if let Some(pos) = cache.iter().position(|(k, _)| k == key)
            && let Some(item) = cache.remove(pos)
        {
            let value = item.1;
            cache.push_back(item);
            return Ok(Some(value));
        }
        Ok(None)
    }

    fn put_entry(&self, key: [u8; 32], value: Option<usize>) -> Result<(), LanceManifestError> {
        let mut cache = self.entries.lock().map_err(|_| LanceManifestError::ReferenceMismatch {
            reason: "numeric proof cache is unavailable",
        })?;
        if let Some(pos) = cache.iter().position(|(k, _)| k == &key) {
            cache.remove(pos);
        } else if cache.len() >= NUMERIC_PROOF_CACHE_CAPACITY {
            cache.pop_front();
        }
        cache.push_back((key, value));
        Ok(())
    }

    fn get_base_partitions(&self, key: &[u8; 32]) -> Result<Option<usize>, LanceManifestError> {
        let mut cache = self
            .base_index_proofs
            .lock()
            .map_err(|_| LanceManifestError::ReferenceMismatch {
                reason: "numeric proof cache is unavailable",
            })?;
        if let Some(pos) = cache.iter().position(|(k, _)| k == key)
            && let Some(item) = cache.remove(pos)
        {
            let partitions = item.1;
            cache.push_back(item);
            return Ok(Some(partitions));
        }
        Ok(None)
    }

    fn put_base_partitions(&self, key: [u8; 32], partitions: usize) -> Result<(), LanceManifestError> {
        let mut cache = self
            .base_index_proofs
            .lock()
            .map_err(|_| LanceManifestError::ReferenceMismatch {
                reason: "numeric proof cache is unavailable",
            })?;
        if let Some(pos) = cache.iter().position(|(k, _)| k == &key) {
            cache.remove(pos);
        } else if cache.len() >= NUMERIC_PROOF_CACHE_CAPACITY {
            cache.pop_front();
        }
        cache.push_back((key, partitions));
        Ok(())
    }

    fn session_caches(&self) -> &SharedSessionCaches {
        self.session_caches.get_or_init(|| {
            (
                Arc::new(QuickCacheBackend::with_shard_policy(
                    SHARED_INDEX_CACHE_BYTES,
                    QuickCacheShardPolicy::Single,
                )),
                Arc::new(QuickCacheBackend::with_shard_policy(
                    SHARED_METADATA_CACHE_BYTES,
                    QuickCacheShardPolicy::Recommended,
                )),
            )
        })
    }

    fn store_registry(objects: &Arc<ManagedObjectStore>, index: &VectorIndexManifestSpec) -> Arc<ObjectStoreRegistry> {
        let registry = Arc::new(ObjectStoreRegistry::empty());
        registry.insert(
            "rustfs-vector",
            Arc::new(ManagedStoreProvider {
                store: objects.clone(),
                encryption_descriptor_sha256: index.encryption_descriptor_sha256.to_hex(),
            }),
        );
        registry
    }

    fn spill_store(&self) -> Arc<EncryptedSpillStore> {
        self.spill_store
            .get_or_init(|| Arc::new(EncryptedSpillStore::default()))
            .clone()
    }

    fn isolated_session(&self, objects: &Arc<ManagedObjectStore>, index: &VectorIndexManifestSpec) -> Arc<Session> {
        Arc::new(Session::new(0, 0, Self::store_registry(objects, index)).with_spill_store(self.spill_store()))
    }

    fn build_session(&self, objects: &Arc<ManagedObjectStore>, index: &VectorIndexManifestSpec) -> Session {
        let (index_cache, metadata_cache) = self.session_caches();
        Session::with_cache_backends(
            CacheSpec::Backend(index_cache.clone()),
            CacheSpec::Backend(metadata_cache.clone()),
            Self::store_registry(objects, index),
        )
        .with_spill_store(self.spill_store())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn has_initialized_session_caches(&self) -> bool {
        self.session_caches.get().is_some()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn session_cache_entry_counts(&self) -> (usize, usize) {
        let Some((index_cache, metadata_cache)) = self.session_caches.get() else {
            return (0, 0);
        };
        (index_cache.num_entries().await, metadata_cache.num_entries().await)
    }

    #[cfg(test)]
    pub(super) fn spill_store_for_test(&self) -> Arc<EncryptedSpillStore> {
        self.spill_store()
    }

    #[cfg(test)]
    pub(super) fn build_session_for_test(&self, objects: &Arc<ManagedObjectStore>, index: &VectorIndexManifestSpec) -> Session {
        self.build_session(objects, index)
    }
}

impl<B: TableCatalogObjectBackend> LanceManifestAdapter<B> {
    /// Permit the first inverted manifest only after the entire fleet supports it.
    /// Existing inverted manifests always keep their coverage and version history.
    ///
    /// # Errors
    /// Returns an error if the adapter is already shared.
    pub fn with_inverted_index_activation(mut self, enabled: bool) -> Result<Self, LanceManifestError> {
        let state = Arc::get_mut(&mut self.inner).ok_or(LanceManifestError::ResourceMismatch {
            reason: "inverted index activation must be bound before sharing the adapter",
        })?;
        state.inverted_index_activation = enabled;
        Ok(self)
    }

    pub fn with_maintenance_control(
        self,
        control: crate::table_catalog::VectorMaintenanceControl,
    ) -> Result<Self, LanceManifestError> {
        self.inner.objects.set_maintenance_control(control)?;
        Ok(self)
    }

    pub fn with_maintenance_publication_authorizer(
        mut self,
        authorizer: Arc<dyn MaintenancePublicationAuthorizer>,
    ) -> Result<Self, LanceManifestError> {
        let state = Arc::get_mut(&mut self.inner).ok_or(LanceManifestError::ResourceMismatch {
            reason: "publication admission must be bound before sharing the adapter",
        })?;
        if state.maintenance_publication.is_some() {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "maintenance publication admission is already bound",
            });
        }
        state.maintenance_publication = Some(authorizer);
        Ok(self)
    }

    pub fn with_numeric_proof_cache(mut self, cache: Arc<LanceNumericProofCache>) -> Result<Self, LanceManifestError> {
        let inner = Arc::get_mut(&mut self.inner).ok_or(LanceManifestError::ResourceMismatch {
            reason: "numeric cache must be bound before sharing the adapter",
        })?;
        inner.session = Arc::new(cache.build_session(&inner.objects, &inner.index));
        inner.numeric_proofs = cache;
        Ok(self)
    }

    pub fn new_guarded(
        context: LanceOperationContext<B>,
        name: CatalogName,
        index: VectorIndexManifestSpec,
        limits: ManifestIoLimits,
    ) -> Result<Self, LanceManifestError> {
        let LanceOperationContext {
            catalog,
            objects,
            access,
            guard,
            definition,
        } = context;
        definition.validate()?;
        if definition.effective_encryption.descriptor_sha256()? != index.encryption_descriptor_sha256 {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "Index encryption differs from the manifest binding",
            });
        }
        guard.check_held()?;
        let mut adapter = Self::build(catalog, objects, access, name, index, limits)?;
        let state = Arc::get_mut(&mut adapter.inner).ok_or(LanceManifestError::ResourceMismatch {
            reason: "new Dataset adapter already has an owner",
        })?;
        if guard.resource_identity() != &state.resource || guard.namespace() != &state.namespace || guard.name() != &state.name {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "Dataset guard identifies another resource",
            });
        }
        state.guard = Some(guard);
        state.definition = Some(definition);
        Ok(adapter)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn new(
        catalog: Arc<ObjectTableCatalogStore<B>>,
        objects: Arc<dyn ManagedManifestObjects>,
        access: ManagedObjectAccess,
        name: CatalogName,
        index: VectorIndexManifestSpec,
        limits: ManifestIoLimits,
    ) -> Result<Self, LanceManifestError> {
        Self::build(catalog, objects, access, name, index, limits)
    }

    fn build(
        catalog: Arc<ObjectTableCatalogStore<B>>,
        objects: Arc<dyn ManagedManifestObjects>,
        access: ManagedObjectAccess,
        name: CatalogName,
        index: VectorIndexManifestSpec,
        limits: ManifestIoLimits,
    ) -> Result<Self, LanceManifestError> {
        index.validate()?;
        let resource =
            CatalogResourceIdentity::try_new(access.bucket().clone(), access.table_id().clone(), CatalogFormat::Lance)?;
        if access.allowed_prefix() != resource.dataset_prefix() {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "managed scope must identify exactly one Dataset prefix",
            });
        }
        let objects = Arc::new(ManagedObjectStore::new(objects, access, limits));
        let numeric_proofs = Arc::new(LanceNumericProofCache::default());
        let session = numeric_proofs.isolated_session(&objects, &index);
        let uri = Self::dataset_uri(&resource, &index);
        let namespace = Namespace::parse("indexes").map_err(|source| LanceManifestError::Storage {
            operation: "construct Vector namespace",
            source: Box::new(source),
        })?;
        Ok(Self {
            inner: Arc::new(AdapterState {
                catalog,
                objects,
                resource,
                namespace,
                name,
                index,
                limits,
                session,
                uri,
                guard: None,
                definition: None,
                numeric_proofs,
                inverted_index_activation: false,
                maintenance_publication: None,
                #[cfg(test)]
                ann_completions: std::sync::atomic::AtomicUsize::new(0),
            }),
        })
    }

    pub(super) fn dataset_uri(resource: &CatalogResourceIdentity, index: &VectorIndexManifestSpec) -> String {
        format!(
            "rustfs-vector://{}/{}?incarnation={}&encryption={}",
            resource.storage_bucket_id(),
            resource.dataset_prefix().trim_end_matches('/'),
            resource.incarnation(),
            index.encryption_descriptor_sha256.to_hex(),
        )
    }

    /// Check the versioned descriptor for required background work. Opening the
    /// dataset additionally verifies resource ownership and the exact manifest.
    ///
    /// # Errors
    /// Returns an error for an invalid descriptor or checkpoint.
    pub fn text_build_checkpoint(descriptor: &CatalogFormatDescriptor) -> Result<Option<(uuid::Uuid, u64)>, LanceManifestError> {
        LanceManifestDescriptorV1::text_build_checkpoint(descriptor)
    }

    pub fn index_from_catalog(
        entry: &crate::table_catalog::VectorCatalogEntry,
    ) -> Result<VectorIndexManifestSpec, LanceManifestError> {
        LanceManifestDescriptorV1::index_from_catalog(entry.head(), entry.definition())
    }

    pub fn prepare_initial_manifest<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: ManifestPrepareRequest,
        plan: &'a super::initial::InitialManifestPlan,
        reserved: &'a CatalogMetadataRef,
    ) -> BoxFuture<'a, Result<PreparedCatalogCommit, LanceManifestError>> {
        Box::pin(async move {
            self.inner.check_access(access)?;
            self.inner.check_request(&request)?;
            plan.verify_reserved_reference(reserved)?;
            if request.parts.expected_head.generation().get() != 0
                || request.parts.expected_head.metadata().is_some()
                || request.parts.expected_head.format_descriptor().is_some()
                || request.parts.operation != "vector-create"
                || request.parts.idempotency_key.is_some()
                || request.parts.writer.is_some()
            {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "initial publication requires the reserved generation-zero request",
                });
            }
            super::manifest::validate_manifest_path(&self.inner.resource, reserved, 1, Some(request.parts.commit_id.as_str()))?;
            let reference = self
                .inner
                .objects
                .prepare_candidate(reserved.object_key(), plan.bytes.clone())
                .await?;
            if reference.object_key() != reserved.object_key()
                || reference.content_length() != reserved.content_length()
                || reference.content_sha256() != reserved.content_sha256()
            {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "initial candidate differs from the reserved content",
                });
            }
            let object = self.inner.objects.read_exact(&reference).await?;
            let mut validated = ValidatedLanceManifest::read_bound(
                object.into_bytes(),
                &reference,
                &self.inner.resource,
                &request.index,
                1,
                self.inner.limits.max_manifest_bytes.get(),
            )
            .await?;
            let proof = self
                .inner
                .validate_candidate_dataset_files(&mut validated, &reference, None, &request.index.search, Some(true), None)
                .await?;
            let prepared = validated.into_prepared(request.parts, &request.index, reference)?;
            Ok(if let Some(proof) = proof {
                prepared.with_retirement_validation(proof)?
            } else {
                prepared
            })
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn prepare_empty_index(
        &self,
        access: &ManagedObjectAccess,
        request: ManifestPrepareRequest,
    ) -> Result<PreparedCatalogCommit, LanceManifestError> {
        self.inner.check_access(access)?;
        self.inner.check_request(&request)?;
        let version = self.inner.successor_version(&request)?;
        let mut manifest = empty_manifest(
            request.index.dimension,
            version,
            manifest_metadata(&request.parts.resource_identity, &request.index)?,
        )?;
        self.inner
            .prepare_manifest(
                &request,
                &mut manifest,
                None,
                None,
                &WriteMetadata {
                    numeric_eligible: Some(true),
                    search: None,
                },
                write_manifest_file_to_path,
            )
            .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn commit_empty_index(
        &self,
        access: &ManagedObjectAccess,
        request: ManifestPrepareRequest,
    ) -> Result<CommittedManifestInfo, LanceManifestError> {
        self.inner.check_access(access)?;
        self.inner.check_request(&request)?;
        let version = self.inner.successor_version(&request)?;
        let mut manifest = empty_manifest(
            request.index.dimension,
            version,
            manifest_metadata(&request.parts.resource_identity, &request.index)?,
        )?;
        let handler = self.handler(Some(request));
        let location = handler
            .commit(
                &mut manifest,
                None,
                &self.inner.base_path(),
                &ObjectStore::memory(),
                write_manifest_file_to_path,
                ManifestNamingScheme::V1,
                None,
            )
            .await
            .map_err(from_commit_error)?;
        self.load_committed_version(
            access,
            &self.inner.resource,
            NonZeroU64::new(location.version).ok_or(LanceManifestError::VersionMismatch {
                expected: version,
                actual: location.version,
            })?,
        )
        .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn load_current(
        &self,
        access: &ManagedObjectAccess,
        resource: &CatalogResourceIdentity,
    ) -> Result<CommittedManifestInfo, LanceManifestError> {
        self.inner.check_resource(access, resource)?;
        let head = self.inner.head().await?;
        let descriptor = self.inner.descriptor(head.format_descriptor())?;
        self.load_selected(head.metadata(), head.format_descriptor(), descriptor.manifest_version())
            .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn load_committed_version(
        &self,
        access: &ManagedObjectAccess,
        resource: &CatalogResourceIdentity,
        version: NonZeroU64,
    ) -> Result<CommittedManifestInfo, LanceManifestError> {
        self.inner.check_resource(access, resource)?;
        let (reference, descriptor) = self.inner.committed_version(version.get()).await?;
        self.load_selected(&reference, &descriptor, version.get()).await
    }

    fn open_selected<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
        version: u64,
        computation_base: Option<CatalogExpectedHead>,
    ) -> BoxFuture<'a, Result<DatasetSnapshot<B>, LanceManifestError>> {
        async move {
            let decoded = self.inner.descriptor(descriptor)?;
            self.inner.validate_reference(reference, descriptor).await?;
            self.load_dataset_snapshot(
                reference,
                descriptor,
                version,
                computation_base,
                decoded.numeric_eligible,
                decoded.ann_partitions,
            )
            .await
        }
        .boxed()
    }

    fn open_selected_cached<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
        version: u64,
    ) -> BoxFuture<'a, Result<DatasetSnapshot<B>, LanceManifestError>> {
        async move {
            let decoded = self.inner.descriptor(descriptor)?;
            self.inner.validate_reference_cached(reference, descriptor, &decoded).await?;
            self.load_dataset_snapshot(reference, descriptor, version, None, decoded.numeric_eligible, decoded.ann_partitions)
                .await
        }
        .boxed()
    }

    fn load_dataset_snapshot<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
        version: u64,
        computation_base: Option<CatalogExpectedHead>,
        descriptor_numeric_eligible: Option<bool>,
        descriptor_ann_partitions: Option<u32>,
    ) -> BoxFuture<'a, Result<DatasetSnapshot<B>, LanceManifestError>> {
        Box::pin(async move {
            let mut handler = self.handler(None);
            handler.selected = Some((reference.clone(), descriptor.clone()));
            handler.computation_base = computation_base;
            let handler = Arc::new(handler);
            let dataset = DatasetBuilder::from_uri(&self.inner.uri)
                .with_session(self.inner.session.clone())
                .with_commit_handler(handler)
                .with_version(version)
                .load()
                .await
                .map_err(|source| LanceManifestError::engine("load committed Dataset", source))?;
            if dataset.version().version != version {
                return Err(LanceManifestError::VersionMismatch {
                    expected: version,
                    actual: dataset.version().version,
                });
            }
            let location = dataset.manifest_location();
            let expected_identity = self.inner.identity(reference, version)?;
            if location.path.as_ref() != reference.object_key().as_str()
                || location.identity.as_deref() != Some(expected_identity.as_str())
            {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "loaded Dataset differs from the exact selected Catalog reference",
                });
            }
            let index = self.inner.descriptor(descriptor)?.index_for_version(&self.inner.index);
            schema::validate_schema(dataset.schema(), index.dimension, Some(&index.search))?;
            Ok(DatasetSnapshot {
                dataset: Arc::new(dataset),
                owner: self.inner.clone(),
                info: CommittedManifestInfo {
                    reference: reference.clone(),
                    manifest_version: version,
                    index,
                },
                descriptor_numeric_eligible,
                descriptor_ann_partitions,
            })
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    async fn load_selected(
        &self,
        reference: &CatalogMetadataRef,
        descriptor: &CatalogFormatDescriptor,
        version: u64,
    ) -> Result<CommittedManifestInfo, LanceManifestError> {
        Ok(self.open_selected(reference, descriptor, version, None).await?.info)
    }

    pub fn open_catalog_entry<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        entry: &'a crate::table_catalog::VectorCatalogEntry,
    ) -> BoxFuture<'a, Result<DatasetSnapshot<B>, LanceManifestError>> {
        async move {
            self.inner.check_resource(access, entry.head().resource_identity())?;
            if self.inner.definition.as_ref() != Some(entry.definition()) {
                return Err(LanceManifestError::ResourceMismatch {
                    reason: "selected Catalog entry has another Index definition",
                });
            }
            let version = self.inner.descriptor(entry.head().format_descriptor())?.manifest_version();
            self.open_selected_cached(entry.head().metadata(), entry.head().format_descriptor(), version)
                .await
        }
        .boxed()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn open_current(
        &self,
        access: &ManagedObjectAccess,
        resource: &CatalogResourceIdentity,
    ) -> Result<DatasetSnapshot<B>, LanceManifestError> {
        self.inner.check_resource(access, resource)?;
        let head = self.inner.head().await?;
        let version = self.inner.descriptor(head.format_descriptor())?.manifest_version();
        self.open_selected(head.metadata(), head.format_descriptor(), version, None)
            .await
    }

    pub fn open_committed_version<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        resource: &'a CatalogResourceIdentity,
        version: NonZeroU64,
    ) -> BoxFuture<'a, Result<DatasetSnapshot<B>, LanceManifestError>> {
        async move {
            self.inner.check_resource(access, resource)?;
            let (reference, descriptor) = self.inner.committed_version(version.get()).await?;
            self.open_selected(&reference, &descriptor, version.get(), None).await
        }
        .boxed()
    }

    pub(super) async fn write_base(
        &self,
        access: &ManagedObjectAccess,
        request: &ManifestPrepareRequest,
    ) -> Result<DatasetSnapshot<B>, LanceManifestError> {
        self.open_write_base(access, request, Some(request.parts.expected_head.clone()))
            .await?
            .ok_or(LanceManifestError::ExpectedHeadConflict)
    }

    #[cfg(test)]
    pub(super) async fn maintenance_base(
        &self,
        access: &ManagedObjectAccess,
        request: &ManifestPrepareRequest,
    ) -> Result<DatasetSnapshot<B>, LanceManifestError> {
        self.open_write_base(access, request, None)
            .await?
            .ok_or(LanceManifestError::ExpectedHeadConflict)
    }

    pub(super) fn open_write_base<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: &'a ManifestPrepareRequest,
        computation_base: Option<CatalogExpectedHead>,
    ) -> BoxFuture<'a, Result<Option<DatasetSnapshot<B>>, LanceManifestError>> {
        Box::pin(async move {
            self.inner.check_access(access)?;
            self.inner.check_request(request)?;
            let current = self.inner.head().await?;
            if computation_base.is_none()
                && request.parts.operation == "reserve-fragments"
                && SupersededReservation::input_advanced(&current, &request.parts.expected_head)
            {
                return Ok(None);
            }
            if current.expected_head() != request.parts.expected_head {
                return Err(LanceManifestError::ExpectedHeadConflict);
            }
            let reference = request
                .parts
                .expected_head
                .metadata()
                .ok_or(LanceManifestError::ReferenceMismatch {
                    reason: "Dataset writes require an existing Catalog manifest",
                })?;
            let descriptor = request
                .parts
                .expected_head
                .format_descriptor()
                .ok_or(LanceManifestError::ReferenceMismatch {
                    reason: "Dataset writes require an existing Catalog descriptor",
                })?;
            let version = LanceManifestDescriptorV1::decode(descriptor, &self.inner.resource, &request.index)?.manifest_version();
            self.open_selected(reference, descriptor, version, computation_base)
                .await
                .map(Some)
        })
    }

    /// Commit the complete target field set against the selected Catalog head.
    /// Existing rows remain readable while the versioned checkpoint is present.
    ///
    /// # Errors
    /// Invalid changes and stale heads fail before publication. On an uncertain
    /// commit outcome, re-read the head before retrying the update.
    pub fn update_metadata_configuration<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: ManifestPrepareRequest,
        fields: BTreeMap<String, Option<String>>,
    ) -> BoxFuture<'a, Result<super::SearchConfiguration, DatasetError>> {
        Box::pin(async move {
            let snapshot = self.write_base(access, &request).await?;
            if snapshot.dataset.schema().field(schema::TEXT_TERMS_COLUMN).is_none() {
                return Err(DatasetError::TextSearchRequiresNewIndex);
            }
            let id =
                uuid::Uuid::parse_str(request.parts.commit_id.as_str()).map_err(|_| LanceManifestError::ReferenceMismatch {
                    reason: "invalid configuration change identity",
                })?;
            let had_active_build = self.inner.index.search.build.is_some();
            let search = self.inner.index.search.updated(fields, id, snapshot.dataset.manifest())?;
            self.commit_search(snapshot.dataset, request, search.clone()).await?;
            if !had_active_build && search.build.is_some() {
                crate::table_catalog::record_vector_index_threshold_reached(crate::table_catalog::VectorIndexKind::FullText);
            }
            Ok(search)
        })
    }

    async fn commit_search(
        &self,
        dataset: Arc<Dataset>,
        request: ManifestPrepareRequest,
        search: super::SearchConfiguration,
    ) -> Result<Arc<CatalogCommitHandler<B>>, DatasetError> {
        let index = VectorIndexManifestSpec {
            search,
            ..request.index.clone()
        };
        let metadata = super::manifest::manifest_metadata(&self.inner.resource, &index)?;
        let mut handler = self.handler(Some(request));
        handler.write_metadata.search = Some(index.search);
        let handler = Arc::new(handler);
        dataset::commit_search(dataset, metadata, handler.clone()).await?;
        Ok(handler)
    }

    pub(super) fn build_text_batch<'a>(
        &'a self,
        snapshot: DatasetSnapshot<B>,
        request: ManifestPrepareRequest,
    ) -> BoxFuture<'a, Result<Arc<CatalogCommitHandler<B>>, DatasetError>> {
        Box::pin(async move {
            let search = &snapshot.info.index.search;
            let build = search.build.as_ref().ok_or(LanceManifestError::ExpectedHeadConflict)?;
            if let Some(control) = self.inner.objects.maintenance_control() {
                control.record_index_build_eligibility(
                    crate::table_catalog::VectorIndexKind::FullText,
                    crate::table_catalog::VectorIndexBuildEligibility::Eligible,
                );
            }
            // The scan and encoded chunks are temporary. Reserve the retained
            // Arrow batch separately until the merge and publication finish.
            let memory = self.inner.objects.budget_memory(64 * 1024 * 1024)?;
            let batch = dataset::text_build_batch(
                &snapshot.dataset,
                build.max_fragment_id,
                &snapshot.info.index,
                tokio::time::Instant::now() + std::time::Duration::from_secs(1),
                || self.inner.objects.check_admission(),
            )
            .await?;
            self.inner.objects.check_admission()?;
            let Some(batch) = batch else {
                drop(memory);
                return self.commit_search(snapshot.dataset, request, search.after_batch(true)?).await;
            };
            let mut handler = self.handler(Some(request));
            handler.write_metadata.search = Some(search.after_batch(false)?);
            let _batch = self.inner.objects.budget_batch(batch.get_array_memory_size() as u64)?;
            drop(memory);
            let handler = Arc::new(handler);
            dataset::put(snapshot.dataset, batch, handler.clone()).await?;
            Ok(handler)
        })
    }

    pub fn put_vectors<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: ManifestPrepareRequest,
        records: &'a [VectorRecord],
    ) -> BoxFuture<'a, Result<DatasetSnapshot<B>, DatasetError>> {
        Box::pin(async move {
            self.inner.check_access(access)?;
            let batch = dataset::record_batch(records, &self.inner.index)?;
            let snapshot = self.write_base(access, &request).await?;
            let prev_rows = u64::try_from(snapshot.dataset.count_rows(None).await?).unwrap_or(0);
            #[cfg(any(test, feature = "test-support"))]
            if let Some(probe) = crate::fault_test::hit(
                self.inner.objects.fault_instance_id(),
                &self.inner.resource,
                crate::fault_test::FaultPoint::PutBaseOpened,
            ) {
                let keys = records.iter().map(|record| record.key.clone()).collect::<Vec<_>>();
                let present = match snapshot
                    .get(
                        &keys,
                        VectorProjection {
                            data: false,
                            metadata: false,
                        },
                    )
                    .await
                {
                    Ok(present) => present,
                    Err(error) => {
                        probe.observation_failed();
                        return Err(error);
                    }
                };
                let mut observation =
                    crate::fault_test::FaultObservation::new(&request.parts.expected_head, snapshot.info.manifest_version);
                observation.selected_keys = keys;
                observation.present_keys = present.into_iter().map(|row| row.key).collect();
                probe.pause(observation).await;
            }
            let batch_eligible = records
                .iter()
                .all(|record| dataset::numeric_vector_eligible(&record.data, self.inner.index.distance_metric));
            let mut raw_handler = self.handler(Some(request));
            raw_handler.write_metadata.numeric_eligible = Some(batch_eligible);
            let handler = Arc::new(raw_handler);
            let dataset = dataset::put(snapshot.dataset.clone(), batch, handler.clone()).await?;
            let committed = self.committed_snapshot(dataset, &handler)?;
            let next_rows = u64::try_from(committed.dataset.count_rows(None).await?).unwrap_or(0);
            if committed.descriptor_numeric_eligible != Some(false) {
                if prev_rows < dataset::ANN_MIN_ROWS && (dataset::ANN_MIN_ROWS..dataset::IVF_SQ_MIN_ROWS).contains(&next_rows) {
                    crate::table_catalog::record_vector_index_threshold_reached(crate::table_catalog::VectorIndexKind::IvfFlat);
                }
                if prev_rows < dataset::IVF_SQ_MIN_ROWS && next_rows >= dataset::IVF_SQ_MIN_ROWS {
                    crate::table_catalog::record_vector_index_threshold_reached(crate::table_catalog::VectorIndexKind::IvfSq);
                }
            }
            if prev_rows < dataset::KEY_BTREE_MIN_ROWS && next_rows >= dataset::KEY_BTREE_MIN_ROWS {
                crate::table_catalog::record_vector_index_threshold_reached(crate::table_catalog::VectorIndexKind::KeyBtree);
            }
            Ok(committed)
        })
    }

    pub fn delete_vectors<'a>(
        &'a self,
        access: &'a ManagedObjectAccess,
        request: ManifestPrepareRequest,
        keys: &'a [String],
    ) -> BoxFuture<'a, Result<DatasetSnapshot<B>, DatasetError>> {
        async move {
            let snapshot = self.write_base(access, &request).await?;
            let handler = Arc::new(self.handler(Some(request)));
            let Some(dataset) = dataset::delete(snapshot.dataset.clone(), keys, handler.clone()).await? else {
                return Ok(snapshot);
            };
            self.committed_snapshot(dataset, &handler)
        }
        .boxed()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn pause_query_snapshot(&self, snapshot: &DatasetSnapshot<B>, head: &crate::table_catalog::CatalogExpectedHead) {
        if let Some(probe) = crate::fault_test::hit(
            self.inner.objects.fault_instance_id(),
            &self.inner.resource,
            crate::fault_test::FaultPoint::QuerySnapshotOpened,
        ) {
            let observation = crate::fault_test::FaultObservation::new(head, snapshot.info.manifest_version);
            probe.pause(observation).await;
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    fn maintenance_fault_context(
        &self,
        request: &ManifestPrepareRequest,
        manifest_version: u64,
        job: &crate::table_catalog::VectorMaintenanceJobV1,
        stage: &'static str,
    ) -> crate::fault_test::FaultContext {
        let mut observation = crate::fault_test::FaultObservation::new(&request.parts.expected_head, manifest_version);
        observation.maintenance = Some(crate::fault_test::MaintenanceObservation {
            job_id: *job.job_id(),
            attempt: *job.attempt(),
            stage,
            stage_commit_id: request.parts.commit_id.as_str().to_owned(),
        });
        crate::fault_test::FaultContext {
            instance_id: self.inner.objects.fault_instance_id(),
            resource: self.inner.resource.clone(),
            observation,
        }
    }

    pub(super) fn committed_snapshot(
        &self,
        dataset: Dataset,
        handler: &CatalogCommitHandler<B>,
    ) -> Result<DatasetSnapshot<B>, DatasetError> {
        let info = handler
            .published
            .get()
            .cloned()
            .ok_or(LanceManifestError::ReferenceMismatch {
                reason: "Dataset writer returned without a successful Catalog publication",
            })?;
        if dataset.version().version != info.manifest_version {
            return Err(LanceManifestError::VersionMismatch {
                expected: info.manifest_version,
                actual: dataset.version().version,
            }
            .into());
        }
        let (descriptor_numeric_eligible, descriptor_ann_partitions) =
            handler.published_ann_proof.get().copied().unwrap_or((None, None));
        Ok(DatasetSnapshot {
            dataset: Arc::new(dataset),
            owner: self.inner.clone(),
            info,
            descriptor_numeric_eligible,
            descriptor_ann_partitions,
        })
    }

    pub(super) fn open_for_compaction<'a>(
        &'a self,
        version: u64,
        handler: Arc<CompactionCommitHandler<B>>,
    ) -> BoxFuture<'a, Result<Dataset, DatasetError>> {
        Box::pin(async move {
            Ok(DatasetBuilder::from_uri(&self.inner.uri)
                .with_session(self.inner.session.clone())
                .with_commit_handler(handler)
                .with_version(version)
                .load()
                .await?)
        })
    }

    #[cfg(test)]
    pub(super) fn native_delete_attempts(&self) -> usize {
        self.inner.objects.delete_attempts()
    }

    #[cfg(test)]
    pub(super) fn uri_for_test(&self) -> &str {
        &self.inner.uri
    }

    #[cfg(test)]
    pub(super) fn managed_store_for_test(&self) -> &Arc<ManagedObjectStore> {
        &self.inner.objects
    }

    #[cfg(test)]
    pub(super) async fn prepare_candidate_manifest_for_test(
        &self,
        request: &ManifestPrepareRequest,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        transaction: Option<Transaction>,
    ) -> Result<PreparedCatalogCommit, LanceManifestError> {
        self.inner
            .prepare_manifest(
                request,
                manifest,
                indices,
                transaction,
                &WriteMetadata::default(),
                write_manifest_file_to_path,
            )
            .await
    }

    pub(super) fn compaction_handler(
        &self,
        request: ManifestPrepareRequest,
        rewrite_id: crate::table_catalog::CatalogCommitId,
        expected_fragments: u32,
        control: crate::table_catalog::VectorMaintenanceControl,
    ) -> Arc<CompactionCommitHandler<B>> {
        Arc::new(CompactionCommitHandler {
            reserve: self.handler(Some(request)),
            rewrite: OnceLock::new(),
            rewrite_id,
            expected_fragments,
            control,
            #[cfg(any(test, feature = "test-support"))]
            after_reserve: OnceLock::new(),
        })
    }

    pub(super) fn handler(&self, attempt: Option<ManifestPrepareRequest>) -> CatalogCommitHandler<B> {
        CatalogCommitHandler {
            adapter: self.inner.clone(),
            attempt,
            write_metadata: WriteMetadata::default(),
            published: Arc::new(OnceLock::new()),
            published_ann_proof: Arc::new(OnceLock::new()),
            published_head: Arc::new(OnceLock::new()),
            published_record: Arc::new(OnceLock::new()),
            selected: None,
            computation_base: None,
        }
    }
}

pub struct DatasetSnapshot<B: TableCatalogObjectBackend> {
    pub(super) dataset: Arc<Dataset>,
    owner: Arc<AdapterState<B>>,
    info: CommittedManifestInfo,
    descriptor_numeric_eligible: Option<bool>,
    descriptor_ann_partitions: Option<u32>,
}

type TextSearchResult = Result<(Vec<super::TextMatch>, super::TextQueryObservation), DatasetError>;
type LanceBatchStream = BoxStream<'static, Result<Vec<ProjectedVector>, DatasetError>>;
type LanceMeteredBatchStream = BoxStream<'static, Result<dataset::MeteredVectorBatch, DatasetError>>;

impl<B: TableCatalogObjectBackend> DatasetSnapshot<B> {
    pub fn info(&self) -> &CommittedManifestInfo {
        &self.info
    }

    pub fn io_snapshot(&self) -> super::object_store::ManagedObjectIoSnapshot {
        self.owner.objects.io_snapshot()
    }

    pub fn get<'a>(
        &'a self,
        keys: &'a [String],
        projection: VectorProjection,
    ) -> BoxFuture<'a, Result<Vec<ProjectedVector>, DatasetError>> {
        async move {
            self.owner.check_guard()?;
            dataset::get(&self.dataset, keys, projection).await
        }
        .boxed()
    }

    pub fn get_with_observation<'a>(
        &'a self,
        keys: &'a [String],
        projection: VectorProjection,
    ) -> BoxFuture<'a, Result<(Vec<ProjectedVector>, bool), DatasetError>> {
        async move {
            self.owner.check_guard()?;
            dataset::get_with_observation(&self.dataset, keys, projection).await
        }
        .boxed()
    }

    pub fn list_stream<'a>(
        &'a self,
        offset: u64,
        stride: NonZeroU8,
        projection: VectorProjection,
    ) -> BoxFuture<'a, Result<LanceBatchStream, DatasetError>> {
        Box::pin(async move {
            self.owner.check_guard()?;
            let owner = self.owner.clone();
            let stream = dataset::list_stream(&self.dataset, offset, stride, projection).await?;
            Ok(stream
                .map(move |batch| {
                    owner.check_guard()?;
                    batch
                })
                .boxed())
        })
    }

    pub fn list_metered_stream<'a>(
        &'a self,
        offset: u64,
        stride: NonZeroU8,
        projection: VectorProjection,
        max_rows: Option<std::num::NonZeroUsize>,
        budget: Option<Arc<super::ListVectorsMemoryBudget>>,
    ) -> BoxFuture<'a, Result<LanceMeteredBatchStream, DatasetError>> {
        Box::pin(async move {
            self.owner.check_guard()?;
            let owner = self.owner.clone();
            let stream = dataset::list_metered_stream(&self.dataset, offset, stride, projection, max_rows, budget).await?;
            Ok(stream
                .map(move |batch| {
                    owner.check_guard()?;
                    batch
                })
                .boxed())
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn list_batch(
        &self,
        offset: u64,
        max_rows: std::num::NonZeroUsize,
        projection: VectorProjection,
    ) -> Result<Vec<ProjectedVector>, DatasetError> {
        self.owner.check_guard()?;
        dataset::list_batch(&self.dataset, offset, max_rows, projection).await
    }

    pub async fn text_matches(
        &self,
        fields: &[(&str, &str)],
        top_k: std::num::NonZeroUsize,
        filter: Option<crate::filter::ValidatedFilter>,
    ) -> Result<Vec<super::TextMatch>, DatasetError> {
        self.owner.check_guard()?;
        super::text::search(&self.dataset, &self.info.index.search, fields, top_k, filter).await
    }

    /// Search live rows of this committed snapshot, using the persisted inverted index
    /// for covered fragments and scanning the remaining fragments.
    ///
    /// # Errors
    /// Returns an error for invalid fields or limits, unavailable or inconsistent
    /// committed data, or a lost operation guard. No partial ranking is returned.
    pub fn search_text<'a>(
        &'a self,
        fields: &'a [(&'a str, &'a str)],
        top_k: std::num::NonZeroUsize,
        filter: Option<crate::filter::ValidatedFilter>,
    ) -> BoxFuture<'a, TextSearchResult> {
        Box::pin(async move { self.prepare_text_search(fields, top_k, filter, None)?.await })
    }

    /// Size the reservation against the committed manifest before running either
    /// part of a hybrid query. The returned future owns the reservation until the
    /// search and any outstanding blocking decodes finish.
    ///
    /// # Errors
    /// Invalid manifests, query parameters and insufficient capacity fail during
    /// preparation. The future reports read, verification and operation guard errors.
    pub fn prepare_text_search<'a>(
        &'a self,
        fields: &'a [(&'a str, &'a str)],
        top_k: std::num::NonZeroUsize,
        filter: Option<crate::filter::ValidatedFilter>,
        upfront: Option<super::TextQueryPermit>,
    ) -> Result<BoxFuture<'a, TextSearchResult>, DatasetError> {
        let indexed = if let Some(manifest) = self.inverted_manifest()? {
            let source = super::inverted::query::TextSource {
                budget: self
                    .owner
                    .numeric_proofs
                    .text_query_budget
                    .get_or_init(super::inverted::query::new_budget),
                dataset: &self.dataset,
                objects: &self.owner.objects,
                resource: &self.owner.resource,
                config: &self.info.index.search,
            };
            let plan = source.prepare(&manifest, fields, top_k, super::inverted::query::PROJECTION_CACHE_BYTES, upfront)?;
            Some((source, manifest, plan))
        } else {
            None
        };
        Ok(Box::pin(async move {
            let result = if let Some((source, manifest, plan)) = indexed {
                source.search(&manifest, plan, top_k, filter).await?
            } else {
                let (matches, rows_read) =
                    super::text::search_with_rows_read(&self.dataset, &self.info.index.search, fields, top_k, filter).await?;
                let observed = super::TextQueryObservation {
                    rows_read,
                    text_rows_scanned: rows_read,
                    indexed_fragments: 0,
                    scanned_fragments: if rows_read == 0 {
                        0
                    } else {
                        self.dataset.manifest().fragments.len() as u64
                    },
                };
                (matches, observed)
            };
            self.owner.check_guard()?;
            Ok(result)
        }))
    }

    pub async fn text_matches_with_observation(
        &self,
        fields: &[(&str, &str)],
        top_k: std::num::NonZeroUsize,
        filter: Option<crate::filter::ValidatedFilter>,
    ) -> Result<(Vec<super::TextMatch>, u64), DatasetError> {
        self.search_text(fields, top_k, filter)
            .await
            .map(|(matches, obs)| (matches, obs.rows_read))
    }

    pub fn query_matches<'a>(
        &'a self,
        query: &'a [f32],
        top_k: std::num::NonZeroUsize,
        filter: Option<crate::filter::ValidatedFilter>,
    ) -> BoxFuture<'a, Result<Vec<super::dataset::QueryMatch>, DatasetError>> {
        async move {
            self.query_matches_with_observation(query, top_k, filter)
                .await
                .map(|(matches, _)| matches)
        }
        .boxed()
    }

    pub fn query_matches_with_observation<'a>(
        &'a self,
        query: &'a [f32],
        top_k: std::num::NonZeroUsize,
        filter: Option<crate::filter::ValidatedFilter>,
    ) -> BoxFuture<'a, Result<(Vec<super::dataset::QueryMatch>, dataset::VectorSearchObservation), DatasetError>> {
        async move {
            self.owner.check_guard()?;
            let ann_proof = self.ann_proof_resolution().await?;
            dataset::query_matches_with_observation(
                &self.dataset,
                query,
                &self.info.index,
                top_k,
                filter,
                ann_proof,
                #[cfg(test)]
                &self.owner.ann_completions,
            )
            .await
        }
        .boxed()
    }

    #[cfg(test)]
    pub(super) fn ann_completions(&self) -> usize {
        self.owner.ann_completions.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn ann_proof_resolution<'a>(&'a self) -> BoxFuture<'a, Result<dataset::AnnProofResolution, DatasetError>> {
        Box::pin(async move {
            use crate::table_catalog::VectorQueryFallbackReason;
            use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};

            let indices = self.dataset.load_indices().await?;
            let Some(current_index) = indices.iter().find(|idx| idx.name == super::files::ANN_INDEX_NAME) else {
                let rows = u64::try_from(self.dataset.count_rows(None).await?).unwrap_or(0);
                let eligible_plan = (self.descriptor_numeric_eligible != Some(false))
                    .then(|| dataset::plan_adaptive_index(rows))
                    .transpose()?
                    .flatten();
                return Ok(dataset::AnnProofResolution::NoIndex {
                    build_eligible: eligible_plan.is_some(),
                    eligible_kind: eligible_plan.map(dataset::AdaptiveIndexPlan::vector_index_kind),
                });
            };
            let kind = super::files::classify_ann_index_kind(current_index);
            let covers_live = indices
                .iter()
                .any(|idx| idx.name == super::files::ANN_INDEX_NAME && dataset::index_covers_live_fragments(&self.dataset, idx));
            if !covers_live || self.dataset.count_rows(None).await? == 0 {
                return Ok(dataset::AnnProofResolution::Fallback {
                    kind,
                    reason: VectorQueryFallbackReason::IndexUncovered,
                });
            }
            if self.descriptor_numeric_eligible == Some(false) {
                return Ok(dataset::AnnProofResolution::Fallback {
                    kind,
                    reason: VectorQueryFallbackReason::DatasetNumericIneligible,
                });
            }
            if self.descriptor_numeric_eligible == Some(true)
                && let Some(partitions) = self
                    .descriptor_ann_partitions
                    .and_then(|partitions| usize::try_from(partitions).ok())
            {
                return Ok(if partitions > 0 {
                    dataset::AnnProofResolution::Ready { partitions, kind }
                } else {
                    dataset::AnnProofResolution::Fallback {
                        kind,
                        reason: VectorQueryFallbackReason::InvalidIndexPartitions,
                    }
                });
            }

            let snapshot_cache_key: [u8; 32] = {
                let mut digest = Sha256::new();
                digest.update(b"rustfs.vector.ann-snapshot-proof.v2\0");
                digest.update(self.owner.resource.storage_bucket_id().as_bytes());
                digest.update([0]);
                digest.update(self.owner.resource.incarnation().as_bytes());
                digest.update(self.owner.resource.table_id().as_str().as_bytes());
                digest.update([0]);
                digest.update(self.info.index.encryption_descriptor_sha256.as_bytes());
                digest.update(current_index.uuid.as_bytes());
                digest.update(self.info.manifest_version.to_be_bytes());
                digest.update(self.info.reference.content_sha256().as_bytes());
                if let Some(revision) = self.info.reference.body_revision() {
                    digest.update(revision.as_uuid().as_bytes());
                }
                digest.finalize().into()
            };
            let base_index_key: [u8; 32] = {
                let mut digest = Sha256::new();
                digest.update(b"rustfs.vector.ann-base-index-proof.v2\0");
                digest.update(self.owner.resource.storage_bucket_id().as_bytes());
                digest.update([0]);
                digest.update(self.owner.resource.incarnation().as_bytes());
                digest.update(self.owner.resource.table_id().as_str().as_bytes());
                digest.update([0]);
                digest.update(self.info.index.encryption_descriptor_sha256.as_bytes());
                digest.update(current_index.uuid.as_bytes());
                digest.finalize().into()
            };
            if let Some(cached) = self.owner.numeric_proofs.get_entry(&snapshot_cache_key)? {
                return Ok(match cached {
                    Some(partitions) => dataset::AnnProofResolution::Ready { partitions, kind },
                    None => {
                        let reason = if self.owner.numeric_proofs.get_base_partitions(&base_index_key)? == Some(0) {
                            VectorQueryFallbackReason::InvalidIndexPartitions
                        } else {
                            VectorQueryFallbackReason::DatasetNumericIneligible
                        };
                        dataset::AnnProofResolution::Fallback { kind, reason }
                    }
                });
            }

            if self.descriptor_numeric_eligible == Some(true) {
                let partitions = match self.owner.numeric_proofs.get_base_partitions(&base_index_key)? {
                    Some(partitions) => partitions,
                    None => {
                        let native = self
                            .dataset
                            .open_vector_index("vector", &current_index.uuid, &lance_index::metrics::NoOpMetricsCollector)
                            .await?;
                        let partitions = native.total_partitions();
                        self.owner.numeric_proofs.put_base_partitions(base_index_key, partitions)?;
                        partitions
                    }
                };
                let result = (partitions > 0).then_some(partitions);
                self.owner.numeric_proofs.put_entry(snapshot_cache_key, result)?;
                return Ok(match result {
                    Some(partitions) => dataset::AnnProofResolution::Ready { partitions, kind },
                    None => dataset::AnnProofResolution::Fallback {
                        kind,
                        reason: VectorQueryFallbackReason::InvalidIndexPartitions,
                    },
                });
            }

            if let Some(partitions) = self
                .descriptor_ann_partitions
                .and_then(|partitions| usize::try_from(partitions).ok())
                .filter(|partitions| *partitions > 0)
            {
                let eligible = dataset::numeric_eligibility(&self.dataset, &self.info.index, None)
                    .await?
                    .is_some();
                let result = eligible.then_some(partitions);
                self.owner.numeric_proofs.put_entry(snapshot_cache_key, result)?;
                return Ok(match result {
                    Some(partitions) => dataset::AnnProofResolution::Ready { partitions, kind },
                    None => dataset::AnnProofResolution::Fallback {
                        kind,
                        reason: VectorQueryFallbackReason::DatasetNumericIneligible,
                    },
                });
            }

            if let Some(partitions) = self.owner.numeric_proofs.get_base_partitions(&base_index_key)? {
                if partitions == 0 {
                    self.owner.numeric_proofs.put_entry(snapshot_cache_key, None)?;
                    return Ok(dataset::AnnProofResolution::Fallback {
                        kind,
                        reason: VectorQueryFallbackReason::InvalidIndexPartitions,
                    });
                }
                let eligible = dataset::numeric_eligibility_unindexed(&self.dataset, &self.info.index, current_index).await?;
                let result = eligible.then_some(partitions);
                self.owner.numeric_proofs.put_entry(snapshot_cache_key, result)?;
                return Ok(match result {
                    Some(partitions) => dataset::AnnProofResolution::Ready { partitions, kind },
                    None => dataset::AnnProofResolution::Fallback {
                        kind,
                        reason: VectorQueryFallbackReason::DatasetNumericIneligible,
                    },
                });
            }

            let versions = self.owner.committed_versions_since(None).await?;
            let mut tracked_id = current_index.uuid;
            let mut source_version = None;
            for (reference, descriptor) in versions.iter().rev() {
                let version = self.owner.descriptor(descriptor)?.manifest_version();
                if version > self.info.manifest_version {
                    continue;
                }
                let validated = self.owner.validate_reference(reference, descriptor).await?;
                let Some(transaction) = validated.transaction() else {
                    continue;
                };
                match transaction.operation.as_ref() {
                    Some(lance_table::format::pb::transaction::Operation::CreateIndex(create)) => {
                        let created = super::files::decode_indices(create.new_indices.clone())?;
                        if created.iter().any(|index| index.uuid == tracked_id) {
                            source_version = Some(transaction.read_version);
                            break;
                        }
                    }
                    Some(lance_table::format::pb::transaction::Operation::Rewrite(rewrite)) => {
                        for remap in &rewrite.rewritten_indices {
                            let next = remap.new_id.as_ref().map(uuid::Uuid::try_from).transpose()?;
                            if next == Some(tracked_id) {
                                tracked_id = remap.old_id.as_ref().map(uuid::Uuid::try_from).transpose()?.ok_or(
                                    LanceManifestError::CorruptManifest {
                                        reason: "index remap source identity is absent",
                                    },
                                )?;
                            }
                        }
                    }
                    _ => {}
                }
            }
            let source_lookup = source_version.and_then(|version| {
                versions
                    .iter()
                    .find(|(_, descriptor)| {
                        self.owner
                            .descriptor(descriptor)
                            .is_ok_and(|descriptor| descriptor.manifest_version() == version)
                    })
                    .map(|(reference, descriptor)| (version, reference, descriptor))
            });

            let (source_eligible, check_unindexed) = if let Some((source_version, reference, descriptor)) = source_lookup {
                if source_version == self.info.manifest_version {
                    (
                        dataset::numeric_eligibility(&self.dataset, &self.info.index, None)
                            .await?
                            .is_some(),
                        false,
                    )
                } else {
                    let adapter = LanceManifestAdapter {
                        inner: self.owner.clone(),
                    };
                    let original = adapter.open_selected(reference, descriptor, source_version, None).await?;
                    (
                        dataset::numeric_eligibility(&original.dataset, &self.info.index, None)
                            .await?
                            .is_some(),
                        true,
                    )
                }
            } else {
                // Historical CreateIndex manifest was reclaimed by sliding-window GC; verify current snapshot directly.
                (
                    dataset::numeric_eligibility(&self.dataset, &self.info.index, None)
                        .await?
                        .is_some(),
                    false,
                )
            };
            if !source_eligible {
                self.owner.numeric_proofs.put_entry(snapshot_cache_key, None)?;
                return Ok(dataset::AnnProofResolution::Fallback {
                    kind,
                    reason: VectorQueryFallbackReason::DatasetNumericIneligible,
                });
            }
            let native = self
                .dataset
                .open_vector_index("vector", &current_index.uuid, &lance_index::metrics::NoOpMetricsCollector)
                .await?;
            let partitions = native.total_partitions();
            self.owner.numeric_proofs.put_base_partitions(base_index_key, partitions)?;
            if partitions == 0 {
                self.owner.numeric_proofs.put_entry(snapshot_cache_key, None)?;
                return Ok(dataset::AnnProofResolution::Fallback {
                    kind,
                    reason: VectorQueryFallbackReason::InvalidIndexPartitions,
                });
            }
            let current_eligible = if check_unindexed {
                dataset::numeric_eligibility_unindexed(&self.dataset, &self.info.index, current_index).await?
            } else {
                true
            };
            let result = current_eligible.then_some(partitions);
            self.owner.numeric_proofs.put_entry(snapshot_cache_key, result)?;
            Ok(match result {
                Some(partitions) => dataset::AnnProofResolution::Ready { partitions, kind },
                None => dataset::AnnProofResolution::Fallback {
                    kind,
                    reason: VectorQueryFallbackReason::DatasetNumericIneligible,
                },
            })
        })
    }

    pub fn take_rows<'a>(
        &'a self,
        row_ids: &'a [u64],
        projection: VectorProjection,
    ) -> BoxFuture<'a, Result<Vec<ProjectedVector>, DatasetError>> {
        async move {
            self.owner.check_guard()?;
            dataset::take_rows(&self.dataset, row_ids, projection).await
        }
        .boxed()
    }

    /// Decode and validate the persisted per-field, per-fragment inverted index manifest
    /// bound to this committed snapshot, if any full-text search configuration is active or retained.
    pub fn inverted_manifest(&self) -> Result<Option<super::inverted::InvertedIndexManifest>, DatasetError> {
        self.owner.check_guard()?;
        Ok(super::inverted::InvertedIndexManifest::decode_from_manifest(
            self.dataset.manifest(),
            Some(&self.owner.resource),
            Some(&self.info.index.search),
        )?)
    }

    /// Read, SHA-256 checksum-verify, and decode every persisted inverted index artifact
    /// referenced by this committed snapshot.
    #[cfg(any(test, feature = "test-support"))]
    pub fn read_inverted_index(&self) -> BoxFuture<'_, Result<Option<super::inverted::SnapshotInvertedIndex>, DatasetError>> {
        Box::pin(async move {
            let Some(inverted_manifest) = self.inverted_manifest()? else {
                return Ok(None);
            };
            let snapshot = super::inverted::read_snapshot_inverted_index(
                &self.owner.objects,
                &self.owner.resource,
                inverted_manifest,
                self.info.index.search.clone(),
                self.dataset.manifest().fragments.len(),
            )
            .await?;
            self.owner.check_guard()?;
            Ok(Some(snapshot))
        })
    }

    /// Verify this snapshot's persisted inverted index artifacts field-by-field and fragment-by-fragment
    /// against a fresh ground-truth inverted index rebuilt from scratch over the live dataset.
    #[cfg(any(test, feature = "test-support"))]
    pub fn verify_inverted_index_against_ground_truth(
        &self,
    ) -> BoxFuture<'_, Result<super::inverted::InvertedGroundTruthReport, DatasetError>> {
        Box::pin(async move {
            self.owner.check_guard()?;
            let persisted = self.read_inverted_index().await?;
            let ground_truth = super::inverted::build_ground_truth_from_dataset(
                &self.dataset,
                &self.owner.resource,
                &self.info.index,
                persisted.as_ref().map(|idx| &idx.manifest),
            )
            .await?;

            let mut active_fields = Vec::new();
            let mut building_fields = Vec::new();
            for field_name in self.info.index.search.fields.keys() {
                if self.info.index.search.is_building(field_name) {
                    building_fields.push(field_name.clone());
                } else {
                    active_fields.push(field_name.clone());
                }
            }

            let Some(persisted) = persisted else {
                if (!self.info.index.search.fields.is_empty() && !self.dataset.manifest().fragments.is_empty())
                    || !ground_truth.is_empty()
                {
                    return Err(LanceManifestError::ReferenceMismatch {
                        reason: "configured full-text snapshot is missing persisted inverted index coverage",
                    }
                    .into());
                }
                let mut field_stats = BTreeMap::new();
                for (idx, (field_name, language)) in self.info.index.search.fields.iter().enumerate() {
                    field_stats.insert(
                        field_name.clone(),
                        super::inverted::FieldCorpusBm25Stats {
                            field_name: field_name.clone(),
                            config_version: (idx as u64) + 1,
                            language: language.clone(),
                            building: self.info.index.search.is_building(field_name),
                            covered_fragments: 0,
                            live_rows: 0,
                            num_docs: 0,
                            total_tokens: 0,
                            doc_frequencies: BTreeMap::new(),
                        },
                    );
                }
                return Ok(super::inverted::InvertedGroundTruthReport {
                    active_fields,
                    building_fields,
                    verified_artifacts: 0,
                    field_stats,
                });
            };

            if persisted.fragments != ground_truth {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "persisted inverted index artifacts differ from fresh ground-truth dataset rebuild",
                }
                .into());
            }

            let total_fragments = self.dataset.manifest().fragments.len();
            let mut field_stats = BTreeMap::new();
            for field_name in self.info.index.search.fields.keys() {
                let stats = persisted
                    .corpus_bm25_stats(field_name)
                    .ok_or(LanceManifestError::ReferenceMismatch {
                        reason: "persisted inverted index omits corpus BM25 stats for configured field",
                    })?;
                if !stats.building && stats.covered_fragments != total_fragments {
                    return Err(LanceManifestError::ReferenceMismatch {
                        reason: "active full-text field does not cover every live dataset fragment",
                    }
                    .into());
                }
                field_stats.insert(field_name.clone(), stats);
            }

            self.owner.check_guard()?;
            Ok(super::inverted::InvertedGroundTruthReport {
                active_fields,
                building_fields,
                verified_artifacts: persisted.fragments.len(),
                field_stats,
            })
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn try_read_bound_auxiliary_object<'a>(
        &'a self,
        key: &'a CatalogObjectKey,
    ) -> BoxFuture<'a, Result<bytes::Bytes, LanceManifestError>> {
        Box::pin(async move {
            self.owner.check_guard()?;
            self.owner
                .objects
                .read_data_bytes(key, super::inverted::MAX_INVERTED_ARTIFACT_BYTES as u64)
                .await
        })
    }
}

impl<B: TableCatalogObjectBackend> AdapterState<B> {
    fn check_guard(&self) -> Result<(), LanceManifestError> {
        self.objects.check_admission()?;
        if let Some(guard) = &self.guard {
            return guard.check_held().map_err(Into::into);
        }
        #[cfg(any(test, feature = "test-support"))]
        {
            Ok(())
        }
        #[cfg(not(any(test, feature = "test-support")))]
        {
            Err(LanceManifestError::ResourceMismatch {
                reason: "Dataset operation has no Catalog guard",
            })
        }
    }

    fn base_path(&self) -> Path {
        Path::from(self.resource.dataset_prefix().trim_end_matches('/'))
    }

    fn check_access(&self, access: &ManagedObjectAccess) -> Result<(), LanceManifestError> {
        self.check_guard()?;
        if access != self.objects.access() {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "managed access differs from the bound adapter",
            });
        }
        Ok(())
    }

    fn check_resource(&self, access: &ManagedObjectAccess, resource: &CatalogResourceIdentity) -> Result<(), LanceManifestError> {
        self.check_access(access)?;
        if resource != &self.resource {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "resource differs from the bound adapter",
            });
        }
        Ok(())
    }

    fn check_base(&self, base: &Path) -> Result<(), LanceManifestError> {
        if base != &self.base_path() {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "engine Dataset path differs from the bound adapter",
            });
        }
        Ok(())
    }

    fn check_request(&self, request: &ManifestPrepareRequest) -> Result<(), LanceManifestError> {
        if request.parts.resource_identity != self.resource
            || request.index != self.index
            || request.parts.namespace != self.namespace
            || request.parts.name != self.name
        {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "preparation differs from the bound resource, name or Index configuration",
            });
        }
        let commit_id =
            uuid::Uuid::parse_str(request.parts.commit_id.as_str()).map_err(|_| LanceManifestError::ReferenceMismatch {
                reason: "Lance commit ID must be a canonical non-nil UUID",
            })?;
        if commit_id.is_nil() || commit_id.to_string() != request.parts.commit_id.as_str() {
            return Err(LanceManifestError::ReferenceMismatch {
                reason: "Lance commit ID must be a canonical non-nil UUID",
            });
        }
        Ok(())
    }

    fn descriptor(&self, descriptor: &CatalogFormatDescriptor) -> Result<LanceManifestDescriptorV1, LanceManifestError> {
        LanceManifestDescriptorV1::decode_snapshot(descriptor, &self.resource, &self.index)
    }

    fn successor_version(&self, request: &ManifestPrepareRequest) -> Result<u64, LanceManifestError> {
        match (request.parts.expected_head.metadata(), request.parts.expected_head.format_descriptor()) {
            (None, None) => Ok(1),
            (Some(metadata), Some(descriptor)) if metadata == descriptor.metadata() => {
                let base = self.descriptor(descriptor)?.manifest_version();
                base.checked_add(1)
                    .filter(|version| !lance_table::format::is_detached_version(*version))
                    .ok_or(LanceManifestError::UnsupportedFormat {
                        reason: "Lance main-branch version is exhausted",
                    })
            }
            _ => Err(LanceManifestError::ReferenceMismatch {
                reason: "expected head metadata and descriptor are inconsistent",
            }),
        }
    }

    fn head<'a>(&'a self) -> BoxFuture<'a, Result<CatalogHead, LanceManifestError>> {
        async move {
            let bucket = self.resource.vector_bucket().ok_or(LanceManifestError::ResourceMismatch {
                reason: "adapter requires a Vector bucket",
            })?;
            self.check_guard()?;
            let head = if let Some(guard) = &self.guard {
                self.catalog.read_catalog_head_with_guard(guard).await?
            } else {
                self.catalog.read_catalog_head(bucket, &self.namespace, &self.name).await?
            };
            if head.resource_identity() != &self.resource {
                return Err(LanceManifestError::ResourceMismatch {
                    reason: "Catalog returned a different resource lifetime",
                });
            }
            Ok(head)
        }
        .boxed()
    }

    fn committed_versions_since<'a>(
        &'a self,
        since: Option<u64>,
    ) -> BoxFuture<'a, Result<Vec<(CatalogMetadataRef, CatalogFormatDescriptor)>, LanceManifestError>> {
        async move {
            let head = self.head().await?;
            // Lance checks for intervening transactions before each commit.
            if let Some(version) = since
                && self.descriptor(head.format_descriptor())?.manifest_version() == version
            {
                return Ok(Vec::new());
            }
            let history = if let Some(guard) = &self.guard {
                self.catalog.read_committed_history_with_guard(guard, &head).await?
            } else {
                self.catalog.read_committed_history(&head).await?
            };
            let mut versions = BTreeMap::new();
            for entry in history.versions() {
                let version = self.descriptor(entry.format_descriptor())?.manifest_version();
                let pair = (entry.metadata().clone(), entry.format_descriptor().clone());
                if versions
                    .insert(version, pair.clone())
                    .is_some_and(|previous| previous != pair)
                {
                    return Err(LanceManifestError::ReferenceMismatch {
                        reason: "Catalog history contains competing references for one Lance version",
                    });
                }
            }
            Ok(versions
                .into_iter()
                .filter(|(version, _)| since.is_none_or(|start| *version > start))
                .map(|(_, pair)| pair)
                .collect())
        }
        .boxed()
    }

    fn committed_version<'a>(
        &'a self,
        requested: u64,
    ) -> BoxFuture<'a, Result<(CatalogMetadataRef, CatalogFormatDescriptor), LanceManifestError>> {
        async move {
            for (reference, descriptor) in self.committed_versions_since(None).await? {
                if self.descriptor(&descriptor)?.manifest_version() == requested {
                    return Ok((reference, descriptor));
                }
            }
            Err(LanceManifestError::VersionNotCommitted { version: requested })
        }
        .boxed()
    }

    fn validate_reference_cached<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
        decoded: &'a LanceManifestDescriptorV1,
    ) -> BoxFuture<'a, Result<(), LanceManifestError>> {
        Box::pin(async move {
            if descriptor.metadata() != reference {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "Catalog descriptor and selected reference differ",
                });
            }
            let cache_key = (!self.objects.has_maintenance_control()).then(|| ValidatedSnapshotCacheKey {
                owner: *self.numeric_proofs.snapshot_owner.get_or_init(uuid::Uuid::new_v4),
                descriptor_sha256: Sha256::digest(descriptor.payload()).into(),
            });
            let cached = cache_key.and_then(|key| VALIDATED_SNAPSHOTS.lock().get(key));
            if let Some(objects) = cached {
                self.check_guard()?;
                self.objects.bind_reference(reference)?;
                let mut identities = Vec::new();
                for object in objects.iter() {
                    self.objects
                        .bind_cached_data_reference(&object.key, object.metadata.clone())?;
                    if self.guard.is_some() {
                        let key = CatalogObjectKey::try_new(object.key.to_string())?;
                        identities.push(self.objects.bound_data_identity(&key)?);
                    }
                }
                if let Some(guard) = &self.guard {
                    let identities = Self::with_manifest_identity(identities, reference)?;
                    self.catalog
                        .validate_vector_references_with_guard(guard, reference, &identities)
                        .await?;
                }
                self.check_guard()?;
                return Ok(());
            }

            let object = self.objects.read_exact(reference).await?;
            let mut validated = ValidatedLanceManifest::read_bound(
                object.into_bytes(),
                reference,
                &self.resource,
                &decoded.index_for_version(&self.index),
                decoded.manifest_version(),
                self.limits.max_manifest_bytes.get(),
            )
            .await?;
            let object_references = self.bind_manifest_file_identities(&mut validated).await?;
            if let Some(guard) = &self.guard {
                let identities = self.bound_reference_identities(&object_references, reference)?;
                self.catalog
                    .validate_vector_references_with_guard(guard, reference, &identities)
                    .await?;
            }
            self.check_guard()?;
            decoded.verify_manifest(&validated)?;
            if let Some(key) = cache_key {
                let bindings = object_references.into_iter().map(|object| {
                    Ok(CachedSnapshotObject {
                        metadata: self.objects.bound_data_metadata(&object.key)?,
                        key: object.key.as_str().into(),
                    })
                });
                if let Some(snapshot) = CachedValidatedSnapshot::try_build(key, bindings, VALIDATED_SNAPSHOT_BINDING_BYTES)? {
                    VALIDATED_SNAPSHOTS.lock().insert(snapshot, VALIDATED_SNAPSHOT_BINDING_BYTES);
                }
            }
            Ok(())
        })
    }

    fn validate_reference<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
    ) -> BoxFuture<'a, Result<ValidatedLanceManifest, LanceManifestError>> {
        self.validate_reference_with_gc_limit(reference, descriptor, None)
    }

    fn validate_reference_internal<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
        reference_limit: Option<usize>,
        validate_candidate_files: bool,
        base_descriptor: Option<&'a LanceManifestDescriptorV1>,
    ) -> BoxFuture<'a, Result<(ValidatedLanceManifest, Option<CatalogRetirementValidation>), LanceManifestError>> {
        Box::pin(async move {
            let decoded = self.descriptor(descriptor)?;
            if descriptor.metadata() != reference {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "Catalog descriptor and selected reference differ",
                });
            }
            let object = self.objects.read_exact(reference).await?;
            let mut validated = ValidatedLanceManifest::read_bound(
                object.into_bytes(),
                reference,
                &self.resource,
                &decoded.index_for_version(&self.index),
                decoded.manifest_version(),
                self.limits.max_manifest_bytes.get(),
            )
            .await?;
            if let Some(limit) = reference_limit {
                let references = validated
                    .manifest()
                    .fragments
                    .iter()
                    .try_fold(1usize, |count, fragment| {
                        count
                            .checked_add(fragment.files.len())?
                            .checked_add(usize::from(fragment.deletion_file.is_some()))
                    })
                    .and_then(|count| count.checked_add(usize::from(validated.manifest().transaction_file.is_some())))
                    .and_then(|count| {
                        validated
                            .indices()
                            .iter()
                            .try_fold(count, |count, index| count.checked_add(index.files.as_ref().map_or(0, Vec::len)))
                    })
                    .and_then(|count| count.checked_add(validated.inverted().map_or(0, |inv| inv.artifacts.len())));
                if references.is_none_or(|count| count > limit) {
                    return Err(LanceManifestError::ReadLimitExceeded {
                        length: references.unwrap_or(usize::MAX) as u64,
                        limit: limit as u64,
                    });
                }
            }
            let proof = if validate_candidate_files {
                self.validate_candidate_dataset_files(&mut validated, reference, base_descriptor, decoded.search(), None, None)
                    .await?
            } else {
                self.bind_committed_dataset_files(&mut validated, reference).await?
            };
            decoded.verify_manifest(&validated)?;
            validated.retain_format_version(descriptor.format_version());
            Ok((validated, proof))
        })
    }

    fn validate_reference_with_gc_limit<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
        reference_limit: Option<usize>,
    ) -> BoxFuture<'a, Result<ValidatedLanceManifest, LanceManifestError>> {
        async move {
            Ok(self
                .validate_reference_internal(reference, descriptor, reference_limit, false, None)
                .await?
                .0)
        }
        .boxed()
    }

    fn bind_manifest_file_identities<'a>(
        &'a self,
        validated: &'a mut ValidatedLanceManifest,
    ) -> BoxFuture<'a, Result<Vec<super::files::ManifestObjectReference>, LanceManifestError>> {
        async move {
            self.check_guard()?;
            let mut references = super::files::manifest_objects(validated.manifest(), &self.resource)?;
            references.extend(super::files::index_references(validated.indices(), &self.resource)?);
            references.extend(super::files::inverted_references(
                validated.inverted(),
                validated.manifest(),
                &self.resource,
            )?);
            {
                let mut file_checks = stream::iter(references.clone())
                    .map(|object| async move { self.objects.bind_data_reference(&object).await })
                    .buffer_unordered(self.limits.max_concurrent_reads.get());
                while let Some(result) = file_checks.next().await {
                    result?;
                }
            }
            if validated.transaction().is_none()
                && let Some(name) = &validated.manifest().transaction_file
            {
                let key = CatalogObjectKey::try_new(format!("{}_transactions/{name}", self.resource.dataset_prefix()))?;
                let bytes = self
                    .objects
                    .read_data_bytes(&key, self.limits.max_manifest_bytes.get().max(64 * 1024 * 1024))
                    .await?;
                let transaction = lance_table::format::pb::Transaction::decode(bytes)
                    .map_err(|source| LanceManifestError::Protobuf { source })?;
                validated.bind_external_transaction(transaction)?;
            }
            Ok(references)
        }
        .boxed()
    }

    fn bind_committed_dataset_files<'a>(
        &'a self,
        validated: &'a mut ValidatedLanceManifest,
        reference: &'a CatalogMetadataRef,
    ) -> BoxFuture<'a, Result<Option<CatalogRetirementValidation>, LanceManifestError>> {
        Box::pin(async move {
            self.bind_manifest_file_identities(validated).await?;
            let proof = if let Some(guard) = &self.guard {
                Some(
                    self.catalog
                        .validate_vector_references_with_guard(
                            guard,
                            reference,
                            &self.reference_identities(validated, reference)?,
                        )
                        .await?,
                )
            } else {
                None
            };
            self.check_guard()?;
            Ok(proof)
        })
    }

    fn validate_candidate_dataset_files<'a>(
        &'a self,
        validated: &'a mut ValidatedLanceManifest,
        reference: &'a CatalogMetadataRef,
        base_descriptor: Option<&'a LanceManifestDescriptorV1>,
        search: &'a super::SearchConfiguration,
        batch_numeric_eligible: Option<bool>,
        known_verified_inverted: Option<&'a std::collections::BTreeSet<uuid::Uuid>>,
    ) -> BoxFuture<'a, Result<Option<CatalogRetirementValidation>, LanceManifestError>> {
        Box::pin(async move {
            use lance_table::format::pb::transaction::Operation;
            self.bind_manifest_file_identities(validated).await?;
            let manifest_bytes = lance_table::format::pb::Manifest::from(validated.manifest()).encode_to_vec();
            let _manifest_batch = self.objects.budget_batch(manifest_bytes.len() as u64)?;
            let validation_handler = CandidateValidationHandler {
                base: self.base_path(),
                location: ManifestLocation {
                    version: validated.manifest().version,
                    path: Path::from(reference.object_key().as_str()),
                    size: Some(reference.content_length()),
                    naming_scheme: ManifestNamingScheme::V1,
                    e_tag: reference.etag().map(str::to_string),
                    identity: None,
                    last_modified: None,
                },
            };
            // This private reader validates one exact candidate before Catalog publication.
            // Always use a zero-capacity isolated Session so uncommitted/aborted CAS candidates
            // never populate or poison process-shared metadata or index cache entries.
            let candidate_session = self.numeric_proofs.isolated_session(&self.objects, &self.index);
            let dataset = DatasetBuilder::from_uri(&self.uri)
                .with_session(candidate_session)
                .with_commit_handler(Arc::new(validation_handler))
                .with_serialized_manifest(&manifest_bytes)
                .map_err(|source| LanceManifestError::engine("bind candidate manifest", source))?
                .load()
                .await
                .map_err(|source| LanceManifestError::engine("open candidate validation reader", source))?;
            dataset
                .validate()
                .await
                .map_err(|source| LanceManifestError::engine("validate Dataset files", source))?;
            if let Some(inverted) = validated.inverted() {
                for artifact in &inverted.artifacts {
                    if known_verified_inverted.is_some_and(|known| known.contains(&artifact.artifact_id)) {
                        continue;
                    }
                    let field_cfg = inverted
                        .fields
                        .get(&artifact.field_name)
                        .ok_or(LanceManifestError::ReferenceMismatch {
                            reason: "candidate inverted artifact references an unconfigured field",
                        })?;
                    super::inverted::verify_candidate_artifact(
                        &self.objects,
                        &self.resource,
                        artifact,
                        field_cfg.language.as_deref(),
                    )
                    .await?;
                }
            }

            let (numeric_eligible, ann_partitions) = if validated.manifest().fragments.is_empty() {
                (Some(true), None)
            } else {
                let ann_index = validated
                    .indices()
                    .iter()
                    .find(|index| index.name == super::files::ANN_INDEX_NAME);
                let created_ann = match (ann_index, validated.transaction().and_then(|tx| tx.operation.as_ref())) {
                    (Some(ann_idx), Some(Operation::CreateIndex(create))) => create
                        .new_indices
                        .iter()
                        .any(|item| item.uuid.as_ref().and_then(|id| uuid::Uuid::try_from(id).ok()) == Some(ann_idx.uuid)),
                    _ => false,
                };
                let ann_partitions = match ann_index {
                    None => None,
                    Some(ann_idx) if created_ann || base_descriptor.and_then(|desc| desc.ann_partitions).is_none() => {
                        use lance::index::DatasetIndexInternalExt;
                        let native = dataset
                            .open_vector_index_from_metadata("vector", ann_idx, &lance_index::metrics::NoOpMetricsCollector)
                            .await
                            .map_err(|source| LanceManifestError::engine("validate ANN header", source))?;
                        let partitions = native.total_partitions();
                        if partitions == 0 {
                            return Err(LanceManifestError::CorruptManifest {
                                reason: "ANN partition count must be positive",
                            });
                        }
                        u32::try_from(partitions).ok()
                    }
                    Some(_) => base_descriptor.and_then(|desc| desc.ann_partitions),
                };
                let base_eligible = base_descriptor.and_then(|desc| desc.numeric_eligible);
                let numeric_eligible = match validated.transaction().and_then(|tx| tx.operation.as_ref()) {
                    Some(Operation::CreateIndex(_)) => match base_eligible {
                        Some(true) => Some(true),
                        _ if ann_index.is_some() => Some(
                            dataset::numeric_eligibility(&dataset, &self.index, None)
                                .await
                                .map_err(|error| match error {
                                    DatasetError::Manifest(err) => err,
                                    DatasetError::Engine(err) => LanceManifestError::engine("check ANN numeric eligibility", err),
                                    other => LanceManifestError::Storage {
                                        operation: "check ANN numeric eligibility",
                                        source: Box::new(other),
                                    },
                                })?
                                .is_some(),
                        ),
                        _ => base_eligible,
                    },
                    // Text checkpoints rewrite terms without changing vector values or the live key set.
                    Some(Operation::Update(_)) if base_descriptor.is_some_and(|base| base.search() != search) => base_eligible,
                    Some(Operation::Update(update)) => match batch_numeric_eligible {
                        Some(false) => Some(false),
                        Some(true) => match base_eligible {
                            Some(true) => Some(true),
                            Some(false) if update.updated_fragments.is_empty() && update.removed_fragment_ids.is_empty() => {
                                Some(false)
                            }
                            _ => None,
                        },
                        None => Some(
                            dataset::numeric_eligibility(&dataset, &self.index, None)
                                .await
                                .map_err(|error| match error {
                                    DatasetError::Manifest(err) => err,
                                    DatasetError::Engine(err) => {
                                        LanceManifestError::engine("check update numeric eligibility", err)
                                    }
                                    other => LanceManifestError::Storage {
                                        operation: "check update numeric eligibility",
                                        source: Box::new(other),
                                    },
                                })?
                                .is_some(),
                        ),
                    },
                    Some(Operation::Delete(_)) => match base_eligible {
                        Some(true) => Some(true),
                        _ => None,
                    },
                    Some(Operation::ReserveFragments(_) | Operation::Rewrite(_)) => base_eligible,
                    _ => base_eligible,
                };
                (numeric_eligible, ann_partitions)
            };
            validated.set_ann_proof(numeric_eligible, ann_partitions);

            let proof = if let Some(guard) = &self.guard {
                Some(
                    self.catalog
                        .validate_vector_references_with_guard(
                            guard,
                            reference,
                            &self.reference_identities(validated, reference)?,
                        )
                        .await?,
                )
            } else {
                None
            };
            self.check_guard()?;
            Ok(proof)
        })
    }

    fn reference_identities(
        &self,
        validated: &ValidatedLanceManifest,
        reference: &CatalogMetadataRef,
    ) -> Result<Vec<crate::table_catalog::CatalogManagedObjectIdentity>, LanceManifestError> {
        let mut objects = super::files::manifest_objects(validated.manifest(), &self.resource)?;
        objects.extend(super::files::index_references(validated.indices(), &self.resource)?);
        objects.extend(super::files::inverted_references(
            validated.inverted(),
            validated.manifest(),
            &self.resource,
        )?);
        self.bound_reference_identities(&objects, reference)
    }

    fn bound_reference_identities(
        &self,
        objects: &[super::files::ManifestObjectReference],
        reference: &CatalogMetadataRef,
    ) -> Result<Vec<crate::table_catalog::CatalogManagedObjectIdentity>, LanceManifestError> {
        let identities = objects
            .iter()
            .map(|object| self.objects.bound_data_identity(&object.key))
            .collect::<Result<Vec<_>, _>>()?;
        Self::with_manifest_identity(identities, reference)
    }

    fn with_manifest_identity(
        mut identities: Vec<crate::table_catalog::CatalogManagedObjectIdentity>,
        reference: &CatalogMetadataRef,
    ) -> Result<Vec<crate::table_catalog::CatalogManagedObjectIdentity>, LanceManifestError> {
        identities.push(crate::table_catalog::CatalogManagedObjectIdentity::try_new(
            reference.object_key().clone(),
            reference.body_revision().ok_or(LanceManifestError::ReferenceMismatch {
                reason: "manifest body revision is absent",
            })?,
        )?);
        identities.sort_by(|left, right| left.object_key().as_str().cmp(right.object_key().as_str()));
        identities.dedup();
        Ok(identities)
    }

    fn resolve_staged_transaction<'a>(
        &'a self,
        manifest: &'a Manifest,
        inline: Option<&'a Transaction>,
    ) -> BoxFuture<'a, Result<Option<Transaction>, LanceManifestError>> {
        Box::pin(async move {
            if let Some(transaction) = inline {
                return Ok(Some(transaction.clone()));
            }
            let Some(name) = manifest.transaction_file.as_deref().filter(|name| !name.is_empty()) else {
                return Ok(None);
            };
            let key = CatalogObjectKey::try_new(format!("{}_transactions/{name}", self.resource.dataset_prefix()))?;
            let bytes = self
                .objects
                .read_data_bytes(&key, self.limits.max_manifest_bytes.get().max(64 * 1024 * 1024))
                .await?;
            let decoded =
                lance_table::format::pb::Transaction::decode(bytes).map_err(|source| LanceManifestError::Protobuf { source })?;
            Ok(Some(Transaction::from(decoded)))
        })
    }

    fn sync_candidate_inverted_metadata<'a>(
        &'a self,
        manifest: &'a mut Manifest,
        index: &'a VectorIndexManifestSpec,
        base_inverted: Option<&'a super::inverted::InvertedIndexManifest>,
        base_search: Option<&'a super::SearchConfiguration>,
        base_fragments: &'a [lance_table::format::Fragment],
        update_binding: bool,
    ) -> BoxFuture<'a, Result<std::collections::BTreeSet<uuid::Uuid>, LanceManifestError>> {
        Box::pin(async move {
            let Some(plan) = super::inverted::coverage::plan_inverted_coverage_transition(
                base_inverted,
                base_search,
                base_fragments,
                &index.search,
                &manifest.fragments,
                self.inverted_index_activation,
            )?
            else {
                if update_binding {
                    manifest.table_metadata = super::manifest::manifest_metadata(&self.resource, index)?;
                }
                return Ok(std::collections::BTreeSet::new());
            };

            let mut verified_ids: std::collections::BTreeSet<uuid::Uuid> =
                plan.reused_artifacts.iter().map(|art| art.artifact_id).collect();
            let mut all_artifacts = plan.reused_artifacts;

            if !plan.pending_fragments.is_empty() {
                if manifest.transaction_file.as_deref() == Some("") {
                    manifest.transaction_file = None;
                }
                for object in super::files::manifest_objects(manifest, &self.resource)? {
                    self.objects.bind_data_reference(&object).await?;
                }
                let manifest_bytes = lance_table::format::pb::Manifest::from(&*manifest).encode_to_vec();
                let _manifest_memory = self.objects.budget_memory(manifest_bytes.len() as u64)?;
                let staging_path = Path::from(format!(
                    "{}_versions/00000000-0000-0000-0000-000000000000/{}.manifest",
                    self.resource.dataset_prefix(),
                    manifest.version
                ));
                let validation_handler = CandidateValidationHandler {
                    base: self.base_path(),
                    location: ManifestLocation {
                        version: manifest.version,
                        path: staging_path,
                        size: Some(manifest_bytes.len() as u64),
                        naming_scheme: ManifestNamingScheme::V1,
                        e_tag: None,
                        identity: None,
                        last_modified: None,
                    },
                };
                let candidate_session = self.numeric_proofs.isolated_session(&self.objects, &self.index);
                let candidate_dataset = DatasetBuilder::from_uri(&self.uri)
                    .with_session(candidate_session)
                    .with_commit_handler(Arc::new(validation_handler))
                    .with_serialized_manifest(&manifest_bytes)
                    .map_err(|source| LanceManifestError::engine("bind staging manifest for inverted build", source))?
                    .load()
                    .await
                    .map_err(|source| LanceManifestError::engine("open staging Dataset for inverted build", source))?;

                let created = super::inverted::builder::build_and_persist_fragment_artifacts(
                    &candidate_dataset,
                    &self.resource,
                    &index.non_filterable_metadata_keys,
                    &plan.pending_fragments,
                    &self.objects,
                )
                .await?;
                for art in &created {
                    verified_ids.insert(art.artifact_id);
                }
                all_artifacts.extend(created);
            }

            all_artifacts.sort_by(|left, right| {
                left.field_name
                    .cmp(&right.field_name)
                    .then_with(|| left.fragment_id.cmp(&right.fragment_id))
            });
            let bucket = self.resource.vector_bucket().ok_or(LanceManifestError::ResourceMismatch {
                reason: "inverted index requires a Vector bucket identity",
            })?;
            let next_inverted = super::inverted::InvertedIndexManifest {
                encoding_version: 1,
                bucket_incarnation: bucket.incarnation().as_uuid(),
                table_id: self.resource.table_id().as_str().to_owned(),
                next_config_version: plan.next_config_version,
                fields: plan.fields,
                artifacts: all_artifacts,
            };
            next_inverted.validate(Some(&self.resource), Some(&index.search), &manifest.fragments)?;

            if update_binding {
                manifest.table_metadata =
                    super::manifest::manifest_metadata_with_inverted(&self.resource, index, Some(&next_inverted))?;
            } else {
                manifest.table_metadata.insert(
                    super::inverted::coverage::VECTOR_INVERTED_INDEX_KEY.to_owned(),
                    next_inverted.encode_json()?,
                );
            }
            Ok(verified_ids)
        })
    }

    fn prepare_manifest<'a>(
        &'a self,
        request: &'a ManifestPrepareRequest,
        manifest: &'a mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        transaction: Option<Transaction>,
        write_metadata: &'a WriteMetadata,
        writer: ManifestWriter,
    ) -> BoxFuture<'a, Result<PreparedCatalogCommit, LanceManifestError>> {
        Box::pin(async move {
            self.check_request(request)?;
            let expected_version = self.successor_version(request)?;
            if manifest.version != expected_version {
                return Err(LanceManifestError::VersionMismatch {
                    expected: expected_version,
                    actual: manifest.version,
                });
            }
            let base_descriptor = request
                .parts
                .expected_head
                .format_descriptor()
                .map(|descriptor| self.descriptor(descriptor))
                .transpose()?;
            let mut index = request.index.clone();
            let mut update_binding = false;
            if let Some(search) = &write_metadata.search {
                index.search = search.clone();
                if search.build.as_ref().is_some_and(|build| build.completed_batches > 0) {
                    // The row rewrite and its checkpoint must be one Catalog publication.
                    update_binding = true;
                }
            }
            let base_validated = if (self.inverted_index_activation && !index.search.fields.is_empty())
                || base_descriptor.as_ref().is_some_and(|desc| desc.inverted_index.is_some())
            {
                match (request.parts.expected_head.metadata(), request.parts.expected_head.format_descriptor()) {
                    (Some(base_ref), Some(base_raw_desc)) => Some(self.validate_reference(base_ref, base_raw_desc).await?),
                    (None, None) => None,
                    _ => {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "expected head metadata and descriptor are inconsistent",
                        });
                    }
                }
            } else {
                None
            };
            let base_inverted = base_validated.as_ref().and_then(|validated| validated.inverted());
            let base_search = base_descriptor.as_ref().map(LanceManifestDescriptorV1::search);
            let base_fragments = base_validated
                .as_ref()
                .map_or(&[][..], |validated| validated.manifest().fragments.as_slice());
            let known_verified_inverted = self
                .sync_candidate_inverted_metadata(manifest, &index, base_inverted, base_search, base_fragments, update_binding)
                .await?;
            let staged_transaction = self.resolve_staged_transaction(manifest, transaction.as_ref()).await?;
            if let Some(staged) = staged_transaction.as_ref() {
                self.validate_maintenance_base(
                    request,
                    manifest,
                    indices.as_deref().unwrap_or_default(),
                    staged,
                    self.inverted_index_activation,
                )
                .await?;
            }
            let bytes = self
                .objects
                .budget_bytes(encode_manifest(manifest, indices, transaction, writer).await?)?;
            let key = CatalogObjectKey::try_new(format!(
                "{}_versions/{}/{}.manifest",
                self.resource.dataset_prefix(),
                request.parts.commit_id.as_str(),
                expected_version
            ))?;
            let reference = self.objects.prepare_candidate(&key, bytes.clone()).await?;
            let object = self.objects.read_exact(&reference).await?;
            if object.data.as_slice() != bytes.as_ref() {
                return Err(LanceManifestError::DigestMismatch);
            }
            let mut validated = ValidatedLanceManifest::read_bound(
                object.into_bytes(),
                &reference,
                &self.resource,
                &index,
                expected_version,
                self.limits.max_manifest_bytes.get(),
            )
            .await?;
            let proof = self
                .validate_candidate_dataset_files(
                    &mut validated,
                    &reference,
                    base_descriptor.as_ref(),
                    &index.search,
                    write_metadata.numeric_eligible,
                    Some(&known_verified_inverted),
                )
                .await?;
            validated.retain_format_version(
                request
                    .parts
                    .expected_head
                    .format_descriptor()
                    .map_or(1, CatalogFormatDescriptor::format_version),
            );
            let prepared = validated.into_prepared(clone_parts(&request.parts), &index, reference)?;
            Ok(if let Some(proof) = proof {
                prepared.with_retirement_validation(proof)?
            } else {
                prepared
            })
        })
    }

    fn location(
        &self,
        reference: &CatalogMetadataRef,
        descriptor: &CatalogFormatDescriptor,
    ) -> Result<ManifestLocation, LanceManifestError> {
        let version = self.descriptor(descriptor)?.manifest_version();
        self.objects.bind_reference(reference)?;
        Ok(ManifestLocation {
            version,
            path: Path::from(reference.object_key().as_str()),
            size: Some(reference.content_length()),
            naming_scheme: ManifestNamingScheme::V1,
            e_tag: reference.etag().map(str::to_string),
            identity: Some(self.identity(reference, version)?),
            last_modified: None,
        })
    }

    fn identity(&self, reference: &CatalogMetadataRef, version: u64) -> Result<String, LanceManifestError> {
        let encoded = serde_json::to_vec(&(
            self.resource.incarnation(),
            self.resource.table_id().as_str(),
            version,
            reference.object_key().as_str(),
            reference.content_sha256().to_hex(),
            reference.body_revision().map(|revision| revision.as_uuid()),
        ))?;
        Ok(format!(
            "rustfs-vector:1:{}",
            hex_simd::encode_to_string(Sha256::digest(encoded), hex_simd::AsciiCase::Lower)
        ))
    }
}

#[derive(Debug)]
struct CandidateValidationHandler {
    base: Path,
    location: ManifestLocation,
}

#[async_trait]
impl CommitHandler for CandidateValidationHandler {
    async fn resolve_latest_location(&self, _base: &Path, _store: &ObjectStore) -> lance_core::Result<ManifestLocation> {
        Err(lance_core::Error::not_supported("candidate validation requires an exact version"))
    }

    async fn resolve_version_location(
        &self,
        base: &Path,
        version: u64,
        _store: &dyn ObjectStoreTrait,
    ) -> lance_core::Result<ManifestLocation> {
        if base != &self.base || version != self.location.version {
            return Err(lance_core::Error::invalid_input("candidate validation reference differs"));
        }
        Ok(self.location.clone())
    }

    async fn commit(
        &self,
        _manifest: &mut Manifest,
        _indices: Option<Vec<IndexMetadata>>,
        _base: &Path,
        _store: &ObjectStore,
        _writer: ManifestWriter,
        _scheme: ManifestNamingScheme,
        _transaction: Option<Transaction>,
    ) -> Result<ManifestLocation, CommitError> {
        Err(CommitError::OtherError(lance_core::Error::not_supported(
            "candidate validation cannot publish",
        )))
    }
}

pub(super) struct CatalogCommitHandler<B: TableCatalogObjectBackend> {
    adapter: Arc<AdapterState<B>>,
    attempt: Option<ManifestPrepareRequest>,
    write_metadata: WriteMetadata,
    published: Arc<OnceLock<CommittedManifestInfo>>,
    published_ann_proof: Arc<OnceLock<(Option<bool>, Option<u32>)>>,
    published_head: Arc<OnceLock<crate::table_catalog::CatalogExpectedHead>>,
    published_record: Arc<OnceLock<crate::table_catalog::VectorMaintenanceHeadV1>>,
    selected: Option<(CatalogMetadataRef, CatalogFormatDescriptor)>,
    // The Dataset's history reader owns the key-merge base; publication uses a separate handler.
    computation_base: Option<CatalogExpectedHead>,
}

impl<B: TableCatalogObjectBackend> fmt::Debug for CatalogCommitHandler<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogCommitHandler")
            .field("resource", &self.adapter.resource)
            .finish_non_exhaustive()
    }
}

impl<B: TableCatalogObjectBackend> CatalogCommitHandler<B> {
    fn locations<'a>(
        &'a self,
        base: &'a Path,
        descending: bool,
        since: Option<u64>,
    ) -> BoxFuture<'a, Result<Vec<ManifestLocation>, LanceManifestError>> {
        Box::pin(async move {
            self.adapter.check_base(base)?;
            let mut locations = Vec::new();
            for (reference, descriptor) in self.adapter.committed_versions_since(since).await? {
                locations.push(self.adapter.location(&reference, &descriptor)?);
            }
            if descending {
                locations.sort_by_key(|location| std::cmp::Reverse(location.version));
            }
            Ok(locations)
        })
    }

    fn publish<'a>(
        &'a self,
        manifest: &'a mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &'a Path,
        writer: ManifestWriter,
        transaction: Option<Transaction>,
    ) -> BoxFuture<'a, Result<ManifestLocation, CommitError>> {
        Box::pin(async move {
            self.adapter.check_base(base).map_err(to_commit_error)?;
            let request = self.attempt.as_ref().ok_or_else(|| {
                CommitError::OtherError(lance_core::Error::not_supported("read-only handler has no bound commit attempt"))
            })?;
            let prepared = self
                .adapter
                .prepare_manifest(request, manifest, indices, transaction, &self.write_metadata, writer)
                .await
                .map_err(to_commit_error)?;
            let reference = prepared.candidate_metadata().clone();
            let descriptor = prepared.format_descriptor().clone();
            let decoded_descriptor = self.adapter.descriptor(&descriptor).map_err(to_commit_error)?;
            self.adapter.check_guard().map_err(to_commit_error)?;
            if self.adapter.objects.has_maintenance_control() {
                let authorizer = self.adapter.maintenance_publication.as_ref().ok_or_else(|| {
                    to_commit_error(LanceManifestError::ResourceMismatch {
                        reason: "maintenance publication requires current write authorization",
                    })
                })?;
                authorizer
                    .authorize(&self.adapter.resource, &reference)
                    .await
                    .map_err(to_commit_error)?;
                self.adapter.check_guard().map_err(to_commit_error)?;
            }
            #[cfg(any(test, feature = "test-support"))]
            if self.adapter.guard.is_some()
                && !self.adapter.objects.has_maintenance_control()
                && matches!(prepared.operation(), "put-vectors" | "delete-vectors")
                && let Some(probe) = crate::fault_test::hit(
                    self.adapter.objects.fault_instance_id(),
                    &self.adapter.resource,
                    crate::fault_test::FaultPoint::SdkCandidatePrepared,
                )
            {
                let adapter = LanceManifestAdapter {
                    inner: self.adapter.clone(),
                };
                let references = match adapter
                    .collect_gc_reference_roots(vec![(reference.clone(), descriptor.clone())], ReferenceClosure::SdkFaultReceipt)
                    .await
                {
                    Ok(references) => references,
                    Err(error) => {
                        probe.observation_failed();
                        return Err(to_commit_error(error));
                    }
                };
                probe
                    .fail_sdk_candidate(&prepared, manifest.version, references)
                    .map_err(|source| {
                        to_commit_error(LanceManifestError::Storage {
                            operation: "observe SDK candidate before Catalog publication",
                            source: Box::new(source),
                        })
                    })?;
            }
            let result = if let Some(guard) = &self.adapter.guard {
                let definition = self.adapter.definition.as_ref().ok_or_else(|| {
                    to_commit_error(LanceManifestError::ResourceMismatch {
                        reason: "guarded Dataset adapter has no Index definition",
                    })
                })?;
                self.adapter
                    .catalog
                    .commit_vector_prepared_with_guard(guard, prepared, definition)
                    .await
                    .map_err(|source| {
                        if request.parts.operation == "reserve-fragments"
                            && self.adapter.objects.has_maintenance_control()
                            && source.is_version_token_conflict()
                        {
                            CommitError::OtherError(SupersededReservation::wrap(source.into()))
                        } else {
                            to_commit_error(source.into())
                        }
                    })?
            } else {
                self.adapter
                    .catalog
                    .commit_prepared(prepared)
                    .await
                    .map_err(|source| to_commit_error(source.into()))?
            };
            if self.adapter.guard.is_some() {
                let record = crate::table_catalog::VectorMaintenanceHeadV1::from_catalog_entry(&result.table)
                    .map_err(|source| to_commit_error(source.into()))?;
                let _ = self.published_record.set(record);
            }
            let published_head = crate::table_catalog::CatalogExpectedHead::from_entry(
                &result.table,
                Some(reference.clone()),
                Some(descriptor.clone()),
            )
            .map_err(|source| to_commit_error(source.into()))?;
            if self.published_head.set(published_head.clone()).is_err() && self.published_head.get() != Some(&published_head) {
                return Err(to_commit_error(LanceManifestError::ReferenceMismatch {
                    reason: "one stage produced competing Catalog heads",
                }));
            }
            let _ = self
                .published_ann_proof
                .set((decoded_descriptor.numeric_eligible, decoded_descriptor.ann_partitions));
            let location = self.adapter.location(&reference, &descriptor).map_err(to_commit_error)?;
            let info = CommittedManifestInfo {
                reference,
                manifest_version: location.version,
                index: decoded_descriptor.index_for_version(&self.adapter.index),
            };
            if let Err(repeated) = self.published.set(info)
                && self.published.get().is_none_or(|previous| {
                    previous.reference != repeated.reference || previous.manifest_version != repeated.manifest_version
                })
            {
                return Err(to_commit_error(LanceManifestError::ReferenceMismatch {
                    reason: "one commit attempt published competing results",
                }));
            }
            Ok(location)
        })
    }
}

#[async_trait]
impl<B: TableCatalogObjectBackend> CommitHandler for CatalogCommitHandler<B> {
    fn is_version_not_found_definitive(&self) -> bool {
        true
    }

    async fn resolve_latest_location(&self, base: &Path, _store: &ObjectStore) -> lance_core::Result<ManifestLocation> {
        self.adapter.check_base(base).map_err(to_engine_error)?;
        let head = self.adapter.head().await.map_err(to_engine_error)?;
        self.adapter
            .validate_reference(head.metadata(), head.format_descriptor())
            .await
            .map_err(to_engine_error)?;
        self.adapter
            .location(head.metadata(), head.format_descriptor())
            .map_err(to_engine_error)
    }

    async fn resolve_version_location(
        &self,
        base: &Path,
        version: u64,
        _store: &dyn ObjectStoreTrait,
    ) -> lance_core::Result<ManifestLocation> {
        self.adapter.check_base(base).map_err(to_engine_error)?;
        self.adapter.check_guard().map_err(to_engine_error)?;
        if let Some((reference, descriptor)) = &self.selected
            && self
                .adapter
                .descriptor(descriptor)
                .map_err(to_engine_error)?
                .manifest_version()
                == version
        {
            return self.adapter.location(reference, descriptor).map_err(to_engine_error);
        }
        let (reference, descriptor) = self.adapter.committed_version(version).await.map_err(to_engine_error)?;
        self.adapter
            .validate_reference(&reference, &descriptor)
            .await
            .map_err(to_engine_error)?;
        self.adapter.location(&reference, &descriptor).map_err(to_engine_error)
    }

    async fn version_exists(
        &self,
        base: &Path,
        version: u64,
        store: &dyn ObjectStoreTrait,
        _scheme: ManifestNamingScheme,
    ) -> lance_core::Result<bool> {
        self.adapter.check_base(base).map_err(to_engine_error)?;
        match self.adapter.committed_version(version).await {
            Ok((reference, descriptor)) => {
                self.adapter
                    .validate_reference(&reference, &descriptor)
                    .await
                    .map_err(to_engine_error)?;
                let _ = store;
                Ok(true)
            }
            Err(LanceManifestError::VersionNotCommitted { .. }) => Ok(false),
            Err(error) => Err(to_engine_error(error)),
        }
    }

    fn list_detached_manifest_locations<'a>(
        &self,
        base: &Path,
        _store: &'a ObjectStore,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        match self.adapter.check_base(base) {
            Ok(()) => stream::empty().boxed(),
            Err(error) => stream::once(async { Err(to_engine_error(error)) }).boxed(),
        }
    }

    fn list_manifest_locations<'a>(
        &self,
        base: &Path,
        _store: &'a ObjectStore,
        descending: bool,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        let handler = Self {
            adapter: self.adapter.clone(),
            attempt: None,
            write_metadata: WriteMetadata::default(),
            published: Arc::new(OnceLock::new()),
            published_ann_proof: Arc::new(OnceLock::new()),
            published_head: Arc::new(OnceLock::new()),
            published_record: Arc::new(OnceLock::new()),
            selected: None,
            computation_base: None,
        };
        let base = base.clone();
        stream::once(async move { handler.locations(&base, descending, None).await.map_err(to_engine_error) })
            .flat_map(|result| match result {
                Ok(locations) => stream::iter(locations.into_iter().map(Ok)).boxed(),
                Err(error) => stream::once(async { Err(error) }).boxed(),
            })
            .boxed()
    }

    fn list_manifest_locations_since<'a>(
        &self,
        base: &Path,
        _store: &'a ObjectStore,
        since: u64,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        let handler = Self {
            adapter: self.adapter.clone(),
            attempt: None,
            write_metadata: WriteMetadata::default(),
            published: Arc::new(OnceLock::new()),
            published_ann_proof: Arc::new(OnceLock::new()),
            published_head: Arc::new(OnceLock::new()),
            published_record: Arc::new(OnceLock::new()),
            selected: None,
            computation_base: self.computation_base.clone(),
        };
        let base = base.clone();
        stream::once(async move {
            let locations = handler.locations(&base, true, Some(since)).await.map_err(to_engine_error)?;
            if let Some(expected) = &handler.computation_base {
                let current = handler.adapter.head().await.map_err(to_engine_error)?;
                if current.expected_head() != *expected {
                    // This history read precedes commit; the service must recompute the key merge.
                    return Err(lance_core::Error::commit_conflict_source(
                        since,
                        Box::new(LanceManifestError::ExpectedHeadConflict),
                    ));
                }
            }
            Ok(locations)
        })
        .flat_map(|result| match result {
            Ok(locations) => stream::iter(locations.into_iter().map(Ok)).boxed(),
            Err(error) => stream::once(async { Err(error) }).boxed(),
        })
        .boxed()
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &Path,
        _store: &ObjectStore,
        writer: ManifestWriter,
        _scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> Result<ManifestLocation, CommitError> {
        self.publish(manifest, indices, base, writer, transaction).await
    }

    fn supports_predecessor_condition(&self) -> bool {
        true
    }

    async fn resolve_latest_identity(&self, base: &Path, store: &ObjectStore) -> lance_core::Result<Option<PredecessorIdentity>> {
        let location = self.resolve_latest_location(base, store).await?;
        Ok(location.identity.map(|identity| PredecessorIdentity {
            version: location.version,
            identity,
        }))
    }

    async fn resolve_identity(
        &self,
        base: &Path,
        store: &ObjectStore,
        version: u64,
    ) -> lance_core::Result<Option<PredecessorIdentity>> {
        self.adapter.check_base(base).map_err(to_engine_error)?;
        match self.adapter.committed_version(version).await {
            Ok((reference, descriptor)) => {
                self.adapter
                    .validate_reference(&reference, &descriptor)
                    .await
                    .map_err(to_engine_error)?;
                let _ = store;
                Ok(Some(PredecessorIdentity {
                    version,
                    identity: self.adapter.identity(&reference, version).map_err(to_engine_error)?,
                }))
            }
            Err(LanceManifestError::VersionNotCommitted { .. }) => Ok(None),
            Err(error) => Err(to_engine_error(error)),
        }
    }

    async fn commit_after(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &Path,
        _store: &ObjectStore,
        writer: ManifestWriter,
        _scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
        predecessor: &PredecessorIdentity,
    ) -> Result<ManifestLocation, CommitError> {
        let request = self
            .attempt
            .as_ref()
            .ok_or_else(|| CommitError::OtherError(lance_core::Error::prerequisite_failed("handler has no bound predecessor")))?;
        let expected = &request.parts.expected_head;
        let (Some(reference), Some(descriptor)) = (expected.metadata(), expected.format_descriptor()) else {
            return Err(CommitError::OtherError(lance_core::Error::prerequisite_failed(
                "initial creation has no predecessor",
            )));
        };
        let version = self
            .adapter
            .descriptor(descriptor)
            .map_err(to_commit_error)?
            .manifest_version();
        let identity = self.adapter.identity(reference, version).map_err(to_commit_error)?;
        if predecessor.version != version || predecessor.identity != identity {
            return Err(CommitError::OtherError(lance_core::Error::prerequisite_failed(
                "predecessor differs from the bound computation base",
            )));
        }
        let head = self.adapter.head().await.map_err(to_commit_error)?;
        if head.expected_head() != *expected {
            return Err(to_commit_error(LanceManifestError::ExpectedHeadConflict));
        }
        self.publish(manifest, indices, base, writer, transaction).await
    }

    async fn forget_version(&self, _base: &Path, _version: u64, _identity: &str) -> lance_core::Result<()> {
        Err(lance_core::Error::not_supported("Catalog retention owns version removal"))
    }
    async fn delete(&self, _base: &Path) -> lance_core::Result<()> {
        Err(lance_core::Error::not_supported("Catalog lifecycle owns Dataset removal"))
    }
}

pub(super) fn persisted_indices_match(left: &[IndexMetadata], right: &[IndexMetadata]) -> bool {
    // Native transactions persist created_at in milliseconds; uncommitted metadata retains nanoseconds.
    left.len() == right.len()
        && left.iter().zip(right).all(|(left, right)| {
            lance_table::format::pb::IndexMetadata::from(left) == lance_table::format::pb::IndexMetadata::from(right)
        })
}

pub(super) fn clone_parts(parts: &CatalogCommitParts) -> CatalogCommitParts {
    CatalogCommitParts {
        resource_identity: parts.resource_identity.clone(),
        namespace: parts.namespace.clone(),
        name: parts.name.clone(),
        expected_head: parts.expected_head.clone(),
        commit_id: parts.commit_id.clone(),
        operation: parts.operation.clone(),
        idempotency_key: parts.idempotency_key.clone(),
        writer: parts.writer.clone(),
    }
}

fn to_engine_error(error: LanceManifestError) -> lance_core::Error {
    match error {
        LanceManifestError::VersionNotCommitted { version } => {
            lance_core::Error::not_found(format!("Catalog Lance version {version}"))
        }
        error => lance_core::Error::wrapped(Box::new(error)),
    }
}

pub(super) fn to_commit_error(error: LanceManifestError) -> CommitError {
    match error {
        LanceManifestError::Catalog(TableCatalogStoreError::Conflict(_)) | LanceManifestError::ExpectedHeadConflict => {
            CommitError::CommitConflict
        }
        error => CommitError::OtherError(to_engine_error(error)),
    }
}

#[cfg(any(test, feature = "test-support"))]
fn from_commit_error(error: CommitError) -> LanceManifestError {
    match error {
        CommitError::CommitConflict => LanceManifestError::ExpectedHeadConflict,
        CommitError::OtherError(source) => LanceManifestError::engine("commit manifest", source),
    }
}

// Preserve the exact cause through Lance before CommitConflict erases the distinction
// between a superseded compaction input and an unrelated catalog conflict.
#[derive(Debug, thiserror::Error)]
#[error("compaction input changed before fragment reservation")]
struct SupersededReservation(#[source] LanceManifestError);

impl SupersededReservation {
    fn input_advanced(current: &CatalogHead, expected: &CatalogExpectedHead) -> bool {
        current.generation().get() > expected.generation().get() && current.version_token() != expected.version_token()
    }

    fn wrap(source: LanceManifestError) -> lance_core::Error {
        lance_core::Error::wrapped(Box::new(Self(source)))
    }
}

pub(super) struct CompactionCommitHandler<B: TableCatalogObjectBackend> {
    pub(super) reserve: CatalogCommitHandler<B>,
    pub(super) rewrite: OnceLock<CatalogCommitHandler<B>>,
    rewrite_id: crate::table_catalog::CatalogCommitId,
    expected_fragments: u32,
    control: crate::table_catalog::VectorMaintenanceControl,
    #[cfg(any(test, feature = "test-support"))]
    after_reserve: OnceLock<Arc<CompactionStagePause>>,
}

impl<B: TableCatalogObjectBackend> fmt::Debug for CompactionCommitHandler<B> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("CompactionCommitHandler").finish_non_exhaustive()
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Default)]
pub(super) struct CompactionStagePause {
    pub(super) entered: tokio::sync::Notify,
    pub(super) release: tokio::sync::Notify,
    fault_context: OnceLock<crate::fault_test::FaultContext>,
}

impl<B: TableCatalogObjectBackend> CompactionCommitHandler<B> {
    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn pause_after_reserve(&self) -> Arc<CompactionStagePause> {
        self.after_reserve
            .get_or_init(|| Arc::new(CompactionStagePause::default()))
            .clone()
    }

    fn active(&self) -> &CatalogCommitHandler<B> {
        self.rewrite.get().unwrap_or(&self.reserve)
    }

    pub(super) fn reservation_superseded(&self, error: &lance_core::Error) -> bool {
        self.rewrite.get().is_none()
            && self.reserve.published_record.get().is_none()
            && self.reserve.published_head.get().is_none()
            && matches!(error.find_root(), lance_core::Error::Wrapped { error, .. } if error.is::<SupersededReservation>())
    }

    fn check_head(&self) -> BoxFuture<'_, lance_core::Result<()>> {
        Box::pin(async move {
            self.control
                .check_admission()
                .map_err(|error| to_engine_error(LanceManifestError::Budget(error)))?;
            let handler = self.active();
            let expected = handler
                .attempt
                .as_ref()
                .ok_or_else(|| lance_core::Error::prerequisite_failed("compaction stage has no bound request"))?;
            let head = handler.adapter.head().await.map_err(to_engine_error)?;
            if self.rewrite.get().is_none() && SupersededReservation::input_advanced(&head, &expected.parts.expected_head) {
                return Err(SupersededReservation::wrap(LanceManifestError::ExpectedHeadConflict));
            }
            if head.expected_head() != expected.parts.expected_head {
                return Err(to_engine_error(LanceManifestError::ExpectedHeadConflict));
            }
            Ok(())
        })
    }
}

#[async_trait]
impl<B: TableCatalogObjectBackend> CommitHandler for CompactionCommitHandler<B> {
    fn is_version_not_found_definitive(&self) -> bool {
        self.active().is_version_not_found_definitive()
    }

    async fn resolve_latest_location(&self, base: &Path, store: &ObjectStore) -> lance_core::Result<ManifestLocation> {
        self.check_head().await?;
        self.active().resolve_latest_location(base, store).await
    }
    async fn resolve_version_location(
        &self,
        base: &Path,
        version: u64,
        store: &dyn ObjectStoreTrait,
    ) -> lance_core::Result<ManifestLocation> {
        self.active().resolve_version_location(base, version, store).await
    }

    async fn version_exists(
        &self,
        base: &Path,
        version: u64,
        store: &dyn ObjectStoreTrait,
        scheme: ManifestNamingScheme,
    ) -> lance_core::Result<bool> {
        self.active().version_exists(base, version, store, scheme).await
    }

    fn list_detached_manifest_locations<'a>(
        &self,
        base: &Path,
        store: &'a ObjectStore,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.active().list_detached_manifest_locations(base, store)
    }

    fn list_manifest_locations<'a>(
        &self,
        base: &Path,
        store: &'a ObjectStore,
        descending: bool,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.active().list_manifest_locations(base, store, descending)
    }

    fn list_manifest_locations_since<'a>(
        &self,
        base: &Path,
        store: &'a ObjectStore,
        since: u64,
    ) -> BoxStream<'a, lance_core::Result<ManifestLocation>> {
        self.active().list_manifest_locations_since(base, store, since)
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base: &Path,
        _store: &ObjectStore,
        writer: ManifestWriter,
        _scheme: ManifestNamingScheme,
        transaction: Option<Transaction>,
    ) -> Result<ManifestLocation, CommitError> {
        use lance_table::format::pb::transaction::Operation;
        self.check_head().await.map_err(CommitError::OtherError)?;
        let reserve = self.rewrite.get().is_none();
        let staged = self
            .active()
            .adapter
            .resolve_staged_transaction(manifest, transaction.as_ref())
            .await
            .map_err(to_commit_error)?;
        match staged.as_ref().and_then(|transaction| transaction.as_pb().operation.as_ref()) {
            Some(Operation::ReserveFragments(reservation)) if reserve && reservation.num_fragments == self.expected_fragments => {
            }
            Some(Operation::Rewrite(_)) if !reserve => {}
            _ => {
                return Err(CommitError::OtherError(lance_core::Error::prerequisite_failed(
                    "unexpected compaction operation or reservation count",
                )));
            }
        }
        let location = self
            .active()
            .publish(manifest, indices, base, writer, transaction)
            .await
            .map_err(|error| match error {
                CommitError::CommitConflict => CommitError::OtherError(to_engine_error(LanceManifestError::ExpectedHeadConflict)),
                error => error,
            })?;
        if reserve {
            let expected_head = self.reserve.published_head.get().cloned().ok_or_else(|| {
                CommitError::OtherError(lance_core::Error::prerequisite_failed("reservation has no exact published head"))
            })?;
            let reserve_attempt =
                self.reserve.attempt.as_ref().ok_or_else(|| {
                    CommitError::OtherError(lance_core::Error::prerequisite_failed("reservation request missing"))
                })?;
            let mut parts = clone_parts(&reserve_attempt.parts);
            parts.expected_head = expected_head;
            parts.commit_id = self.rewrite_id.clone();
            parts.operation = "rewrite".to_owned();
            let next = CatalogCommitHandler {
                adapter: self.reserve.adapter.clone(),
                attempt: Some(ManifestPrepareRequest {
                    parts,
                    index: reserve_attempt.index.clone(),
                }),
                write_metadata: WriteMetadata::default(),
                published: Arc::new(OnceLock::new()),
                published_ann_proof: Arc::new(OnceLock::new()),
                published_head: Arc::new(OnceLock::new()),
                published_record: Arc::new(OnceLock::new()),
                selected: None,
                computation_base: None,
            };
            self.rewrite.set(next).map_err(|_| {
                CommitError::OtherError(lance_core::Error::prerequisite_failed("reservation stage already completed"))
            })?;
        }
        #[cfg(any(test, feature = "test-support"))]
        if reserve && let Some(pause) = self.after_reserve.get() {
            pause.entered.notify_one();
            if let Some(context) = pause.fault_context.get() {
                if let Some(probe) = crate::fault_test::hit(
                    context.instance_id,
                    &context.resource,
                    crate::fault_test::FaultPoint::CompactionReserved,
                ) {
                    match (self.reserve.published_head.get(), self.reserve.published_record.get()) {
                        (Some(head), Some(record)) => {
                            let mut observation = context.observation.clone();
                            observation.published_head = Some(head.into());
                            observation.reservation_record = Some(record.clone());
                            probe.pause(observation).await;
                        }
                        _ => probe.observation_failed(),
                    }
                }
            } else {
                pause.release.notified().await;
            }
        }
        Ok(location)
    }
    async fn delete(&self, _: &Path) -> lance_core::Result<()> {
        Err(lance_core::Error::not_supported("compaction cannot delete Dataset files"))
    }

    async fn forget_version(&self, base: &Path, version: u64, identity: &str) -> lance_core::Result<()> {
        self.active().forget_version(base, version, identity).await
    }
}

impl<B: TableCatalogObjectBackend> AdapterState<B> {
    fn validate_maintenance_base<'a>(
        &'a self,
        request: &'a ManifestPrepareRequest,
        candidate: &'a Manifest,
        indices: &'a [IndexMetadata],
        transaction: &'a Transaction,
        allow_activation: bool,
    ) -> BoxFuture<'a, Result<(), LanceManifestError>> {
        Box::pin(async move {
            use lance_table::transaction::Operation;
            let transaction = lance_table::transaction::Transaction::try_from(transaction.as_pb().clone())
                .map_err(|source| LanceManifestError::engine("decode maintenance transaction", source))?;
            let expected = &request.parts.expected_head;
            let text_change = matches!(request.parts.operation.as_str(), "text-build" | "update-metadata-configuration");
            if !text_change
                && !matches!(
                    transaction.operation,
                    Operation::CreateIndex { .. } | Operation::ReserveFragments { .. } | Operation::Rewrite { .. }
                )
            {
                return Ok(());
            }
            let base = self
                .validate_reference(
                    expected.metadata().ok_or(LanceManifestError::ReferenceMismatch {
                        reason: "maintenance base is absent",
                    })?,
                    expected.format_descriptor().ok_or(LanceManifestError::ReferenceMismatch {
                        reason: "maintenance descriptor is absent",
                    })?,
                )
                .await?;
            let base_descriptor =
                self.descriptor(expected.format_descriptor().ok_or(LanceManifestError::ReferenceMismatch {
                    reason: "maintenance descriptor is absent",
                })?)?;
            if text_change {
                let mut index = base_descriptor.index_for_version(&self.index);
                let source = base.manifest();
                let invalid = || LanceManifestError::ReferenceMismatch {
                    reason: "text change differs from its source version",
                };
                let metadata_only = matches!(transaction.operation, Operation::UpdateConfig { .. });
                if transaction.read_version != source.version
                    || candidate.schema != source.schema
                    || candidate.config != source.config
                    || candidate.data_storage_format != source.data_storage_format
                    || (metadata_only
                        && (candidate.fragments != source.fragments
                            || candidate.max_fragment_id != source.max_fragment_id
                            || !persisted_indices_match(base.indices(), indices)))
                {
                    return Err(invalid());
                }
                if request.parts.operation == "text-build" {
                    let build = index.search.build.as_ref().ok_or_else(invalid)?;
                    let pending = |manifest: &Manifest| {
                        manifest
                            .fragments
                            .iter()
                            .filter(|f| f.id <= build.max_fragment_id)
                            .try_fold(0usize, |sum, f| sum.checked_add(f.num_rows()?))
                            .ok_or_else(invalid)
                    };
                    let remaining = pending(source)?;
                    if (remaining == 0 && !metadata_only)
                        || (remaining > 0
                            && (!matches!(transaction.operation, Operation::Update { .. }) || pending(candidate)? >= remaining))
                    {
                        return Err(invalid());
                    }
                    index.search = index.search.after_batch(remaining == 0)?;
                } else {
                    if !metadata_only {
                        return Err(invalid());
                    }
                    let binding = candidate
                        .table_metadata
                        .get(super::manifest::VECTOR_BINDING_KEY)
                        .ok_or_else(invalid)?;
                    let fields = serde_json::from_str::<super::manifest::VectorManifestBindingV1>(binding)?
                        .search
                        .fields;
                    let id = uuid::Uuid::parse_str(request.parts.commit_id.as_str()).map_err(|_| invalid())?;
                    index.search = index.search.updated(fields, id, source)?;
                }
                let expected_binding = super::manifest::manifest_metadata(&self.resource, &index)?;
                let inverted_key = super::inverted::coverage::VECTOR_INVERTED_INDEX_KEY;
                if candidate.table_metadata.get(super::manifest::VECTOR_BINDING_KEY)
                    != expected_binding.get(super::manifest::VECTOR_BINDING_KEY)
                    || candidate
                        .table_metadata
                        .keys()
                        .any(|key| key != super::manifest::VECTOR_BINDING_KEY && key != inverted_key)
                {
                    return Err(invalid());
                }
                let candidate_inv = super::inverted::InvertedIndexManifest::decode_from_manifest(
                    candidate,
                    Some(&self.resource),
                    Some(&index.search),
                )?;
                let expected_plan = super::inverted::coverage::plan_inverted_coverage_transition(
                    base.inverted(),
                    Some(base_descriptor.search()),
                    &base.manifest().fragments,
                    &index.search,
                    &candidate.fragments,
                    allow_activation,
                )?;
                if !expected_inverted_plan_matches_candidate(&expected_plan, &candidate_inv) {
                    return Err(invalid());
                }
                return Ok(());
            }
            let base_search = base_descriptor.search();
            let inverted_key = super::inverted::coverage::VECTOR_INVERTED_INDEX_KEY;
            let metadata_valid = candidate.table_metadata.get(super::manifest::VECTOR_BINDING_KEY)
                == base.manifest().table_metadata.get(super::manifest::VECTOR_BINDING_KEY)
                && candidate
                    .table_metadata
                    .keys()
                    .all(|key| base.manifest().table_metadata.contains_key(key) || key == inverted_key);
            if candidate.schema != base.manifest().schema
                || !metadata_valid
                || candidate.config != base.manifest().config
                || candidate.data_storage_format != base.manifest().data_storage_format
            {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "maintenance changed schema, binding or configuration",
                });
            }
            let candidate_inv =
                super::inverted::InvertedIndexManifest::decode_from_manifest(candidate, Some(&self.resource), Some(base_search))?;
            let expected_plan = super::inverted::coverage::plan_inverted_coverage_transition(
                base.inverted(),
                Some(base_search),
                &base.manifest().fragments,
                base_search,
                &candidate.fragments,
                allow_activation,
            )?;
            if !expected_inverted_plan_matches_candidate(&expected_plan, &candidate_inv) {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "maintenance inverted index coverage differs from planned transition",
                });
            }
            super::files::validate_indices(indices, candidate, &self.index)?;
            match &transaction.operation {
                Operation::CreateIndex {
                    new_indices,
                    removed_indices,
                } => {
                    let mut expected_final: Vec<IndexMetadata> = base
                        .indices()
                        .iter()
                        .filter(|existing| {
                            !removed_indices.iter().any(|removed| removed.uuid == existing.uuid)
                                && !new_indices.iter().any(|created| created.uuid == existing.uuid)
                        })
                        .cloned()
                        .collect();
                    expected_final.extend(new_indices.iter().cloned());
                    if transaction.read_version != base.manifest().version
                        || candidate.fragments != base.manifest().fragments
                        || candidate.max_fragment_id != base.manifest().max_fragment_id
                        || new_indices.is_empty()
                        || !(1..=2).contains(&indices.len())
                        || removed_indices.iter().any(|removed| {
                            !base.indices().iter().any(|existing| {
                                persisted_indices_match(std::slice::from_ref(existing), std::slice::from_ref(removed))
                            })
                        })
                        || !persisted_indices_match(&expected_final, indices)
                    {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "index transaction differs from its complete computation base",
                        });
                    }
                    for created in new_indices {
                        let current = indices.iter().find(|index| index.uuid == created.uuid).ok_or(
                            LanceManifestError::ReferenceMismatch {
                                reason: "created index is absent from manifest",
                            },
                        )?;
                        let coverage = current
                            .fragment_bitmap
                            .as_ref()
                            .ok_or(LanceManifestError::ReferenceMismatch {
                                reason: "index coverage absent",
                            })?;
                        if current.dataset_version != transaction.read_version
                            || coverage.len() != base.manifest().fragments.len() as u64
                            || base
                                .manifest()
                                .fragments
                                .iter()
                                .any(|fragment| !coverage.contains(fragment.id as u32))
                        {
                            return Err(LanceManifestError::ReferenceMismatch {
                                reason: "index coverage differs from the exact indexed snapshot",
                            });
                        }
                    }
                }
                Operation::ReserveFragments { num_fragments } => {
                    // Shared Lance sessions retain `CreateIndex` metadata with nanosecond `created_at`,
                    // whereas persisted manifest protobufs store millisecond precision.
                    if transaction.read_version != base.manifest().version
                        || candidate.fragments != base.manifest().fragments
                        || !persisted_indices_match(indices, base.indices())
                        || base.manifest().max_fragment_id.unwrap_or(0).checked_add(*num_fragments) != candidate.max_fragment_id
                    {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "fragment reservation changed the computation base",
                        });
                    }
                }
                Operation::Rewrite { .. } => {
                    let Some(reservation) = base.transaction() else {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "rewrite has no committed reservation",
                        });
                    };
                    let Some(lance_table::format::pb::transaction::Operation::ReserveFragments(reservation_count)) =
                        &reservation.operation
                    else {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "rewrite predecessor is not a reservation",
                        });
                    };
                    if transaction.read_version != reservation.read_version
                        || transaction.read_version.checked_add(2) != Some(candidate.version)
                        || candidate.max_fragment_id != base.manifest().max_fragment_id
                    {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "rewrite changed the original read version or reservation",
                        });
                    }
                    let (original_reference, original_descriptor) = self.committed_version(transaction.read_version).await?;
                    let original = self.validate_reference(&original_reference, &original_descriptor).await?;
                    let proto = lance_table::format::pb::Transaction::try_from(&transaction)
                        .map_err(|source| LanceManifestError::engine("encode maintenance transaction", source))?;
                    let Some(lance_table::format::pb::transaction::Operation::Rewrite(rewrite)) = proto.operation else {
                        return Err(LanceManifestError::CorruptManifest {
                            reason: "rewrite encoding differs",
                        });
                    };
                    let old_max = original.manifest().max_fragment_id.unwrap_or(0);
                    let mut removed = std::collections::BTreeSet::new();
                    let mut added = std::collections::BTreeSet::new();
                    for group in &rewrite.groups {
                        for old in &group.old_fragments {
                            if !removed.insert(old.id)
                                || !original
                                    .manifest()
                                    .fragments
                                    .iter()
                                    .any(|fragment| lance_table::format::pb::DataFragment::from(fragment) == *old)
                            {
                                return Err(LanceManifestError::ReferenceMismatch {
                                    reason: "rewrite source differs from original snapshot",
                                });
                            }
                        }
                        for new in &group.new_fragments {
                            if !added.insert(new.id)
                                || new.id <= u64::from(old_max)
                                || new.id > u64::from(candidate.max_fragment_id.unwrap_or(0))
                            {
                                return Err(LanceManifestError::ReferenceMismatch {
                                    reason: "rewrite output is outside its reservation",
                                });
                            }
                        }
                    }
                    if added.len() as u64 != u64::from(reservation_count.num_fragments) {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "rewrite output count differs from reservation",
                        });
                    }
                    let expected = original
                        .manifest()
                        .fragments
                        .iter()
                        .filter(|fragment| !removed.contains(&fragment.id));
                    if expected
                        .clone()
                        .any(|fragment| !candidate.fragments.iter().any(|current| current == fragment))
                        || candidate.fragments.len() != expected.count() + added.len()
                    {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "rewrite changed surviving fragments",
                        });
                    }
                    if indices.len() != original.indices().len() || rewrite.rewritten_indices.len() > indices.len() {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "rewrite changed the logical index set",
                        });
                    }
                    for previous in original.indices() {
                        let remap = rewrite.rewritten_indices.iter().find(|remap| {
                            remap.old_id.as_ref().and_then(|id| uuid::Uuid::try_from(id).ok()) == Some(previous.uuid)
                        });
                        let expected_id = remap
                            .map(|remap| remap.new_id.as_ref().and_then(|id| uuid::Uuid::try_from(id).ok()))
                            .unwrap_or(Some(previous.uuid))
                            .ok_or(LanceManifestError::ReferenceMismatch {
                                reason: "rewrite remap identity is absent",
                            })?;
                        let current = indices.iter().find(|index| index.uuid == expected_id).ok_or(
                            LanceManifestError::ReferenceMismatch {
                                reason: "rewritten index is absent",
                            },
                        )?;
                        if current.name != previous.name
                            || current.fields != previous.fields
                            || current.index_version != previous.index_version
                            || current.index_details != previous.index_details
                        {
                            return Err(LanceManifestError::ReferenceMismatch {
                                reason: "rewrite changed index parameters",
                            });
                        }
                        if let Some(remap) = remap {
                            let file_table = current.files.as_ref().ok_or(LanceManifestError::ReferenceMismatch {
                                reason: "rewritten index file table absent",
                            })?;
                            if remap.new_index_files.len() != file_table.len()
                                || remap.new_index_files.iter().any(|file| {
                                    !file_table
                                        .iter()
                                        .any(|current| current.path == file.path && current.size_bytes == file.size_bytes)
                                })
                            {
                                return Err(LanceManifestError::ReferenceMismatch {
                                    reason: "rewrite index file table differs",
                                });
                            }
                            let mut coverage = previous
                                .fragment_bitmap
                                .clone()
                                .ok_or(LanceManifestError::ReferenceMismatch {
                                    reason: "original coverage absent",
                                })?;
                            for group in &rewrite.groups {
                                if group
                                    .old_fragments
                                    .iter()
                                    .any(|fragment| coverage.contains(fragment.id as u32))
                                {
                                    for old in &group.old_fragments {
                                        coverage.remove(old.id as u32);
                                    }
                                    for new in &group.new_fragments {
                                        coverage.insert(new.id as u32);
                                    }
                                }
                            }
                            if current.fragment_bitmap.as_ref() != Some(&coverage) {
                                return Err(LanceManifestError::ReferenceMismatch {
                                    reason: "remapped coverage differs from rewrite",
                                });
                            }
                        } else if !persisted_indices_match(std::slice::from_ref(current), std::slice::from_ref(previous)) {
                            return Err(LanceManifestError::ReferenceMismatch {
                                reason: "unchanged index differs from original",
                            });
                        }
                    }
                    let original_descriptor_decoded = self.descriptor(&original_descriptor)?;
                    let original_search = original_descriptor_decoded.search();
                    if original_search != base_search {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "rewrite search configuration differs from reservation",
                        });
                    }
                    let candidate_inv = super::inverted::InvertedIndexManifest::decode_from_manifest(
                        candidate,
                        Some(&self.resource),
                        Some(original_search),
                    )?;
                    let expected_plan = super::inverted::coverage::plan_inverted_coverage_transition(
                        original.inverted(),
                        Some(original_search),
                        &original.manifest().fragments,
                        original_search,
                        &candidate.fragments,
                        allow_activation || base.inverted().is_some(),
                    )?;
                    if !expected_inverted_plan_matches_candidate(&expected_plan, &candidate_inv) {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "rewrite inverted index coverage differs from compacted fragments",
                        });
                    }
                }
                _ => {}
            }
            Ok(())
        })
    }
}

fn expected_inverted_plan_matches_candidate(
    expected_plan: &Option<super::inverted::coverage::PlannedInvertedCoverageTransition>,
    candidate_inv: &Option<super::inverted::InvertedIndexManifest>,
) -> bool {
    match (expected_plan, candidate_inv) {
        (None, None) => true,
        (Some(plan), Some(inv)) => {
            let expected_artifact_count =
                plan.reused_artifacts.len() + plan.pending_fragments.iter().map(|p| p.fields.len()).sum::<usize>();
            inv.next_config_version == plan.next_config_version
                && inv.fields == plan.fields
                && inv.artifacts.len() == expected_artifact_count
                && plan
                    .reused_artifacts
                    .iter()
                    .all(|reused| inv.artifact_for(&reused.field_name, reused.fragment_id) == Some(reused))
                && plan.pending_fragments.iter().all(|pending| {
                    pending
                        .fields
                        .iter()
                        .all(|field| inv.artifact_for(&field.field_name, pending.fragment.id).is_some())
                })
        }
        _ => false,
    }
}

impl<B: TableCatalogObjectBackend> LanceManifestAdapter<B> {
    pub fn execute_maintenance<'a>(
        &'a self,
        work: crate::table_catalog::VectorMaintenanceWork,
        control: crate::table_catalog::VectorMaintenanceControl,
    ) -> BoxFuture<
        'a,
        Result<crate::table_catalog::VectorMaintenanceExecutionOutcome, crate::table_catalog::VectorMaintenanceExecutionError>,
    > {
        Box::pin(async move {
            use crate::table_catalog::*;
            control.check_admission()?;
            let dispatch = control.dispatch_guard()?;
            dispatch.check_held()?;
            let job = work.snapshot().job();
            if work.lease() != dispatch.lease() || job.resource().identity()? != self.inner.resource {
                return Err(
                    TableCatalogStoreError::Conflict("maintenance work differs from the admitted Lance resource".into()).into(),
                );
            }
            let guard = self
                .inner
                .guard
                .as_ref()
                .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance requires a Catalog guard".into()))?;
            let observed = self.inner.catalog.read_vector_maintenance_resource_with_guard(guard).await?;
            if observed.head() != job.input().base_head().as_ref() {
                return Ok(VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::ResourceChanged,
                });
            }
            let stage = *job
                .kind()
                .engine_stages()
                .first()
                .ok_or_else(|| TableCatalogStoreError::Invalid("Lance compute requires an engine job".into()))?;
            if job.kind().is_performance_optimization() && self.inner.index.search.build.is_some() {
                return self
                    .maintenance_no_work(&work, VectorMaintenanceNoWorkReason::NoCandidates)
                    .await;
            }
            if self
                .inner
                .catalog
                .read_vector_maintenance_stage_commit(dispatch, work.snapshot(), stage)
                .await?
                .is_some()
            {
                return Ok(VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::UnknownOutcome,
                });
            }
            let base_record = job
                .input()
                .base_head()
                .as_ref()
                .ok_or_else(|| TableCatalogStoreError::Invalid("compute job has no original head".into()))?;
            let head = CatalogHead::from_maintenance_snapshot(job.resource(), base_record)?;
            let request = self
                .maintenance_stage_request(work.snapshot(), stage, head.expected_head())
                .map_err(maintenance_execution_error)?;
            self.inner
                .objects
                .set_maintenance_control(control.clone())
                .map_err(maintenance_execution_error)?;
            let candidate_key = self
                .maintenance_stage_candidate_key(&request)
                .map_err(maintenance_execution_error)?;
            if self
                .inner
                .objects
                .discover_exact_candidate(&candidate_key)
                .await
                .map_err(maintenance_execution_error)?
                .is_some()
            {
                return Ok(VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::UnknownOutcome,
                });
            }
            let Some(snapshot) = self
                .open_write_base(self.inner.objects.access(), &request, None)
                .await
                .map_err(maintenance_execution_error)?
            else {
                return Ok(VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::Conflict,
                });
            };
            let outcome = match job.kind() {
                VectorMaintenanceKind::TextBuild => {
                    let handler = self
                        .build_text_batch(snapshot, request)
                        .await
                        .map_err(maintenance_execution_error)?;
                    let result = self
                        .maintenance_stage_result(&work, &control, stage, base_record.clone(), &handler)
                        .await?;
                    control.record_completed_batch(VectorMaintenanceTaskType::TextBuild);
                    vec![result]
                }
                VectorMaintenanceKind::AnnBuild => {
                    #[cfg(any(test, feature = "test-support"))]
                    let fault_context =
                        self.maintenance_fault_context(&request, snapshot.info.manifest_version, job, "ann-build");
                    let handler = Arc::new(self.handler(Some(request)));
                    let operation =
                        dataset::build_ann_with_kinds(snapshot.dataset.clone(), &self.inner.index, handler.clone(), &control);
                    #[cfg(any(test, feature = "test-support"))]
                    let operation = crate::fault_test::with_ann_context(fault_context, operation);
                    match operation.await {
                        Ok(None) => {
                            return self
                                .maintenance_no_work(&work, VectorMaintenanceNoWorkReason::NoCandidates)
                                .await;
                        }
                        Ok(Some((_, built_kinds))) => {
                            let result = self
                                .maintenance_stage_result(&work, &control, "ann-build", base_record.clone(), &handler)
                                .await?;
                            control.record_completed_batch(VectorMaintenanceTaskType::AnnBuild);
                            for kind in built_kinds {
                                control.record_index_build_completed(kind);
                            }
                            vec![result]
                        }
                        Err(error) => return Err(maintenance_execution_error(error)),
                    }
                }
                VectorMaintenanceKind::Compaction => {
                    let options = dataset::compaction_options();
                    let Some(task) = plan_bounded_compaction_task(&snapshot.dataset).await? else {
                        return self
                            .maintenance_no_work(&work, VectorMaintenanceNoWorkReason::NoCandidates)
                            .await;
                    };
                    control.check_admission()?;
                    let result = task.execute(&snapshot.dataset).await.map_err(maintenance_execution_error)?;
                    if result.read_version != snapshot.info.manifest_version {
                        return Err(maintenance_execution_error(LanceManifestError::ReferenceMismatch {
                            reason: "compaction result changed the original version",
                        }));
                    }
                    let results = vec![result];
                    let expected_fragments = results
                        .iter()
                        .try_fold(0u32, |sum, result| sum.checked_add(u32::try_from(result.new_fragments.len()).ok()?))
                        .ok_or_else(|| {
                            maintenance_execution_error(LanceManifestError::CorruptManifest {
                                reason: "compaction fragment reservation overflowed",
                            })
                        })?;
                    #[cfg(any(test, feature = "test-support"))]
                    let fault_context = {
                        let mut context =
                            self.maintenance_fault_context(&request, snapshot.info.manifest_version, job, "reserve-fragments");
                        context.observation.fragment_ids = results
                            .iter()
                            .flat_map(|result| result.original_fragments.iter().map(|fragment| fragment.id))
                            .collect();
                        context
                    };
                    let handler = self.compaction_handler(
                        request,
                        vector_maintenance_stage_commit_id(*job.job_id(), *job.attempt(), "rewrite")?,
                        expected_fragments,
                        control.clone(),
                    );
                    #[cfg(any(test, feature = "test-support"))]
                    handler.pause_after_reserve().fault_context.get_or_init(|| fault_context);
                    let mut dataset = self
                        .open_for_compaction(snapshot.info.manifest_version, handler.clone())
                        .await
                        .map_err(maintenance_execution_error)?;
                    control.check_admission()?;
                    if let Err(error) = lance::dataset::optimize::commit_compaction(
                        &mut dataset,
                        results,
                        Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
                        &options,
                    )
                    .await
                    {
                        if handler.reservation_superseded(&error) {
                            return Ok(VectorMaintenanceExecutionOutcome::Unknown {
                                reason: VectorMaintenanceFailureCode::Conflict,
                            });
                        }
                        return Err(maintenance_execution_error(error));
                    }
                    let reserve = self
                        .maintenance_stage_result(&work, &control, "reserve-fragments", base_record.clone(), &handler.reserve)
                        .await?;
                    let rewrite = handler.rewrite.get().ok_or_else(|| {
                        maintenance_execution_error(LanceManifestError::ReferenceMismatch {
                            reason: "compaction omitted the rewrite stage",
                        })
                    })?;
                    let reserve_head = handler.reserve.published_record.get().cloned().ok_or_else(|| {
                        maintenance_execution_error(LanceManifestError::ReferenceMismatch {
                            reason: "compaction omitted the reservation head",
                        })
                    })?;
                    let rewritten = self
                        .maintenance_stage_result(&work, &control, "rewrite", reserve_head, rewrite)
                        .await?;
                    control.record_completed_batch(VectorMaintenanceTaskType::Compaction);
                    vec![reserve, rewritten]
                }
                _ => unreachable!(),
            };
            let commit_refs = outcome.iter().filter_map(|stage| stage.commit_ref().clone()).collect();
            let result = VectorMaintenanceResultV1::try_for_work(
                &work,
                VectorMaintenanceResultEffect::Published,
                outcome,
                commit_refs,
                Vec::new(),
                Vec::new(),
                None,
            )?;
            Ok(VectorMaintenanceExecutionOutcome::Completed {
                result: Box::new(result),
            })
        })
    }

    fn maintenance_no_work<'a>(
        &'a self,
        work: &'a crate::table_catalog::VectorMaintenanceWork,
        reason: crate::table_catalog::VectorMaintenanceNoWorkReason,
    ) -> BoxFuture<
        'a,
        Result<crate::table_catalog::VectorMaintenanceExecutionOutcome, crate::table_catalog::VectorMaintenanceExecutionError>,
    > {
        Box::pin(async move {
            use crate::table_catalog::*;
            let guard = self
                .inner
                .guard
                .as_ref()
                .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance guard is absent".into()))?;
            let observed = self.inner.catalog.read_vector_maintenance_resource_with_guard(guard).await?;
            if observed.head() != work.snapshot().job().input().base_head().as_ref() {
                return Ok(VectorMaintenanceExecutionOutcome::Unknown {
                    reason: VectorMaintenanceFailureCode::ResourceChanged,
                });
            }
            Ok(VectorMaintenanceExecutionOutcome::NoWork {
                observed: Box::new(observed),
                reason,
            })
        })
    }

    fn maintenance_stage_result<'a>(
        &'a self,
        work: &'a crate::table_catalog::VectorMaintenanceWork,
        control: &'a crate::table_catalog::VectorMaintenanceControl,
        stage: &'a str,
        expected: crate::table_catalog::VectorMaintenanceHeadV1,
        handler: &'a CatalogCommitHandler<B>,
    ) -> BoxFuture<
        'a,
        Result<crate::table_catalog::VectorMaintenanceStageResultV1, crate::table_catalog::VectorMaintenanceExecutionError>,
    > {
        Box::pin(async move {
            use crate::table_catalog::*;
            let published = handler
                .published
                .get()
                .ok_or_else(|| TableCatalogStoreError::Invalid("stage returned without publication".into()))?;
            let (log, reference) = self
                .inner
                .catalog
                .read_vector_maintenance_stage_commit(control.dispatch_guard()?, work.snapshot(), stage)
                .await?
                .ok_or_else(|| TableCatalogStoreError::Unavailable("published stage log is absent".into()))?;
            if log.status != CommitLogStatus::Committed || log.new_metadata_location != published.reference.object_key().as_str()
            {
                return Err(TableCatalogStoreError::Unavailable("stage log does not prove the publication".into()).into());
            }
            control.record_manifest_version(published.manifest_version);
            if let Some(published_head) = handler.published_record.get() {
                control.record_published_generation(*published_head.generation());
            }
            let reference = if *work.snapshot().job().kind() == VectorMaintenanceKind::TextBuild {
                if let (Some(previous), Some(next)) = (&self.inner.index.search.build, &published.index.search.build)
                    && previous.id == next.id
                    && previous.completed_batches.checked_add(1) == Some(next.completed_batches)
                {
                    control.record_text_progress(next.id, next.completed_batches);
                }
                if self.inner.index.search.build.is_some() && published.index.search.build.is_none() {
                    control.record_index_build_completed(VectorIndexKind::FullText);
                }
                // Bucket retirement verifies this attempt's canonical commit log path.
                reference
            } else {
                self.inner
                    .catalog
                    .copy_vector_maintenance_source_with_guard(control.dispatch_guard()?, &reference)
                    .await?
            };
            Ok(VectorMaintenanceStageResultV1::try_new(
                stage.to_owned(),
                work.snapshot().job().stage_commit_id(stage)?,
                Some(expected),
                Some((&published.reference).into()),
                VectorMaintenanceStageOutcome::Committed,
                Some((&reference).into()),
            )?)
        })
    }
}

fn maintenance_execution_error(error: impl Into<DatasetError>) -> crate::table_catalog::VectorMaintenanceExecutionError {
    use crate::table_catalog::{
        VectorMaintenanceBudgetError::{Exceeded, Stopped, Unavailable},
        VectorMaintenanceFailureCode,
    };

    let error = error.into();
    // Lance can return an admission stop or budget rejection through the managed object store.
    // Inspect the typed cause rather than interpreting engine error messages.
    let root: &(dyn std::error::Error + 'static) = &error;
    let mut stopped = false;
    let mut capacity_exceeded = false;
    for cause in std::iter::successors(Some(root), |cause| cause.source()) {
        if matches!(cause.downcast_ref::<DatasetError>(), Some(DatasetError::Budget(Stopped)))
            || matches!(cause.downcast_ref::<LanceManifestError>(), Some(LanceManifestError::Budget(Stopped)))
            || matches!(cause.downcast_ref::<crate::table_catalog::VectorMaintenanceBudgetError>(), Some(Stopped))
        {
            stopped = true;
            break;
        }
        if matches!(
            cause.downcast_ref::<DatasetError>(),
            Some(DatasetError::Budget(Unavailable | Exceeded { .. }))
        ) || matches!(
            cause.downcast_ref::<LanceManifestError>(),
            Some(LanceManifestError::Budget(Unavailable | Exceeded { .. }))
        ) || matches!(
            cause.downcast_ref::<crate::table_catalog::VectorMaintenanceBudgetError>(),
            Some(Unavailable | Exceeded { .. })
        ) {
            capacity_exceeded = true;
        }
    }
    let category = if error.is_definite_conflict() {
        VectorMaintenanceFailureCode::Conflict
    } else if stopped {
        return Stopped.into();
    } else if capacity_exceeded {
        VectorMaintenanceFailureCode::CapacityExceeded
    } else {
        VectorMaintenanceFailureCode::UnknownOutcome
    };
    crate::table_catalog::VectorMaintenanceExecutionError::Executor {
        category,
        source: Box::new(error),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ReferenceClosure {
    Committed,
    Candidate,
    #[cfg(any(test, feature = "test-support"))]
    SdkFaultReceipt,
}

impl<B: TableCatalogObjectBackend> LanceManifestAdapter<B> {
    /// Parse every retained committed snapshot and the exact selected root before producing GC evidence.
    pub fn collect_references<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
    ) -> BoxFuture<'a, Result<Vec<CatalogMetadataRef>, LanceManifestError>> {
        Box::pin(async move {
            // The returned plain evidence is retained by the caller's proof reservation.
            // This separate reservation covers map nodes, path clones and serialization during construction.
            let _construction_memory = self.inner.objects.budget_memory(64 * 1024 * 1024)?;
            let mut roots = if let Some(guard) = &self.inner.guard {
                let history = self.inner.catalog.read_vector_maintenance_history_with_guard(guard).await?;
                history.into_iter().map(|version| version.into_manifest()).collect::<Vec<_>>()
            } else {
                self.inner.committed_versions_since(None).await?
            };
            if !roots.iter().any(|(root, _)| root == reference) {
                roots.push((reference.clone(), descriptor.clone()));
            }
            self.collect_gc_reference_roots(roots, ReferenceClosure::Committed).await
        })
    }

    /// Reuse the guarded GC snapshot already validated by the planner.
    pub fn collect_history_references(
        &self,
        history: Vec<crate::table_catalog::CatalogCommittedVersion>,
    ) -> BoxFuture<'_, Result<Vec<CatalogMetadataRef>, LanceManifestError>> {
        Box::pin(async move {
            let _construction_memory = self.inner.objects.budget_memory(64 * 1024 * 1024)?;
            let roots = history.into_iter().map(|version| version.into_manifest()).collect();
            self.collect_gc_reference_roots(roots, ReferenceClosure::Committed).await
        })
    }

    /// Include the exact candidate and its native original-base dependencies for unresolved GC evidence.
    pub fn collect_candidate_references<'a>(
        &'a self,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
    ) -> BoxFuture<'a, Result<Vec<CatalogMetadataRef>, LanceManifestError>> {
        async move {
            let _construction_memory = self.inner.objects.budget_memory(64 * 1024 * 1024)?;
            self.collect_gc_reference_roots(vec![(reference.clone(), descriptor.clone())], ReferenceClosure::Candidate)
                .await
        }
        .boxed()
    }

    fn collect_gc_reference_roots<'a>(
        &'a self,
        roots: Vec<(CatalogMetadataRef, CatalogFormatDescriptor)>,
        purpose: ReferenceClosure,
    ) -> BoxFuture<'a, Result<Vec<CatalogMetadataRef>, LanceManifestError>> {
        Box::pin(async move {
            let max_references = crate::table_catalog::VECTOR_RETIREMENT_MAX_REFERENCES;
            // The per-manifest limit protects the native decoder. The live
            // closure is charged by bytes as identities are inserted.
            let mut closure = ReferenceSet::default();
            let mut roots = VecDeque::from(roots);
            let mut first = true;
            while let Some((reference, descriptor)) = roots.pop_front() {
                let validated = self
                    .inner
                    .validate_reference_with_gc_limit(&reference, &descriptor, Some(max_references))
                    .await?;
                if purpose != ReferenceClosure::Committed && first {
                    first = false;
                    if let Some(transaction) = validated.transaction().filter(|transaction| transaction.read_version > 0) {
                        let mut required = vec![transaction.read_version];
                        if matches!(transaction.operation, Some(lance_table::format::pb::transaction::Operation::Rewrite(_))) {
                            required.push(validated.manifest().version - 1);
                        }
                        let guard = self.inner.guard.as_ref().ok_or(LanceManifestError::ResourceMismatch {
                            reason: "candidate evidence requires a real Catalog guard",
                        })?;
                        let history = self.inner.catalog.read_vector_maintenance_history_with_guard(guard).await?;
                        for version in required {
                            let mut found = None;
                            for previous in &history {
                                if self.inner.descriptor(previous.format_descriptor())?.manifest_version() == version {
                                    if found.is_some() {
                                        return Err(LanceManifestError::ReferenceMismatch {
                                            reason: "candidate source has competing committed manifests",
                                        });
                                    }
                                    found = Some((previous.metadata().clone(), previous.format_descriptor().clone()));
                                }
                            }
                            roots.push_back(found.ok_or(LanceManifestError::VersionNotCommitted { version })?);
                        }
                    }
                }
                let mut files = super::files::manifest_objects(validated.manifest(), &self.inner.resource)?;
                files.extend(super::files::index_references(validated.indices(), &self.inner.resource)?);
                files.extend(super::files::inverted_references(
                    validated.inverted(),
                    validated.manifest(),
                    &self.inner.resource,
                )?);
                let mut unhashed = Vec::with_capacity(files.len());
                for file in files {
                    if let Some(previous) = closure.entries.get(file.key.as_str()) {
                        let identity = self.inner.objects.bound_data_identity(&file.key)?;
                        let metadata = self.inner.objects.bound_data_metadata(&file.key)?;
                        if previous.body_revision() != Some(identity.body_revision())
                            || previous.content_length() != metadata.size
                            || previous.etag() != metadata.etag.as_deref()
                        {
                            return Err(LanceManifestError::ReferenceMismatch {
                                reason: "reference closure has competing object identities",
                            });
                        }
                    } else {
                        unhashed.push(file);
                    }
                }
                let references = stream::iter(unhashed)
                    .map(|file| async move {
                        #[cfg(any(test, feature = "test-support"))]
                        if purpose == ReferenceClosure::SdkFaultReceipt {
                            return self.inner.objects.sdk_receipt_data_reference(&file.key).await;
                        }
                        self.inner.objects.gc_data_reference(&file.key)
                    })
                    .buffer_unordered(self.inner.limits.max_concurrent_reads.get());
                futures::pin_mut!(references);
                closure.insert(reference)?;
                while let Some(reference) = references.next().await {
                    closure.insert(reference?)?;
                }
            }
            self.inner.check_guard()?;
            Ok(closure.entries.into_values().collect())
        })
    }

    /// Validate an exact Catalog log candidate, including mutations that preserve the Dataset head.
    pub fn prepare_exact_catalog_candidate<'a>(
        &'a self,
        request: ManifestPrepareRequest,
        reference: &'a CatalogMetadataRef,
        descriptor: &'a CatalogFormatDescriptor,
    ) -> BoxFuture<'a, Result<PreparedCatalogCommit, LanceManifestError>> {
        Box::pin(async move {
            self.inner.check_request(&request)?;
            let unchanged = request.parts.expected_head.metadata() == Some(reference)
                && request.parts.expected_head.format_descriptor() == Some(descriptor);
            let base_descriptor = request
                .parts
                .expected_head
                .format_descriptor()
                .map(|desc| self.inner.descriptor(desc))
                .transpose()?;
            let text_change = matches!(request.parts.operation.as_str(), "update-metadata-configuration" | "text-build");
            if !text_change
                && let Some(base) = &base_descriptor
                && self.inner.descriptor(descriptor)?.search() != base.search()
            {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "candidate changed the search configuration",
                });
            }
            let (validated, proof) = self
                .inner
                .validate_reference_internal(reference, descriptor, None, !unchanged, base_descriptor.as_ref())
                .await?;
            if !unchanged {
                let version = self.inner.successor_version(&request)?;
                let already_active = base_descriptor.as_ref().is_some_and(|base| base.inverted_index.is_some());
                if already_active && validated.inverted().is_none() {
                    return Err(LanceManifestError::ReferenceMismatch {
                        reason: "recovery cannot remove the inverted manifest",
                    });
                }
                if !self.inner.inverted_index_activation && !already_active && validated.inverted().is_some() {
                    // A worker may be recovering a lost acknowledgement of the first activation.
                    // Only a matching committed version can cross the boundary with activation off.
                    let (published, binding) = self.inner.committed_version(version).await?;
                    if published != *reference || binding != *descriptor {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "first inverted publication requires fleet confirmation",
                        });
                    }
                }
                if validated.manifest().version != version {
                    return Err(LanceManifestError::VersionMismatch {
                        expected: version,
                        actual: validated.manifest().version,
                    });
                }
                super::manifest::validate_manifest_path(
                    &self.inner.resource,
                    reference,
                    version,
                    Some(request.parts.commit_id.as_str()),
                )?;
                let transaction = validated.transaction().cloned().ok_or(LanceManifestError::CorruptManifest {
                    reason: "Dataset recovery candidate has no transaction",
                })?;
                if text_change || super::files::is_maintenance_transaction(&transaction) {
                    let selected = self.inner.descriptor(descriptor)?.index_for_version(&self.inner.index);
                    if validated.format_descriptor(&self.inner.resource, &selected, reference)? != *descriptor {
                        return Err(LanceManifestError::ReferenceMismatch {
                            reason: "maintenance candidate differs from its logged descriptor",
                        });
                    }
                }
                self.inner
                    .validate_maintenance_base(
                        &request,
                        validated.manifest(),
                        validated.indices(),
                        &Transaction::from(transaction),
                        // A logged legacy candidate remains valid after the fleet enables new publications.
                        validated.inverted().is_some(),
                    )
                    .await?;
            }
            let proof = match proof {
                Some(proof) => proof,
                None => {
                    let guard = self.inner.guard.as_ref().ok_or(LanceManifestError::ResourceMismatch {
                        reason: "Catalog recovery requires a real operation guard",
                    })?;
                    self.inner
                        .catalog
                        .validate_vector_references_with_guard(
                            guard,
                            reference,
                            &self.inner.reference_identities(&validated, reference)?,
                        )
                        .await?
                }
            };
            let updates = CatalogEntryUpdates::try_new(
                Some(format!(
                    "s3://{}/{}",
                    self.inner.resource.storage_bucket_id(),
                    self.inner.resource.dataset_prefix().trim_end_matches('/')
                )),
                Some(descriptor.format_version()),
            )?;
            Ok(PreparedCatalogCommit::try_from_validated_parts(
                request.parts,
                reference.clone(),
                descriptor.clone(),
                updates,
                Vec::new(),
            )?
            .with_retirement_validation(proof)?)
        })
    }
}

#[derive(Default)]
struct ReferenceSet {
    entries: BTreeMap<String, CatalogMetadataRef>,
    bytes: usize,
}

impl ReferenceSet {
    fn insert(&mut self, reference: CatalogMetadataRef) -> Result<(), LanceManifestError> {
        let key = reference.object_key().as_str();
        if let Some(previous) = self.entries.get(key) {
            if previous != &reference {
                return Err(LanceManifestError::ReferenceMismatch {
                    reason: "reference closure has competing object identities",
                });
            }
            return Ok(());
        }
        let size = std::mem::size_of::<(String, CatalogMetadataRef)>()
            .saturating_add(2 * key.len())
            .saturating_add(reference.etag().map_or(0, str::len));
        let bytes = self.bytes.saturating_add(size);
        if bytes > 64 * 1024 * 1024 {
            return Err(LanceManifestError::ReadLimitExceeded {
                length: bytes as u64,
                limit: 64 * 1024 * 1024,
            });
        }
        self.entries.insert(key.to_owned(), reference);
        self.bytes = bytes;
        Ok(())
    }
}

#[test]
fn inverted_plan_rejects_same_count_with_a_substituted_fragment() {
    use super::inverted::coverage::plan_inverted_coverage_transition;
    use super::{InvertedArtifactRef, InvertedIndexManifest, SearchConfiguration, VectorIndexMode};
    use lance_table::format::Fragment;

    let search = SearchConfiguration {
        mode: VectorIndexMode::Enhanced,
        fields: BTreeMap::from([("body".to_owned(), None), ("title".to_owned(), None)]),
        build: None,
    };
    let fragments = [0, 1].map(|id| {
        let mut fragment = Fragment::new(id);
        fragment.physical_rows = Some(1);
        fragment
    });
    // Only the appended fragment needs coverage. The legacy fragment is still searchable by scan.
    let plan = plan_inverted_coverage_transition(None, Some(&search), &fragments[..1], &search, &fragments, true)
        .expect("plan first activation");
    let planned = plan.as_ref().expect("activated");
    let mut candidate = InvertedIndexManifest {
        encoding_version: 1,
        bucket_incarnation: uuid::Uuid::from_u128(1),
        table_id: uuid::Uuid::from_u128(2).to_string(),
        next_config_version: planned.next_config_version,
        fields: planned.fields.clone(),
        artifacts: planned
            .fields
            .iter()
            .map(|(field, config)| InvertedArtifactRef {
                artifact_id: uuid::Uuid::new_v4(),
                field_name: field.clone(),
                field_config_version: config.config_version,
                fragment_id: 1,
                physical_rows: 1,
                deletion: None,
                live_rows: 1,
                num_docs: 0,
                total_tokens: 0,
                term_count: 0,
                size_bytes: 128,
                content_sha256: "a".repeat(64),
            })
            .collect(),
    };
    candidate.validate(None, Some(&search), &fragments).expect("valid coverage");
    assert!(expected_inverted_plan_matches_candidate(&plan, &Some(candidate.clone())));
    candidate.artifacts[1].fragment_id = 0;
    candidate
        .validate(None, Some(&search), &fragments)
        .expect("structurally valid substitution");
    assert!(!expected_inverted_plan_matches_candidate(&plan, &Some(candidate)));
}

#[test]
fn gc_references_accept_more_than_one_evidence_list_and_reject_identity_changes() {
    use crate::table_catalog::TableCatalogObject;
    let mut refs = ReferenceSet::default();
    let mut object = TableCatalogObject {
        data: vec![1],
        body_revision: Some(uuid::Uuid::new_v4()),
        etag: None,
        mod_time: None,
    };
    let make_ref = |i: usize, object: &TableCatalogObject| {
        CatalogMetadataRef::from_read(CatalogObjectKey::try_new(format!("_versions/{i}.manifest")).unwrap(), object).unwrap()
    };
    for index in 0..=crate::table_catalog::VECTOR_RETIREMENT_MAX_REFERENCES {
        refs.insert(make_ref(index, &object)).unwrap();
    }
    assert_eq!(refs.entries.len(), crate::table_catalog::VECTOR_RETIREMENT_MAX_REFERENCES + 1);
    let bytes = refs.bytes;
    refs.insert(make_ref(0, &object)).unwrap();
    assert_eq!(refs.bytes, bytes);
    object.body_revision = Some(uuid::Uuid::new_v4());
    assert!(matches!(
        refs.insert(make_ref(0, &object)),
        Err(LanceManifestError::ReferenceMismatch { .. })
    ));
}

fn compaction_fragment_cost(fragment: &lance_table::format::Fragment) -> Result<(usize, u64), LanceManifestError> {
    let rows = fragment.num_rows().ok_or(LanceManifestError::CorruptManifest {
        reason: "compaction source lacks live row count",
    })?;
    let bytes = fragment
        .files
        .iter()
        .try_fold(0u64, |sum, file| sum.checked_add(file.file_size_bytes.get()?.get()))
        .ok_or(LanceManifestError::CorruptManifest {
            reason: "compaction source byte count is missing or overflowed",
        })?;
    Ok((rows, bytes))
}

fn bounded_compaction_range(
    fragments: &[lance_table::format::Fragment],
    options: &lance::dataset::optimize::CompactionOptions,
) -> Result<Option<std::ops::Range<usize>>, LanceManifestError> {
    let max_fragments = options.max_source_fragments.unwrap_or(usize::MAX);
    let max_rows = options.max_source_rows.unwrap_or(usize::MAX);
    let max_bytes = options.max_source_bytes.unwrap_or(u64::MAX);
    for start in 0..fragments.len() {
        let mut rows_left = max_rows;
        let mut bytes_left = max_bytes;
        let mut count = 0;
        for fragment in fragments[start..].iter().take(max_fragments) {
            let (rows, bytes) = compaction_fragment_cost(fragment)?;
            if rows > rows_left || bytes > bytes_left {
                break;
            }
            rows_left -= rows;
            bytes_left -= bytes;
            count += 1;
        }
        if count >= 2 || (count == 1 && (fragments.len() == 1 || fragments[start].deletion_file.is_some())) {
            return Ok(Some(start..start + count));
        }
    }
    Ok(None)
}

pub(super) fn plan_bounded_compaction_task(
    dataset: &Dataset,
) -> BoxFuture<'_, Result<Option<lance::dataset::optimize::CompactionTask>, crate::table_catalog::VectorMaintenanceExecutionError>>
{
    Box::pin(async move {
        use crate::table_catalog::{VectorMaintenanceBudgetError, VectorMaintenanceExecutionError};
        let options = dataset::compaction_options();
        for fragment in dataset.get_fragments() {
            compaction_fragment_cost(fragment.metadata()).map_err(maintenance_execution_error)?;
        }
        let unconstrained = lance::dataset::optimize::CompactionOptions {
            max_source_fragments: None,
            max_source_rows: None,
            max_source_bytes: None,
            ..options.clone()
        };
        let unconstrained_plan = lance::dataset::optimize::plan_compaction(dataset, &unconstrained)
            .await
            .map_err(maintenance_execution_error)?;
        let had_candidate_tasks = unconstrained_plan.num_tasks() > 0;
        for mut task in unconstrained_plan.compaction_tasks() {
            if let Some(range) = bounded_compaction_range(&task.task.fragments, &options).map_err(maintenance_execution_error)? {
                task.task.fragments.truncate(range.end);
                task.task.fragments.drain(..range.start);
                task.options = options;
                return Ok(Some(task));
            }
        }
        if had_candidate_tasks {
            return Err(VectorMaintenanceExecutionError::Budget(VectorMaintenanceBudgetError::Unavailable));
        }
        Ok(None)
    })
}

impl<B: TableCatalogObjectBackend> LanceManifestAdapter<B> {
    pub fn maintenance_stage_request(
        &self,
        original: &crate::table_catalog::VectorMaintenanceJobSnapshot,
        stage: &str,
        expected_head: crate::table_catalog::CatalogExpectedHead,
    ) -> Result<ManifestPrepareRequest, LanceManifestError> {
        use crate::table_catalog::*;
        let job = original.job();
        if job.resource().identity()? != self.inner.resource || !job.kind().engine_stages().contains(&stage) {
            return Err(LanceManifestError::ResourceMismatch {
                reason: "maintenance stage differs from the original immutable job",
            });
        }
        Ok(ManifestPrepareRequest {
            parts: CatalogCommitParts {
                resource_identity: self.inner.resource.clone(),
                namespace: self.inner.namespace.clone(),
                name: self.inner.name.clone(),
                expected_head,
                commit_id: job.stage_commit_id(stage)?,
                operation: stage.to_owned(),
                idempotency_key: None,
                writer: Some("vector-maintenance".into()),
            },
            index: self.inner.index.clone(),
        })
    }

    pub fn maintenance_stage_candidate_key(
        &self,
        request: &ManifestPrepareRequest,
    ) -> Result<CatalogObjectKey, LanceManifestError> {
        self.inner.check_request(request)?;
        Ok(CatalogObjectKey::try_new(format!(
            "{}_versions/{}/{}.manifest",
            self.inner.resource.dataset_prefix(),
            request.parts.commit_id.as_str(),
            self.inner.successor_version(request)?
        ))?)
    }
}

#[cfg(test)]
mod cache_and_compaction_tests {
    use super::*;

    #[test]
    fn maintenance_preserves_typed_admission_stops_through_lance() {
        use crate::table_catalog::{VectorMaintenanceBudgetError as Budget, VectorMaintenanceFailureCode as Failure};

        let store_error = object_store_lance::Error::Generic {
            store: "test",
            source: Box::new(LanceManifestError::Budget(Budget::Stopped)),
        };
        for error in [
            DatasetError::Budget(Budget::Stopped),
            DatasetError::Manifest(LanceManifestError::Budget(Budget::Stopped)),
            DatasetError::Engine(lance_core::Error::from(store_error)),
        ] {
            assert!(matches!(
                maintenance_execution_error(error),
                crate::table_catalog::VectorMaintenanceExecutionError::Budget(Budget::Stopped)
            ));
        }

        let unrelated = object_store_lance::Error::Generic {
            store: "test",
            source: Box::new(std::io::Error::other(Budget::Stopped.to_string())),
        };
        assert_eq!(
            maintenance_execution_error(lance_core::Error::from(unrelated)).category(),
            Failure::UnknownOutcome
        );
        assert_eq!(
            maintenance_execution_error(LanceManifestError::ExpectedHeadConflict).category(),
            Failure::Conflict
        );
    }

    #[test]
    fn validated_snapshot_cache_enforces_byte_budget_across_owners() {
        let first = ValidatedSnapshotCacheKey {
            owner: uuid::Uuid::from_u128(1),
            descriptor_sha256: [0; 32],
        };
        let second = ValidatedSnapshotCacheKey {
            owner: uuid::Uuid::from_u128(2),
            ..first
        };
        let third = ValidatedSnapshotCacheKey {
            descriptor_sha256: [3; 32],
            ..first
        };
        let build = |key, capacity, budget| {
            let object = CachedSnapshotObject {
                key: "data/file.lance".into(),
                metadata: crate::table_catalog::TableCatalogObjectMetadata {
                    body_revision: Some(uuid::Uuid::from_u128(4)),
                    etag: Some(String::with_capacity(capacity)),
                    mod_time: None,
                    size: u64::MAX,
                },
            };
            CachedValidatedSnapshot::try_build(key, [Ok(object)].into_iter(), budget).unwrap()
        };
        let mut cache = ValidatedSnapshotCache::default();
        let entry = build(first, 128, usize::MAX).unwrap();
        let weight = entry.bytes;
        let budget = weight * 2;
        cache.insert(entry, budget);
        assert!(cache.get(second).is_none());
        cache.insert(build(second, 128, budget).unwrap(), budget);
        assert!(cache.get(first).is_some());
        cache.insert(build(third, 128, budget).unwrap(), budget);
        assert!(cache.get(second).is_none(), "evict the least recently used snapshot");
        assert!(cache.get(third).is_some());
        assert!(cache.get(first).is_some());
        assert_eq!(cache.bytes, budget);
        assert!(build(second, budget, budget).is_none(), "skip a single oversized snapshot");
        let small = build(first, 0, budget).unwrap();
        let small_weight = small.bytes;
        cache.insert(small, budget);
        assert_eq!(cache.bytes, weight + small_weight, "release the replaced entry's charge");
        cache.remove_owner(first.owner);
        assert_eq!(cache.bytes, 0);
        assert!(cache.entries.is_empty());
    }

    #[test]
    fn compaction_finds_a_bounded_pair_after_an_oversized_prefix() {
        use lance_file::version::ConcreteFileVersion;
        use lance_table::format::{DataFile, Fragment};

        let options = dataset::compaction_options();
        let fragments = [40u64, 32, 1].map(|mib| {
            let mut fragment = Fragment::new(mib);
            fragment.physical_rows = Some(100);
            fragment.files.push(DataFile::new(
                format!("{mib}.lance"),
                vec![0],
                vec![0],
                ConcreteFileVersion::V2_2,
                NonZeroU64::new(mib * 1024 * 1024),
                None,
            ));
            fragment
        });

        assert_eq!(bounded_compaction_range(&fragments[..2], &options).unwrap(), None);
        assert_eq!(bounded_compaction_range(&fragments, &options).unwrap(), Some(1..3));
    }
}
