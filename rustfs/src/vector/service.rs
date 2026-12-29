// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use std::{
    collections::{BTreeMap, HashMap},
    num::{NonZeroU8, NonZeroU32, NonZeroUsize},
    sync::{Arc, Mutex as StdMutex, Weak},
    time::Duration,
};

use futures::future::BoxFuture;
use rand::{TryRng as _, rngs::SysRng};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    storage_api::vector::{BucketHandle, BucketIncarnationFenceGuard, ManagedObjectAccess, ManagedTableId},
    table_catalog::{
        CatalogCommitId, CatalogCommitParts, CatalogName, CatalogResourceIdentity, Namespace, ObjectTableCatalogStore,
        TableCatalogObjectBackend, TableCatalogStoreError, VectorCatalogEntry, VectorCatalogOperationGuard,
        VectorEffectiveEncryptionV1, VectorIndexCreateRequest, VectorIndexCreateReservation, VectorIndexDefinitionV1,
    },
};

use super::{
    engine::{
        self, LIST_VECTORS_MAX_PROCESSED_BYTES, ListVectorsMemoryBudget, ListVectorsPagePermit, ManagedVectorObjects,
        ProjectedVector, QueryMatch, SearchConfiguration, VectorDatasetError, VectorEngine, VectorEngineCache, VectorIndexMode,
        VectorIndexSpec, VectorIoLimits, VectorManifestError, VectorOperationContext, VectorPrepareRequest, VectorProjection,
        VectorRecord, VectorSnapshot, VectorSnapshotOps as _, decode_initialization_payload, default_catalog_format,
        encode_initialization_payload, estimate_decoded_vector_bytes, index_from_catalog, plan_initial_manifest,
        validate_record_keys,
    },
    filter::{FilterError, ValidatedFilter},
    model::{VectorDistanceMetric, VectorInputError, validate_non_filterable_keys},
    pagination::{
        self, PaginationError, PaginationSession, ParsedToken, SessionBinding, SessionResults, SessionState, StoredMatch,
    },
    protocol::{ErrorCode, MAX_TEXT_SEARCH_CONFIGURATIONS, Operation, ProtocolError, Request, Response, dto},
};

pub(crate) mod by_key;
mod pages;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VectorRequestId(Uuid);

impl VectorRequestId {
    pub(crate) fn try_new(value: Uuid) -> Result<Self, VectorServiceError> {
        if value.is_nil() {
            return Err(VectorServiceError::InvalidContext("request ID must be non-nil"));
        }
        Ok(Self(value))
    }
    pub(crate) fn as_uuid(self) -> Uuid {
        self.0
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum VectorServiceError {
    #[error("Vector request validation failed")]
    Protocol(#[from] ProtocolError),
    #[error("Vector Catalog operation failed")]
    Catalog(#[from] TableCatalogStoreError),
    #[error("Vector manifest operation failed")]
    Manifest(#[from] VectorManifestError),
    #[error("Vector Dataset operation failed")]
    Dataset(#[from] VectorDatasetError),
    #[error("Vector value validation failed")]
    Input(#[from] VectorInputError),
    #[error("Vector filter validation failed")]
    Filter(#[from] FilterError),
    #[error("Vector pagination failed")]
    Pagination(#[from] PaginationError),
    #[error("Vector metadata at position {position} must be an object")]
    InvalidMetadataShape { position: usize },
    #[error("Vector request context is invalid: {0}")]
    InvalidContext(&'static str),
    #[error("Vector {operation} bridge failed")]
    Bridge {
        operation: &'static str,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
    #[error("Vector operation {0:?} has no connected service path")]
    OperationUnavailable(Operation),
}

pub(crate) struct ManagedDatasetAccess {
    pub access: ManagedObjectAccess,
    pub objects: Arc<dyn ManagedVectorObjects>,
}

/// Supplies the authenticated request, identity resolution, authorization and Managed I/O.
#[async_trait::async_trait]
pub(crate) trait VectorRequestAccess: Send + Sync {
    fn request(&self) -> &Request;
    fn request_id(&self) -> VectorRequestId;
    fn bucket(&self) -> &BucketHandle;
    fn index_name(&self) -> &CatalogName;

    /// The committed descriptor remains discoverable if the local queue cannot accept the request.
    fn schedule_text_build(&self, _entry: &VectorCatalogEntry, _checkpoint: (Uuid, u64)) {}

    /// Notify background maintenance after `DeleteIndex` commits; startup and periodic sweeps recover overflows.
    fn schedule_deleted_index(&self, _entry: &VectorCatalogEntry) {}

    fn pagination_principal(&self) -> Result<[u8; 32], VectorServiceError>;

    fn pagination_now(&self) -> i64 {
        time::OffsetDateTime::now_utc().unix_timestamp()
    }

    /// Check the main and additional actions against this guarded current definition.
    /// A key query, queryTexts, a filter, or returnMetadata also requires GetVectors.
    /// Finish these checks before granting Managed dataset access.
    async fn authorize_index(
        &self,
        request: &Request,
        resource: &CatalogResourceIdentity,
        definition: &VectorIndexDefinitionV1,
        operation: Option<&VectorCatalogOperationGuard>,
    ) -> Result<(), VectorServiceError>;

    /// Acquire a physical bucket lifecycle read guard after verifying that the
    /// Vector bucket remains currently bound and committed in the directory.
    async fn acquire_active_bucket_lifecycle(&self) -> Result<Option<Arc<BucketIncarnationFenceGuard>>, VectorServiceError> {
        Ok(None)
    }

    /// Resolve approved inheritance and explicit encryption using the actual bucket configuration.
    async fn resolve_index_definition(
        &self,
        input: &dto::CreateIndexInput,
    ) -> Result<VectorIndexDefinitionV1, VectorServiceError>;

    /// Accepted owned writes must retain this entire guard until their storage tail drains.
    async fn managed_dataset(
        &self,
        guard: Arc<VectorCatalogOperationGuard>,
        definition: &VectorIndexDefinitionV1,
    ) -> Result<ManagedDatasetAccess, VectorServiceError>;

    /// Grant the query-results prefix independently from Dataset access, under the same owner.
    async fn managed_query_results(
        &self,
        guard: Arc<VectorCatalogOperationGuard>,
        definition: &VectorIndexDefinitionV1,
    ) -> Result<ManagedDatasetAccess, VectorServiceError>;
}

type LocalIndexMutationKey = (String, Uuid, String, &'static str);

/// Serializes local retries that target one catalog resource identity.
///
/// Each server/usecase/service instance owns its registry, so parallel tests
/// and simulated nodes never share locks. A recreated index has a new table id
/// and therefore cannot collide with an in-flight retry on the deleted index.
#[derive(Default)]
pub(crate) struct LocalIndexMutationLocks {
    entries: StdMutex<HashMap<LocalIndexMutationKey, Weak<tokio::sync::Mutex<()>>>>,
}

impl LocalIndexMutationLocks {
    fn resource_key(resource: &CatalogResourceIdentity) -> LocalIndexMutationKey {
        (
            resource.storage_bucket_id().to_owned(),
            resource.incarnation(),
            resource.table_id().as_str().to_owned(),
            resource.format().as_str(),
        )
    }

    async fn lock_key(&self, key: LocalIndexMutationKey) -> tokio::sync::OwnedMutexGuard<()> {
        let mutex = {
            let mut entries = self.entries.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            entries.retain(|_, weak| weak.strong_count() > 0);
            if let Some(existing) = entries.get(&key).and_then(Weak::upgrade) {
                existing
            } else {
                let mutex = Arc::new(tokio::sync::Mutex::new(()));
                entries.insert(key, Arc::downgrade(&mutex));
                mutex
            }
        };
        mutex.lock_owned().await
    }

    pub(crate) async fn lock(&self, resource: &CatalogResourceIdentity) -> tokio::sync::OwnedMutexGuard<()> {
        self.lock_key(Self::resource_key(resource)).await
    }
}

pub(crate) struct VectorService<B: TableCatalogObjectBackend> {
    catalog: Arc<ObjectTableCatalogStore<B>>,
    limits: VectorIoLimits,
    max_write_attempts: NonZeroUsize,
    numeric_proof_cache: Arc<VectorEngineCache>,
    list_budget: Option<Arc<ListVectorsMemoryBudget>>,
    diagnostics: Arc<crate::table_catalog::VectorDiagnostics>,
    local_mutation_locks: Arc<LocalIndexMutationLocks>,
}

pub(crate) enum VectorExecution<B: TableCatalogObjectBackend> {
    Complete(Response),
    QueryVectors(PreparedVectorQuery<B>),
}

pub(crate) struct PreparedVectorQuery<B: TableCatalogObjectBackend> {
    pub snapshot: VectorSnapshot<B>,
    /// Preserve exact scores and ordering until conversion to the protocol Float.
    pub candidates: Vec<QueryMatch>,
    pub metadata_rows: Option<Vec<ProjectedVector>>,
    pub return_distance: bool,
    pub return_scores: bool,
    pub next_token: Option<String>,
}

impl<B: TableCatalogObjectBackend> PreparedVectorQuery<B> {
    pub(crate) fn into_output(self) -> Result<dto::QueryVectorsOutput, VectorServiceError> {
        if self.candidates.len() > pagination::QUERY_PAGE_SIZE {
            return Err(VectorServiceError::InvalidContext("prepared query exceeds its page size"));
        }
        if let Some(rows) = &self.metadata_rows
            && (rows.len() != self.candidates.len()
                || rows
                    .iter()
                    .zip(&self.candidates)
                    .any(|(row, candidate)| row.key != candidate.key))
        {
            return Err(VectorServiceError::InvalidContext("query metadata differs from its fixed candidates"));
        }
        let distance_metric = public_metric(self.snapshot.distance_metric());
        let mut metadata_rows = self.metadata_rows.into_iter().flatten();
        let vectors = self
            .candidates
            .into_iter()
            .map(|candidate| {
                let distance = candidate
                    .distance_f64
                    .map(|d| if d > f64::from(f32::MAX) { f32::INFINITY } else { d as f32 });
                let scores =
                    (self.return_scores && (candidate.fused.is_some() || !candidate.bm25.is_empty())).then(|| dto::QueryScores {
                        bm25_scores: candidate
                            .bm25
                            .into_iter()
                            .map(|(metadata_key, score)| dto::Bm25Score { metadata_key, score })
                            .collect(),
                        fused: candidate.fused.map(|n| n as f32),
                        vector_distance: distance,
                    });
                dto::QueryOutputVector {
                    key: candidate.key,
                    distance: distance.filter(|_| self.return_distance),
                    scores,
                    metadata: metadata_rows.next().and_then(|row| row.metadata).map(Value::Object),
                }
            })
            .collect();
        Ok(dto::QueryVectorsOutput {
            vectors,
            distance_metric,
            next_token: self.next_token,
        })
    }
}

struct BoundIndex<B: TableCatalogObjectBackend> {
    entry: VectorCatalogEntry,
    index: VectorIndexSpec,
    guard: Arc<VectorCatalogOperationGuard>,
    access: ManagedObjectAccess,
    engine: VectorEngine<B>,
}

enum IndexMutation<'a> {
    Put(&'a [VectorRecord]),
    Delete(&'a [String]),
    UpdateMetadata(&'a dto::UpdateMetadataConfigurationInput),
}

type BegunVectorIndex = (Arc<VectorCatalogOperationGuard>, VectorCatalogEntry);
pub(crate) type PermittedVectorExecution<B> = (VectorExecution<B>, Option<ListVectorsPagePermit>);

impl<B: TableCatalogObjectBackend> VectorService<B> {
    pub(crate) fn new(
        catalog: Arc<ObjectTableCatalogStore<B>>,
        limits: VectorIoLimits,
        max_write_attempts: NonZeroUsize,
    ) -> Self {
        Self {
            catalog,
            limits,
            max_write_attempts,
            numeric_proof_cache: Arc::new(VectorEngineCache::default()),
            list_budget: None,
            diagnostics: crate::table_catalog::global_vector_diagnostics(),
            local_mutation_locks: Arc::new(LocalIndexMutationLocks::default()),
        }
    }

    pub(crate) fn with_numeric_proof_cache(mut self, cache: Arc<VectorEngineCache>) -> Self {
        self.numeric_proof_cache = cache;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_list_budget(mut self, budget: Arc<ListVectorsMemoryBudget>) -> Self {
        self.list_budget = Some(budget);
        self
    }

    pub(crate) fn with_diagnostics(mut self, diagnostics: Arc<crate::table_catalog::VectorDiagnostics>) -> Self {
        self.diagnostics = diagnostics;
        self
    }

    pub(crate) fn with_local_mutation_locks(mut self, locks: Arc<LocalIndexMutationLocks>) -> Self {
        self.local_mutation_locks = locks;
        self
    }

    fn effective_list_budget(&self) -> Arc<ListVectorsMemoryBudget> {
        self.list_budget
            .clone()
            .unwrap_or_else(|| self.numeric_proof_cache.list_vectors_budget())
    }

    #[cfg(test)]
    pub(crate) fn execute<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
    ) -> BoxFuture<'a, Result<VectorExecution<B>, VectorServiceError>> {
        Box::pin(async move {
            let (execution, _permit) = self.execute_with_permit(context).await?;
            Ok(execution)
        })
    }

    pub(crate) fn execute_with_permit<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
    ) -> BoxFuture<'a, Result<PermittedVectorExecution<B>, VectorServiceError>> {
        Box::pin(async move {
            let mut held_permit = None;
            let response = match context.request() {
                Request::CreateIndex(input) => Response::CreateIndex(self.create_index(context, input).await?),
                Request::DeleteIndex(_) => {
                    self.delete_index(context).await?;
                    Response::DeleteIndex(dto::DeleteIndexOutput {})
                }
                Request::GetIndex(_) => Response::GetIndex(self.get_index(context).await?),
                Request::PutVectors(input) => {
                    self.put_vectors(context, input).await?;
                    Response::PutVectors(dto::PutVectorsOutput {})
                }
                Request::DeleteVectors(input) => {
                    self.mutate_index(context, IndexMutation::Delete(&input.keys)).await?;
                    Response::DeleteVectors(dto::DeleteVectorsOutput {})
                }
                Request::GetVectors(input) => Response::GetVectors(self.get_vectors(context, input).await?),
                Request::ListVectors(input) => {
                    let (output, permit) = self.list_vectors(context, input).await?;
                    held_permit = Some(permit);
                    Response::ListVectors(output)
                }
                Request::QueryVectors(input) => {
                    return Ok((VectorExecution::QueryVectors(self.query_vectors(context, input).await?), None));
                }
                Request::ListTagsForResource(_) => {
                    let (guard, entry) = self.begin_index(context, None).await?;
                    guard.check_held()?;
                    Response::ListTagsForResource(dto::ListTagsForResourceOutput {
                        tags: entry.definition().tags.clone(),
                    })
                }
                Request::TagResource(input) => {
                    self.update_index_tags(context, crate::table_catalog::VectorTagUpdate::Set(input.tags.clone()))
                        .await?;
                    Response::TagResource(dto::TagResourceOutput {})
                }
                Request::UntagResource(input) => {
                    self.update_index_tags(
                        context,
                        crate::table_catalog::VectorTagUpdate::Remove(input.tag_keys.iter().cloned().collect()),
                    )
                    .await?;
                    Response::UntagResource(dto::UntagResourceOutput {})
                }
                Request::UpdateMetadataConfiguration(input) => {
                    self.mutate_index(context, IndexMutation::UpdateMetadata(input)).await?;
                    Response::UpdateMetadataConfiguration(dto::UpdateMetadataConfigurationOutput {
                        index_arn: index_arn(context.bucket(), context.index_name()),
                    })
                }
                Request::UpdateIndexMode(input) => {
                    if input.index_mode != dto::IndexMode::Enhanced {
                        return Err(ProtocolError::validation("indexMode", "only ENHANCED is supported").into());
                    }
                    let (guard, entry) = self.begin_index(context, None).await?;
                    // Decoding the current descriptor proves this is a supported Index.
                    index_from_catalog::<B>(&entry)?;
                    guard.check_held()?;
                    Response::UpdateIndexMode(dto::UpdateIndexModeOutput {})
                }
                request => return Err(VectorServiceError::OperationUnavailable(request.operation())),
            };
            Ok((VectorExecution::Complete(response), held_permit))
        })
    }

    fn begin_index<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        expected_resource: Option<&'a CatalogResourceIdentity>,
    ) -> BoxFuture<'a, Result<BegunVectorIndex, VectorServiceError>> {
        Box::pin(async move {
            let namespace = index_namespace()?;
            let (guard, entry) = self
                .catalog
                .begin_vector_operation(context.bucket(), &namespace, context.index_name())
                .await?;
            if expected_resource.is_some_and(|expected| expected != guard.resource_identity()) {
                return Err(VectorManifestError::ResourceMismatch {
                    reason: "Vector retry resource identity changed",
                }
                .into());
            }
            context
                .authorize_index(context.request(), guard.resource_identity(), entry.definition(), Some(&guard))
                .await?;
            guard.check_held()?;
            Ok((Arc::new(guard), entry))
        })
    }

    fn update_index_tags<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        update: crate::table_catalog::VectorTagUpdate,
    ) -> BoxFuture<'a, Result<(), VectorServiceError>> {
        Box::pin(async move {
            let (guard, entry) = self.begin_index(context, None).await?;
            if let crate::table_catalog::VectorTagUpdate::Set(tags) = &update {
                let existing = &entry.definition().tags;
                let additional = tags.keys().filter(|key| !existing.contains_key(*key)).count();
                if existing.len() + additional > 50 {
                    return Err(ProtocolError::validation("tags", "a resource may have at most 50 tags").into());
                }
            }
            // Catalog metadata commits validate the referenced manifest through this owner.
            let managed = context.managed_dataset(guard.clone(), entry.definition()).await?;
            self.catalog
                .update_vector_tags_with_guard(&guard, &entry, update, new_commit_id()?)
                .await?;
            drop(managed);
            guard.check_held()?;
            Ok(())
        })
    }

    fn bind_current_index<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
    ) -> BoxFuture<'a, Result<BoundIndex<B>, VectorServiceError>> {
        Box::pin(async move {
            let begun = self.begin_index(context, None).await?;
            let index = index_from_catalog::<B>(&begun.1)?;
            self.bind_index(context, begun, index).await
        })
    }

    fn bind_index<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        (guard, entry): BegunVectorIndex,
        index: VectorIndexSpec,
    ) -> BoxFuture<'a, Result<BoundIndex<B>, VectorServiceError>> {
        Box::pin(async move {
            let managed = context.managed_dataset(guard.clone(), entry.definition()).await?;
            let access = managed.access;
            let engine = VectorEngine::new_guarded(
                VectorOperationContext {
                    catalog: self.catalog.clone(),
                    objects: managed.objects,
                    access: access.clone(),
                    guard: guard.clone(),
                    definition: entry.definition().clone(),
                },
                context.index_name().clone(),
                index.clone(),
                self.limits,
                self.numeric_proof_cache.clone(),
            )?;
            Ok(BoundIndex {
                entry,
                index,
                guard,
                access,
                engine,
            })
        })
    }

    fn create_index<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        input: &'a dto::CreateIndexInput,
    ) -> BoxFuture<'a, Result<dto::CreateIndexOutput, VectorServiceError>> {
        Box::pin(async move {
            if context.index_name().as_str() != input.index_name {
                return Err(VectorServiceError::InvalidContext("resolved Index name differs from the request"));
            }
            let definition = context.resolve_index_definition(input).await?;
            definition.validate()?;
            if definition.tags != input.tags.clone().unwrap_or_default() {
                return Err(VectorServiceError::InvalidContext("initial tags differ from the authorized request"));
            }
            let resource = CatalogResourceIdentity::try_new(
                context.bucket().clone(),
                ManagedTableId::try_new(Uuid::new_v4().to_string()).map_err(|source| VectorServiceError::Bridge {
                    operation: "allocate Index identity",
                    source: Box::new(source),
                })?,
                default_catalog_format(),
            )?;
            context
                .authorize_index(context.request(), &resource, &definition, None)
                .await?;
            let index = create_index_spec(input, &definition.effective_encryption)?;
            let create_id = new_commit_id()?;
            let plan = plan_initial_manifest(&resource, &index, &create_id).await?;
            let request = VectorIndexCreateRequest {
                resource_identity: resource,
                namespace: index_namespace()?,
                name: context.index_name().clone(),
                create_id,
                request_id: context.request_id().as_uuid(),
                definition,
                initialization_payload: encode_initialization_payload(&index)?,
                planned_manifest: plan.reference.clone(),
            };
            let (reservation, guard) = match context.acquire_active_bucket_lifecycle().await? {
                Some(lifecycle) => {
                    self.catalog
                        .reserve_vector_index_with_lifecycle(context.bucket(), lifecycle, request)
                        .await?
                }
                None => self.catalog.reserve_vector_index(context.bucket(), request).await?,
            };
            self.publish_reserved_index(context, &reservation, Arc::new(guard)).await?;
            Ok(dto::CreateIndexOutput {
                index_arn: index_arn(context.bucket(), context.index_name()),
            })
        })
    }

    fn publish_reserved_index<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        reservation: &'a VectorIndexCreateReservation,
        guard: Arc<VectorCatalogOperationGuard>,
    ) -> BoxFuture<'a, Result<(), VectorServiceError>> {
        Box::pin(async move {
            guard.check_held()?;
            if reservation.published_entry().is_some() {
                return Ok(());
            }
            let index = decode_initialization_payload(
                reservation.initialization_payload(),
                &reservation.definition().effective_encryption,
            )?;
            let managed = context.managed_dataset(guard.clone(), reservation.definition()).await?;
            let engine = VectorEngine::new_guarded(
                VectorOperationContext {
                    catalog: self.catalog.clone(),
                    objects: managed.objects,
                    access: managed.access.clone(),
                    guard: guard.clone(),
                    definition: reservation.definition().clone(),
                },
                reservation.name().clone(),
                index.clone(),
                self.limits,
                self.numeric_proof_cache.clone(),
            )?;
            let prepared = engine
                .prepare_reserved_initial_manifest(
                    &managed.access,
                    VectorPrepareRequest {
                        parts: CatalogCommitParts {
                            resource_identity: reservation.resource_identity().clone(),
                            namespace: reservation.namespace().clone(),
                            name: reservation.name().clone(),
                            expected_head: reservation.expected_head().clone(),
                            commit_id: reservation.create_id().clone(),
                            operation: "vector-create".into(),
                            idempotency_key: None,
                            writer: None,
                        },
                        index,
                    },
                    reservation.planned_manifest(),
                )
                .await?;
            self.catalog
                .publish_vector_index_initial_head(&guard, reservation, prepared)
                .await?;
            Ok(())
        })
    }

    fn get_index<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
    ) -> BoxFuture<'a, Result<dto::GetIndexOutput, VectorServiceError>> {
        Box::pin(async move {
            let (guard, entry) = self.begin_index(context, None).await?;
            let index = index_from_catalog::<B>(&entry)?;
            let created = entry.created_at()?;
            guard.check_held()?;
            Ok(dto::GetIndexOutput {
                index: dto::Index {
                    vector_bucket_name: context.bucket().public_name().as_str().into(),
                    index_name: context.index_name().as_str().into(),
                    index_arn: index_arn(context.bucket(), context.index_name()),
                    creation_time: created.unix_timestamp_nanos() as f64 / 1_000_000_000.0,
                    data_type: dto::DataType::Float32,
                    dimension: i32::try_from(index.dimension.get())
                        .map_err(|_| VectorServiceError::InvalidContext("validated dimension exceeds protocol integer"))?,
                    distance_metric: public_metric(index.distance_metric),
                    metadata_configuration: (!index.non_filterable_metadata_keys.is_empty() || !index.search.fields.is_empty())
                        .then(|| dto::MetadataConfiguration {
                            non_filterable_metadata_keys: index.non_filterable_metadata_keys.into_iter().collect(),
                            text_search_configurations: index
                                .search
                                .fields
                                .iter()
                                .map(|(metadata_key, language)| dto::TextSearchConfiguration {
                                    metadata_key: metadata_key.clone(),
                                    language: language.clone(),
                                    status: Some(
                                        if index.search.is_building(metadata_key) {
                                            "BUILDING"
                                        } else {
                                            "ACTIVE"
                                        }
                                        .into(),
                                    ),
                                })
                                .collect(),
                        }),
                    encryption_configuration: public_encryption(&entry.definition().effective_encryption),
                    index_mode: Some(match index.search.mode {
                        VectorIndexMode::Classic => dto::IndexMode::Classic,
                        VectorIndexMode::Enhanced => dto::IndexMode::Enhanced,
                    }),
                },
            })
        })
    }

    fn delete_index<'a>(&'a self, context: &'a dyn VectorRequestAccess) -> BoxFuture<'a, Result<(), VectorServiceError>> {
        Box::pin(async move {
            let (guard, entry) = self.begin_index(context, None).await?;
            let managed = context.managed_dataset(guard.clone(), entry.definition()).await?;
            self.catalog
                .delete_vector_index_with_guard(&guard, &entry, new_commit_id()?)
                .await?;
            context.schedule_deleted_index(&entry);
            drop(managed);
            Ok(())
        })
    }

    fn put_vectors<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        input: &'a dto::PutVectorsInput,
    ) -> BoxFuture<'a, Result<(), VectorServiceError>> {
        Box::pin(async move {
            let records = input
                .vectors
                .iter()
                .enumerate()
                .map(|(position, vector)| {
                    let metadata = match &vector.metadata {
                        None => None,
                        Some(Value::Object(metadata)) => Some(metadata.clone()),
                        Some(_) => return Err(VectorServiceError::InvalidMetadataShape { position }),
                    };
                    Ok(VectorRecord {
                        key: vector.key.clone(),
                        data: vector.data.float32.clone(),
                        metadata,
                    })
                })
                .collect::<Result<Vec<_>, VectorServiceError>>()?;
            validate_record_keys(&records)?;
            self.mutate_index(context, IndexMutation::Put(&records)).await
        })
    }

    fn mutate_index<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        mutation: IndexMutation<'a>,
    ) -> BoxFuture<'a, Result<(), VectorServiceError>> {
        Box::pin(async move {
            let mut expected_resource = None;
            for attempt in 0..self.max_write_attempts.get() {
                // Initial attempts remain optimistic CAS racers. Contended
                // retries serialize per catalog resource identity so each local
                // writer rebounds from the latest committed head and writes
                // once instead of amplifying writes on every conflict.
                let local_guard = match expected_resource.as_ref() {
                    Some(resource) => Some(self.local_mutation_locks.lock(resource).await),
                    None => None,
                };
                let begun = self.begin_index(context, expected_resource.as_ref()).await?;
                let resource = match expected_resource.as_ref() {
                    Some(resource) => resource.clone(),
                    None => {
                        let resource = begun.0.resource_identity().clone();
                        expected_resource = Some(resource.clone());
                        resource
                    }
                };
                let index = index_from_catalog::<B>(&begun.1)?;
                let result = {
                    // Batch admission precedes lifecycle and GC locks. Rebind after waiting:
                    // a worker may have advanced the head or the name may have been reused.
                    let _text_write;
                    let (begun, index) = if index.search.build.is_some() && !matches!(mutation, IndexMutation::UpdateMetadata(_))
                    {
                        drop(begun);
                        _text_write = self.catalog.begin_vector_text_write(&resource).await?;
                        let fresh = self.begin_index(context, Some(&resource)).await?;
                        let index = index_from_catalog::<B>(&fresh.1)?;
                        (fresh, index)
                    } else {
                        (begun, index)
                    };
                    let bound = self.bind_index(context, begun, index).await?;
                    match mutation {
                        IndexMutation::Put(records) => bound
                            .engine
                            .put_vectors(&bound.access, mutation_request(&bound, "put-vectors")?, records)
                            .await
                            .map(|_| ()),
                        IndexMutation::Delete(keys) => bound
                            .engine
                            .delete_vectors(&bound.access, mutation_request(&bound, "delete-vectors")?, keys)
                            .await
                            .map(|_| ()),
                        IndexMutation::UpdateMetadata(input) => {
                            let fields = updated_fields(&bound.index.search, input)?;
                            bound
                                .engine
                                .update_metadata_configuration(
                                    &bound.access,
                                    mutation_request(&bound, "update-metadata-configuration")?,
                                    fields,
                                )
                                .await
                                .map(|search| {
                                    if let Some(build) = search.build {
                                        context.schedule_text_build(&bound.entry, (build.id, build.completed_batches));
                                    }
                                })
                        }
                    }
                };
                drop(local_guard);
                match result {
                    Ok(()) => return Ok(()),
                    Err(error) if error.is_definite_conflict() && attempt + 1 < self.max_write_attempts.get() => {
                        tokio::time::sleep(write_retry_backoff(attempt + 1)).await;
                    }
                    Err(error) if error.is_definite_conflict() => {
                        let code = match &mutation {
                            IndexMutation::UpdateMetadata(_) => ErrorCode::Conflict,
                            IndexMutation::Put(_) | IndexMutation::Delete(_) => ErrorCode::TooManyRequests,
                        };
                        return Err(ProtocolError::new(code, "Vector Index changed").into());
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            Err(VectorServiceError::InvalidContext("write attempt budget must be positive"))
        })
    }

    fn list_vectors<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        input: &'a dto::ListVectorsInput,
    ) -> BoxFuture<'a, Result<(dto::ListVectorsOutput, ListVectorsPagePermit), VectorServiceError>> {
        Box::pin(async move {
            let issued_at = context.pagination_now();
            let max_results = usize::try_from(input.max_results.unwrap_or(500))
                .ok()
                .filter(|count| (1..=1000).contains(count))
                .ok_or_else(|| ProtocolError::validation("maxResults", "must be between 1 and 1000"))?;
            let (segments, segment) = match (input.segment_count, input.segment_index) {
                (None, None) => (NonZeroU8::MIN, 0_u64),
                (Some(count), Some(index)) if (1..=16).contains(&count) && (0..count).contains(&index) => (
                    u8::try_from(count)
                        .ok()
                        .and_then(NonZeroU8::new)
                        .ok_or(VectorServiceError::InvalidContext("invalid segment count"))?,
                    u64::try_from(index).map_err(|_| VectorServiceError::InvalidContext("invalid segment index"))?,
                ),
                _ => {
                    return Err(ProtocolError::validation(
                        "segmentIndex",
                        "segmentCount and segmentIndex must form a valid pair",
                    )
                    .into());
                }
            };
            let return_data = input.return_data.unwrap_or(false);
            let return_metadata = input.return_metadata.unwrap_or(false);
            let projection = VectorProjection {
                data: return_data,
                metadata: return_metadata,
            };
            let list_budget = self.effective_list_budget();
            // Reserve page working memory before acquiring distributed bucket/GC read locks or
            // opening catalog/snapshot metadata so saturated `ListVectors` callers never block
            // `DeleteVectorBucket` or index GC writers while waiting on the memory semaphore.
            let mut page_permit = list_budget
                .acquire_page_upfront(max_results, projection)
                .await
                .map_err(|_| ProtocolError::new(ErrorCode::ServiceUnavailable, "Vector service is temporarily overloaded"))?;
            let bound = self.bind_current_index(context).await?;
            page_permit.shrink_to_dimension(max_results, bound.index.dimension, projection);
            let binding = self.page_binding(context, &bound)?;
            let (session, snapshot, mut offset) = if let Some(token) = &input.next_token {
                let (session, snapshot, position, _session_io) =
                    self.resume_page_session(context, &bound, token, &binding).await?;
                if !matches!(session.state.results, SessionResults::List) || position == 0 {
                    return Err(PaginationError::invalid_token().into());
                }
                (Some(session), snapshot, position)
            } else {
                (None, bound.engine.open_catalog_entry(&bound.access, &bound.entry).await?, segment)
            };
            let mut stream = snapshot
                .list_metered_stream(offset, segments, projection, NonZeroUsize::new(max_results), Some(list_budget))
                .await?;
            let mut processed_bytes = 0_usize;
            let mut decoded_bytes = 0_usize;
            let mut vectors = Vec::with_capacity(max_results.min(64));
            let mut more = false;
            'scan: while let Some(batch) = futures::TryStreamExt::try_next(&mut stream).await? {
                for row_index in 0..batch.len() {
                    if vectors.len() == max_results {
                        more = true;
                        break 'scan;
                    }
                    let row_bytes = batch.row_processed_bytes(row_index)?;
                    let next_bytes = processed_bytes
                        .checked_add(row_bytes)
                        .ok_or(VectorDatasetError::InvalidOffset)?;
                    if next_bytes > LIST_VECTORS_MAX_PROCESSED_BYTES {
                        if vectors.is_empty() {
                            return Err(VectorServiceError::InvalidContext(
                                "one vector exceeds the ListVectors processing budget",
                            ));
                        }
                        more = true;
                        break 'scan;
                    }
                    let row = batch.decode_row(row_index)?;
                    let row_decoded_bytes = estimate_decoded_vector_bytes(
                        std::mem::size_of::<dto::ListOutputVector>(),
                        &row.key,
                        if return_data { row.data.as_deref() } else { None },
                        if return_metadata { row.metadata.as_ref() } else { None },
                    );
                    let next_decoded_bytes = decoded_bytes
                        .checked_add(row_decoded_bytes)
                        .ok_or(VectorDatasetError::InvalidOffset)?;
                    if next_decoded_bytes > page_permit.max_decoded_bytes() {
                        if vectors.is_empty() {
                            if !page_permit.try_grow_to_decoded(next_decoded_bytes) {
                                drop(row);
                                drop(batch);
                                drop(stream);
                                return Err(ProtocolError::new(
                                    ErrorCode::ServiceUnavailable,
                                    "Vector service is temporarily overloaded",
                                )
                                .into());
                            }
                        } else {
                            drop(row);
                            more = true;
                            break 'scan;
                        }
                    }
                    processed_bytes = next_bytes;
                    decoded_bytes = next_decoded_bytes;
                    page_permit.record_decoded_bytes(decoded_bytes);
                    offset = offset
                        .checked_add(u64::from(segments.get()))
                        .ok_or(VectorDatasetError::InvalidOffset)?;
                    vectors.push(dto::ListOutputVector {
                        key: row.key,
                        data: if return_data {
                            row.data.map(|float32| dto::VectorData { float32 })
                        } else {
                            None
                        },
                        metadata: if return_metadata {
                            row.metadata.map(Value::Object)
                        } else {
                            None
                        },
                    });
                }
                drop(batch);
                tokio::task::yield_now().await;
            }
            drop(stream);
            let next_token = if more {
                let session = match session {
                    Some(session) => session,
                    None => {
                        let session = self.new_page_session(binding, &snapshot, issued_at, SessionResults::List)?;
                        self.persist_page_session(context, &bound, &session).await?;
                        session
                    }
                };
                Some(session.token(offset)?)
            } else {
                None
            };
            bound.guard.check_held()?;
            Ok((dto::ListVectorsOutput { vectors, next_token }, page_permit))
        })
    }

    fn get_vectors<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        input: &'a dto::GetVectorsInput,
    ) -> BoxFuture<'a, Result<dto::GetVectorsOutput, VectorServiceError>> {
        Box::pin(async move {
            let result: Result<(Vec<ProjectedVector>, bool), VectorServiceError> = async {
                let bound = self.bind_current_index(context).await?;
                let snapshot = bound.engine.open_catalog_entry(&bound.access, &bound.entry).await?;
                let (records, used_key_btree) = snapshot
                    .get_with_observation(
                        &input.keys,
                        VectorProjection {
                            data: input.return_data.unwrap_or(false),
                            metadata: input.return_metadata.unwrap_or(false),
                        },
                    )
                    .await?;
                bound.guard.check_held()?;
                Ok((records, used_key_btree))
            }
            .await;
            let (records, used_key_btree) = match result {
                Ok(pair) => {
                    crate::table_catalog::record_vector_key_lookup(true, pair.1);
                    pair
                }
                Err(err) => {
                    crate::table_catalog::record_vector_key_lookup(false, false);
                    return Err(err);
                }
            };
            let _ = used_key_btree;
            Ok(dto::GetVectorsOutput {
                vectors: records
                    .into_iter()
                    .map(|record| dto::GetOutputVector {
                        key: record.key,
                        data: record.data.map(|float32| dto::VectorData { float32 }),
                        metadata: record.metadata.map(Value::Object),
                    })
                    .collect(),
            })
        })
    }

    fn query_vectors<'a>(
        &'a self,
        context: &'a dyn VectorRequestAccess,
        input: &'a dto::QueryVectorsInput,
    ) -> BoxFuture<'a, Result<PreparedVectorQuery<B>, VectorServiceError>> {
        Box::pin(async move {
            use crate::table_catalog::{
                VectorDiagnosticResourceRef, VectorIndexKind, VectorQueryDiagnosticInput, VectorQueryFallbackReason,
                VectorQueryIndexState, VectorQueryMode, VectorQueryOutcome, VectorTextQueryStats,
            };

            let started = std::time::Instant::now();
            let top_k_requested = u32::try_from(input.top_k).unwrap_or(0);
            // Continuations refer to fields by canonical position so each result stores only its scores.
            let mut fields: Vec<_> = input
                .query_texts
                .iter()
                .flatten()
                .map(|field| (field.metadata_key.as_str(), field.text.as_str()))
                .collect();
            fields.sort_unstable_by_key(|&(key, _)| key);

            let mut mode = if input.next_token.is_some() {
                VectorQueryMode::Pagination
            } else if input.query_vector.is_some() && !fields.is_empty() {
                VectorQueryMode::Hybrid
            } else if !fields.is_empty() {
                VectorQueryMode::FullText
            } else {
                VectorQueryMode::ExactScan
            };
            let mut index_state = VectorQueryIndexState::NotEligible;
            let mut ann_index_kind: Option<VectorIndexKind> = None;
            let mut index_built = false;
            let mut index_used = false;
            let mut fallback_reason = VectorQueryFallbackReason::None;
            let mut rows_read: u64 = 0;
            let mut text = VectorTextQueryStats::default();
            let mut bytes_read: u64 = 0;
            let mut io_read_ops: u64 = 0;
            let mut catalog_generation: Option<u64> = None;
            let mut manifest_version: Option<u64> = None;
            let mut snapshot_digest_sha256: Option<[u8; 32]> = None;
            let mut resource_ref = VectorDiagnosticResourceRef {
                instance_id: self.diagnostics.instance_id(),
                storage_bucket_id: context.bucket().storage_bucket_id().as_str().to_owned(),
                bucket_incarnation: context.bucket().incarnation().as_uuid(),
                table_id: String::new(),
            };

            let execution: Result<PreparedVectorQuery<B>, VectorServiceError> = async {
                let text_permit = if input.next_token.is_none() && !fields.is_empty() {
                    Some(
                        self.numeric_proof_cache
                            .acquire_text_query_upfront()
                            .await
                            .map_err(text_query_error)?,
                    )
                } else {
                    None
                };
                let issued_at = context.pagination_now();
                let bound = self.bind_current_index(context).await?;
                resource_ref =
                    VectorDiagnosticResourceRef::from_identity(self.diagnostics.instance_id(), bound.guard.resource_identity());
                catalog_generation = Some(bound.entry.head().expected_head().generation().get());
                let binding = self.page_binding(context, &bound)?;
                let (snapshot, candidates, next_token) = if let Some(token) = &input.next_token {
                    let (session, snapshot, position, session_io) =
                        self.resume_page_session(context, &bound, token, &binding).await?;
                    bytes_read = bytes_read.saturating_add(session_io.bytes_read);
                    io_read_ops = io_read_ops.saturating_add(session_io.io_read_ops);
                    manifest_version = Some(snapshot.snapshot_version());
                    snapshot_digest_sha256 = Some(snapshot.snapshot_digest());
                    let SessionResults::Query { matches } = &session.state.results else {
                        return Err(PaginationError::invalid_token().into());
                    };
                    let start = usize::try_from(position).map_err(|_| PaginationError::invalid_token())?;
                    if start == 0 || start >= matches.len() || !start.is_multiple_of(pagination::QUERY_PAGE_SIZE) {
                        return Err(PaginationError::invalid_token().into());
                    }
                    let end = start.saturating_add(pagination::QUERY_PAGE_SIZE).min(matches.len());
                    let candidates = matches[start..end]
                        .iter()
                        .map(|item| {
                            let bm25 = item
                                .bm25_bits
                                .iter()
                                .map(|(position, bits)| {
                                    let (key, _) = fields.get(*position).ok_or(PaginationError::CorruptSession)?;
                                    Ok(((*key).to_owned(), f32::from_bits(*bits)))
                                })
                                .collect::<Result<_, PaginationError>>()?;
                            Ok(QueryMatch {
                                key: item.key.clone(),
                                locator: item.locator,
                                distance_f64: item.distance_bits.map(f64::from_bits),
                                fused: item.fused_bits.map(f64::from_bits),
                                bm25,
                            })
                        })
                        .collect::<Result<_, PaginationError>>()?;
                    let next = if end < matches.len() {
                        Some(session.token(end as u64)?)
                    } else {
                        None
                    };
                    (snapshot, candidates, next)
                } else {
                    let index = &bound.index;
                    if !fields.is_empty() {
                        if index.search.mode != VectorIndexMode::Enhanced {
                            return Err(
                                ProtocolError::validation("queryTexts", "Full-text search requires an ENHANCED index").into()
                            );
                        }
                        if fields.iter().any(|(key, _)| index.search.is_building(key)) {
                            index_state = VectorQueryIndexState::BuildEligible;
                            ann_index_kind = Some(VectorIndexKind::FullText);
                            return Err(ProtocolError::validation(
                                "queryTexts",
                                "Full-text search is still building for this field",
                            )
                            .into());
                        }
                        if fields.iter().any(|(key, _)| !index.search.fields.contains_key(*key)) {
                            return Err(ProtocolError::validation(
                                "queryTexts",
                                "Metadata key is not configured for full-text search",
                            )
                            .into());
                        }
                    }
                    let filter = input
                        .filter
                        .as_ref()
                        .map(|filter| ValidatedFilter::parse(filter, &index.non_filterable_metadata_keys))
                        .transpose()?;
                    let top_k = usize::try_from(input.top_k)
                        .ok()
                        .filter(|count| *count <= 10_000)
                        .and_then(NonZeroUsize::new)
                        .ok_or_else(|| ProtocolError::validation("topK", "must be between 1 and 10000"))?;
                    let snapshot = bound.engine.open_catalog_entry(&bound.access, &bound.entry).await?;
                    manifest_version = Some(snapshot.snapshot_version());
                    snapshot_digest_sha256 = Some(snapshot.snapshot_digest());
                    #[cfg(test)]
                    bound
                        .engine
                        .pause_query_snapshot(&snapshot, &bound.entry.head().expected_head())
                        .await;
                    let query_result = snapshot
                        .query_matches_with_observation(
                            input.query_vector.as_ref().map(|v| v.float32.as_slice()),
                            &fields,
                            top_k,
                            filter,
                            text_permit,
                        )
                        .await;
                    let (mut candidates, obs) = match query_result {
                        Ok(pair) => pair,
                        Err(err) => {
                            let io = snapshot.io_snapshot();
                            bytes_read = bytes_read.saturating_add(io.read_bytes);
                            io_read_ops = io_read_ops.saturating_add(io.read_ops);
                            return Err(text_query_error(err));
                        }
                    };
                    mode = obs.mode;
                    index_state = obs.index_state;
                    ann_index_kind = obs.ann_index_kind;
                    index_built = obs.index_built;
                    index_used = obs.index_used;
                    fallback_reason = obs.fallback_reason;
                    rows_read = obs.rows_read;
                    text = obs.text;
                    let next = if candidates.len() > pagination::QUERY_PAGE_SIZE {
                        let matches = candidates
                            .iter()
                            .map(|candidate| StoredMatch {
                                key: candidate.key.clone(),
                                locator: candidate.locator,
                                distance_bits: candidate.distance_f64.map(f64::to_bits),
                                bm25_bits: fields
                                    .iter()
                                    .enumerate()
                                    .filter_map(|(position, (key, _))| {
                                        candidate.bm25.get(*key).map(|score| (position, score.to_bits()))
                                    })
                                    .collect(),
                                fused_bits: candidate.fused.map(f64::to_bits),
                            })
                            .collect();
                        let session = self.new_page_session(binding, &snapshot, issued_at, SessionResults::Query { matches })?;
                        self.persist_page_session(context, &bound, &session).await?;
                        candidates.truncate(pagination::QUERY_PAGE_SIZE);
                        Some(session.token(pagination::QUERY_PAGE_SIZE as u64)?)
                    } else {
                        None
                    };
                    (snapshot, candidates, next)
                };
                let metadata_rows = if input.return_metadata.unwrap_or(false) {
                    let locators: Vec<engine::EngineRowLocator> = candidates.iter().map(|candidate| candidate.locator).collect();
                    let rows = snapshot
                        .hydrate_rows(
                            &locators,
                            VectorProjection {
                                data: false,
                                metadata: true,
                            },
                        )
                        .await?;
                    rows_read = rows_read.saturating_add(rows.len() as u64);
                    if rows.len() != candidates.len()
                        || rows.iter().zip(&candidates).any(|(row, candidate)| row.key != candidate.key)
                    {
                        let io = snapshot.io_snapshot();
                        bytes_read = bytes_read.saturating_add(io.read_bytes);
                        io_read_ops = io_read_ops.saturating_add(io.read_ops);
                        return Err(VectorServiceError::InvalidContext("query row lookup differs from its fixed candidates"));
                    }
                    Some(rows)
                } else {
                    None
                };
                let io = snapshot.io_snapshot();
                bytes_read = bytes_read.saturating_add(io.read_bytes);
                io_read_ops = io_read_ops.saturating_add(io.read_ops);
                bound.guard.check_held()?;
                Ok(PreparedVectorQuery {
                    snapshot,
                    candidates,
                    metadata_rows,
                    return_distance: input.return_distance.unwrap_or(false),
                    return_scores: input.return_scores.unwrap_or(false),
                    next_token,
                })
            }
            .await;

            let (outcome, returned_count) = match &execution {
                Ok(prepared) => (VectorQueryOutcome::Success, u32::try_from(prepared.candidates.len()).unwrap_or(u32::MAX)),
                Err(error) => (classify_query_error(error), 0),
            };
            let duration_ns = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
            self.diagnostics.record_query(VectorQueryDiagnosticInput {
                resource: resource_ref,
                catalog_generation,
                manifest_version,
                snapshot_digest_sha256,
                mode,
                outcome,
                index_state,
                ann_index_kind,
                index_built,
                index_used,
                fallback_reason,
                top_k: top_k_requested,
                returned_count,
                rows_read,
                text,
                bytes_read,
                io_read_ops,
                duration_ns,
            });
            execution
        })
    }
}

fn text_query_error(error: VectorDatasetError) -> VectorServiceError {
    match error {
        VectorDatasetError::TextQuerySaturated => {
            ProtocolError::new(ErrorCode::ServiceUnavailable, "Vector service is temporarily overloaded").into()
        }
        other => other.into(),
    }
}

fn classify_query_error(error: &VectorServiceError) -> crate::table_catalog::VectorQueryOutcome {
    use crate::table_catalog::VectorQueryOutcome;

    match error {
        VectorServiceError::Protocol(err) if err.code() == ErrorCode::Validation => VectorQueryOutcome::ValidationError,
        VectorServiceError::Input(_)
        | VectorServiceError::Filter(_)
        | VectorServiceError::InvalidMetadataShape { .. }
        | VectorServiceError::Dataset(VectorDatasetError::InvalidVector(_) | VectorDatasetError::InvalidQueryLimit) => {
            VectorQueryOutcome::ValidationError
        }
        VectorServiceError::Pagination(err) if !matches!(err, PaginationError::CorruptSession) => {
            VectorQueryOutcome::ValidationError
        }
        _ => VectorQueryOutcome::ExecutionError,
    }
}

fn write_retry_backoff(retry_attempt: usize) -> Duration {
    let mut byte = [0_u8; 1];
    let jitter_ms = match SysRng.try_fill_bytes(&mut byte) {
        Ok(()) => 5 + u64::from(byte[0] % 21),
        Err(_) => 15,
    };
    let factor = u64::try_from(retry_attempt.max(1)).unwrap_or(u64::MAX);
    Duration::from_millis(jitter_ms.saturating_mul(factor).min(250))
}

fn mutation_request<B: TableCatalogObjectBackend>(
    bound: &BoundIndex<B>,
    operation: &str,
) -> Result<VectorPrepareRequest, VectorServiceError> {
    Ok(VectorPrepareRequest {
        parts: CatalogCommitParts {
            resource_identity: bound.guard.resource_identity().clone(),
            namespace: bound.guard.namespace().clone(),
            name: bound.guard.name().clone(),
            expected_head: bound.entry.head().expected_head(),
            commit_id: new_commit_id()?,
            operation: operation.into(),
            idempotency_key: None,
            writer: None,
        },
        index: bound.index.clone(),
    })
}

fn index_namespace() -> Result<Namespace, VectorServiceError> {
    Namespace::parse("indexes").map_err(|source| VectorServiceError::Bridge {
        operation: "construct Index namespace",
        source: Box::new(source),
    })
}

fn new_commit_id() -> Result<CatalogCommitId, VectorServiceError> {
    Ok(CatalogCommitId::try_new(Uuid::new_v4().to_string())?)
}

fn index_arn(bucket: &BucketHandle, name: &CatalogName) -> String {
    format!(
        "arn:aws:s3vectors:{}::bucket/{}/index/{}",
        bucket.region(),
        bucket.public_name().as_str(),
        name.as_str()
    )
}

fn search_fields(configurations: &[dto::TextSearchConfiguration]) -> BTreeMap<String, Option<String>> {
    configurations
        .iter()
        .map(|field| (field.metadata_key.clone(), field.language.clone()))
        .collect()
}

fn updated_fields(
    current: &SearchConfiguration,
    input: &dto::UpdateMetadataConfigurationInput,
) -> Result<BTreeMap<String, Option<String>>, ProtocolError> {
    if current.mode != VectorIndexMode::Enhanced {
        return Err(ProtocolError::validation("indexMode", "Full-text search requires an ENHANCED index"));
    }
    if current.build.is_some() {
        return Err(ProtocolError::new(ErrorCode::Conflict, "A text search configuration is still building"));
    }
    let mut fields = current.fields.clone();
    if let Some(add) = &input.add {
        let additions = search_fields(&add.text_search_configurations);
        if additions.keys().any(|key| fields.contains_key(key)) {
            return Err(ProtocolError::validation(
                "add.textSearchConfigurations",
                "Metadata key is already configured for full-text search",
            ));
        }
        if fields.len() + additions.len() > MAX_TEXT_SEARCH_CONFIGURATIONS {
            return Err(ProtocolError::validation(
                "add.textSearchConfigurations",
                "An index supports at most 10 full-text search fields",
            ));
        }
        fields.extend(additions);
    } else if let Some(delete) = &input.delete {
        for field in &delete.text_search_configurations {
            if fields.remove(&field.metadata_key).is_none() {
                return Err(ProtocolError::validation(
                    "delete.textSearchConfigurations",
                    "Metadata key is not configured for full-text search",
                ));
            }
        }
    }
    Ok(fields)
}

fn create_index_spec(
    input: &dto::CreateIndexInput,
    encryption: &VectorEffectiveEncryptionV1,
) -> Result<VectorIndexSpec, VectorServiceError> {
    let dimension = u32::try_from(input.dimension)
        .ok()
        .and_then(NonZeroU32::new)
        .filter(|value| value.get() <= 4096)
        .ok_or_else(|| ProtocolError::validation("dimension", "must be between 1 and 4096"))?;
    let keys = input
        .metadata_configuration
        .as_ref()
        .filter(|config| !config.non_filterable_metadata_keys.is_empty())
        .map(|config| validate_non_filterable_keys(&config.non_filterable_metadata_keys))
        .transpose()?
        .unwrap_or_default();
    let fields = input
        .metadata_configuration
        .as_ref()
        .map(|config| search_fields(&config.text_search_configurations))
        .unwrap_or_default();
    Ok(VectorIndexSpec {
        search: SearchConfiguration {
            mode: VectorIndexMode::Enhanced,
            fields,
            ..Default::default()
        },
        schema_version: 1,
        dimension,
        distance_metric: match input.distance_metric {
            dto::DistanceMetric::Cosine => VectorDistanceMetric::Cosine,
            dto::DistanceMetric::Euclidean => VectorDistanceMetric::Euclidean,
        },
        non_filterable_metadata_keys: keys,
        encryption_descriptor_sha256: encryption.descriptor_sha256()?,
    })
}

fn public_metric(metric: VectorDistanceMetric) -> dto::DistanceMetric {
    match metric {
        VectorDistanceMetric::Cosine => dto::DistanceMetric::Cosine,
        VectorDistanceMetric::Euclidean => dto::DistanceMetric::Euclidean,
    }
}

fn public_encryption(encryption: &VectorEffectiveEncryptionV1) -> Option<dto::EncryptionConfiguration> {
    match encryption {
        VectorEffectiveEncryptionV1::Unencrypted => None,
        VectorEffectiveEncryptionV1::Aes256 => Some(dto::EncryptionConfiguration {
            sse_type: Some(dto::SseType::Aes256),
            kms_key_arn: None,
        }),
        VectorEffectiveEncryptionV1::AwsKms { kms_key_arn, .. } => Some(dto::EncryptionConfiguration {
            sse_type: Some(dto::SseType::AwsKms),
            kms_key_arn: Some(kms_key_arn.clone()),
        }),
    }
}

#[cfg(test)]
#[path = "service/lance_service_tests.rs"]
mod lance_service_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn update_metadata_requires_the_committed_enhanced_mode() {
        let input = serde_json::from_value(serde_json::json!({
            "indexName":"papers","vectorBucketName":"reports","add":{"textSearchConfigurations":[{"metadataKey":"body"}]}
        }))
        .expect("valid metadata update");
        let classic = SearchConfiguration {
            mode: VectorIndexMode::Classic,
            ..Default::default()
        };
        assert_eq!(updated_fields(&classic, &input).expect_err("CLASSIC").code(), ErrorCode::Validation);
        assert_eq!(
            updated_fields(&SearchConfiguration::default(), &input)
                .expect("ENHANCED")
                .get("body"),
            Some(&None)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn local_index_mutation_locks_serialize_same_key_and_allow_distinct_keys() {
        let locks = LocalIndexMutationLocks::default();
        let key = ("bucket".to_string(), Uuid::new_v4(), "index".to_string(), "lance");
        let other = ("bucket".to_string(), Uuid::new_v4(), "index".to_string(), "lance");

        let held = locks.lock_key(key.clone()).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(25), locks.lock_key(key.clone()))
                .await
                .is_err(),
            "a second local writer for the same index must wait"
        );
        let other_guard = tokio::time::timeout(Duration::from_secs(1), locks.lock_key(other))
            .await
            .expect("a distinct index must not wait behind another index");
        drop(other_guard);
        drop(held);
        let _reacquired = tokio::time::timeout(Duration::from_secs(1), locks.lock_key(key))
            .await
            .expect("dropping the local writer guard must release the key");
    }

    #[test]
    fn write_retry_backoff_stays_within_scaled_bounded_window() {
        for _ in 0..32 {
            let first = write_retry_backoff(1).as_millis();
            assert!((5..=25).contains(&first), "first retry {first}ms outside 5..=25ms");
            let second = write_retry_backoff(2).as_millis();
            assert!((10..=50).contains(&second), "second retry {second}ms outside 10..=50ms");
            let capped = write_retry_backoff(100).as_millis();
            assert!((250..=250).contains(&capped), "large retry {capped}ms must cap at 250ms");
        }
    }
}
