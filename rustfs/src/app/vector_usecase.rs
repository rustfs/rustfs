// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Private application admission for verified S3 Vectors requests.

mod admission;
mod bucket;
#[cfg(test)]
pub(in crate::app) use bucket::maybe_pause_vector_bucket_after_physical_delete;
mod dataset;
mod encryption;
pub(crate) mod maintenance;
pub(crate) mod managed_objects;
mod resource_list_pagination;
mod target;
#[cfg(test)]
mod tests;

pub(crate) use crate::vector::service::by_key::{QueryByKey, QueryByKeyPage, QueryCursor, TextClause};
use crate::{
    app::{
        RequestEnvelope,
        bucket_usecase::DefaultBucketUsecase,
        storage_api::managed::{
            AccountNamespaceId, BucketHandle, BucketIncarnation, BucketIncarnationFenceGuard, BucketKind, BucketMetadata,
            BucketPublicName, StorageBucketId,
        },
    },
    runtime_sources::ServerContextSlot,
    storage_api::vector::ManagedTableId,
    table_catalog::{
        CatalogFormat, CatalogName, CatalogResourceIdentity, EcStoreTableCatalogObjectBackend, Namespace,
        ObjectTableCatalogStore, TableCatalogStoreError, VectorEffectiveEncryptionV1, VectorIndexDefinitionV1,
    },
    vector::{
        access_core::{BoundVectorRequest, BucketAuthorizationFacts, VectorAccessError, VectorTarget},
        lance::ManifestIoLimits,
        protocol::{ErrorCode, Operation, ProtocolError, Request, Response, dto, gateway::VectorGatewayService},
        service::{VectorExecution, VectorRequestId, VectorService, VectorServiceError},
    },
};
use admission::VerifiedVectorRequest;
pub(crate) use admission::{
    QueryByKeyError, check_vector_keys, execute_console_vector, list_vector_buckets_for_admin, query_vectors_by_key,
};
use futures::{FutureExt as _, future::BoxFuture};
use std::{collections::BTreeMap, num::NonZeroUsize, sync::Arc};
use target::RequestTarget;
use uuid::Uuid;

pub(crate) fn s3vectors_enabled_from_env() -> bool {
    rustfs_utils::get_env_bool(rustfs_config::ENV_S3VECTORS_ENABLE, rustfs_config::DEFAULT_S3VECTORS_ENABLE)
}

pub(crate) const VECTOR_MANIFEST_LIMITS: ManifestIoLimits = ManifestIoLimits {
    max_manifest_bytes: std::num::NonZeroU64::new(64 * 1024 * 1024).expect("positive manifest read limit"),
    max_concurrent_reads: NonZeroUsize::new(4).expect("positive manifest concurrency"),
};
pub(crate) const VECTOR_WRITE_ATTEMPTS: NonZeroUsize = NonZeroUsize::new(10).expect("positive Vector write attempt limit");

type Backend = EcStoreTableCatalogObjectBackend<crate::app::storage_api::bucket_usecase::ECStore>;
type Catalog = ObjectTableCatalogStore<Backend>;

#[derive(Clone)]
pub(crate) struct DefaultVectorUsecase {
    server: Arc<ServerContextSlot>,
    region: String,
    limits: ManifestIoLimits,
    max_write_attempts: NonZeroUsize,
    numeric_proof_cache: Arc<crate::vector::lance::LanceNumericProofCache>,
    diagnostics: Arc<crate::table_catalog::VectorDiagnostics>,
    local_mutation_locks: Arc<crate::vector::service::LocalIndexMutationLocks>,
}

pub(crate) struct AuthorizedVectorRequest {
    verified: VerifiedVectorRequest,
    target: RequestTarget,
    bucket: Option<BucketHandle>,
    catalog: Option<Arc<Catalog>>,
    resource: Option<CatalogResourceIdentity>,
    bound: BoundVectorRequest,
    reader: Arc<dataset::CandidateReader>,
    request_id: VectorRequestId,
    audit: Option<crate::app::storage_api::vector_usecase::OperationHelper>,
}

impl DefaultVectorUsecase {
    pub(crate) fn new(
        server: Arc<ServerContextSlot>,
        limits: ManifestIoLimits,
        max_write_attempts: NonZeroUsize,
    ) -> Result<Self, ProtocolError> {
        let app = server.installed_app_context().ok_or_else(unavailable)?;
        let region = app
            .region()
            .get()
            .map(|region| region.to_string())
            .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());
        Ok(Self {
            server,
            region,
            limits,
            max_write_attempts,
            numeric_proof_cache: app.vector_numeric_proof_cache(),
            diagnostics: app.vector_diagnostics(),
            local_mutation_locks: Arc::new(crate::vector::service::LocalIndexMutationLocks::default()),
        })
    }

    pub(crate) fn with_local_mutation_locks(mut self, locks: Arc<crate::vector::service::LocalIndexMutationLocks>) -> Self {
        self.local_mutation_locks = locks;
        self
    }

    #[cfg(test)]
    pub(crate) fn diagnostics(&self) -> &Arc<crate::table_catalog::VectorDiagnostics> {
        &self.diagnostics
    }

    fn buckets(&self) -> DefaultBucketUsecase {
        DefaultBucketUsecase::with_context(self.server.installed_app_context())
    }

    fn admit(&self, verified: VerifiedVectorRequest) -> BoxFuture<'_, Result<AuthorizedVectorRequest, ProtocolError>> {
        async move {
            let operation = verified.request().operation();
            let current = verified.current_envelope().await;
            let audit_envelope = match &current {
                Ok(envelope) => envelope.fork_for_authorization(),
                Err(_) => verified
                    .revoked_identity_audit_envelope()
                    .map_err(|error| protocol_error_for_operation(operation, error))?,
            };
            let helper = crate::app::storage_api::vector_usecase::OperationHelper::audit_only_named_from_view(
                &audit_envelope.audit_view(),
                operation.name(),
            );
            let envelope = match current {
                Ok(envelope) => envelope,
                Err(error) => {
                    let error = protocol_error_for_operation(operation, error);
                    complete_audit(helper, Some(&error));
                    return Err(error);
                }
            };
            match self.admit_inner(verified, &envelope).await {
                Ok(mut authorization) => {
                    authorization.audit = Some(helper);
                    Ok(authorization)
                }
                Err(error) => {
                    let error = protocol_error_for_operation(operation, error);
                    complete_audit(helper, Some(&error));
                    Err(error)
                }
            }
        }
        .boxed()
    }

    fn authorize_missing_bucket<'a>(
        &'a self,
        verified: &'a VerifiedVectorRequest,
        envelope: &'a RequestEnvelope,
        target: &'a RequestTarget,
        bucket_name: &'a str,
    ) -> BoxFuture<'a, Result<(), ProtocolError>> {
        async move {
            let request = verified.request();
            let handle = BucketHandle::try_from_parts(
                BucketKind::Vector,
                AccountNamespaceId::empty(),
                self.region.clone(),
                BucketPublicName::try_new(bucket_name.to_owned()).map_err(|_| denied())?,
                StorageBucketId::try_new("rustfs-v-00000000000000000000000000000000".into()).map_err(|_| unavailable())?,
                BucketIncarnation::try_new(Uuid::new_v4()).map_err(|_| unavailable())?,
            )
            .map_err(|_| denied())?;
            let facts = BucketAuthorizationFacts {
                handle,
                tags: BTreeMap::new(),
                policy: None,
                encryption: VectorEffectiveEncryptionV1::Unencrypted,
            };
            match target {
                RequestTarget::Bucket(_) => {
                    verified
                        .authorize_with_envelope(envelope, request, &VectorTarget::Bucket(&facts))
                        .await
                }
                RequestTarget::NewIndex { index, .. } => {
                    verified
                        .authorize_with_envelope(
                            envelope,
                            request,
                            &VectorTarget::NewIndex {
                                bucket: &facts,
                                index_name: index,
                            },
                        )
                        .await
                }
                RequestTarget::Index { index, .. } => {
                    let resource = CatalogResourceIdentity::try_new(
                        facts.handle.clone(),
                        ManagedTableId::try_new(Uuid::new_v4().to_string()).map_err(|_| unavailable())?,
                        CatalogFormat::Lance,
                    )
                    .map_err(|_| unavailable())?;
                    let definition = VectorIndexDefinitionV1 {
                        version: 1,
                        effective_encryption: VectorEffectiveEncryptionV1::Unencrypted,
                        tags: BTreeMap::new(),
                    };
                    verified
                        .authorize_with_envelope(
                            envelope,
                            request,
                            &VectorTarget::Index {
                                bucket: &facts,
                                index_name: index,
                                resource: &resource,
                                definition: &definition,
                            },
                        )
                        .await
                }
                _ => Err(denied()),
            }
        }
        .boxed()
    }

    fn authorize_missing_index<'a>(
        &'a self,
        verified: &'a VerifiedVectorRequest,
        envelope: &'a RequestEnvelope,
        target: &'a RequestTarget,
        usecase: &'a DefaultBucketUsecase,
        handle: &'a BucketHandle,
        index: &'a CatalogName,
    ) -> BoxFuture<'a, Result<(), ProtocolError>> {
        async move {
            let request = verified.request();
            let bucket_name = handle.public_name().as_str();
            let guard = match usecase.acquire_active_vector_bucket_guard(handle).await {
                Ok(guard) => guard,
                Err(error) => {
                    let mapped = bucket_error(error);
                    if mapped.code() == ErrorCode::NotFound {
                        return self.authorize_missing_bucket(verified, envelope, target, bucket_name).await;
                    }
                    return Err(mapped);
                }
            };
            let snapshot = match usecase.read_managed_bucket_metadata(handle, &guard).await {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    let mapped = bucket_error(error);
                    if mapped.code() == ErrorCode::NotFound {
                        return self.authorize_missing_bucket(verified, envelope, target, bucket_name).await;
                    }
                    return Err(mapped);
                }
            };
            let facts = bucket::authorization_facts(handle, &snapshot)?;
            let resource = CatalogResourceIdentity::try_new(
                handle.clone(),
                ManagedTableId::try_new(Uuid::new_v4().to_string()).map_err(|_| unavailable())?,
                CatalogFormat::Lance,
            )
            .map_err(|_| unavailable())?;
            let definition = VectorIndexDefinitionV1 {
                version: 1,
                effective_encryption: facts.encryption.clone(),
                tags: BTreeMap::new(),
            };
            verified
                .authorize_with_envelope(
                    envelope,
                    request,
                    &VectorTarget::Index {
                        bucket: &facts,
                        index_name: index,
                        resource: &resource,
                        definition: &definition,
                    },
                )
                .await
        }
        .boxed()
    }

    fn admit_inner<'a>(
        &'a self,
        verified: VerifiedVectorRequest,
        envelope: &'a RequestEnvelope,
    ) -> BoxFuture<'a, Result<AuthorizedVectorRequest, ProtocolError>> {
        async move {
            let request = verified.request();
            let operation = request.operation();
            let target = RequestTarget::resolve(request, &self.region)?;
            let reader = Arc::new(dataset::CandidateReader::default());
            let mut catalog = None;
            let mut resource = None;
            let initialize_directory = async {
                let app = self.server.installed_app_context().ok_or_else(unavailable)?;
                maintenance::ensure_directory_initialized(&app)
                    .await
                    .map_err(|_| unavailable())
            };
            let bucket = match &target {
                RequestTarget::Service => {
                    verified
                        .authorize_with_envelope(envelope, request, &VectorTarget::Service)
                        .await?;
                    initialize_directory.await?;
                    None
                }
                RequestTarget::NewBucket(public_name) => {
                    verified
                        .authorize_with_envelope(envelope, request, &VectorTarget::NewBucket { public_name })
                        .await?;
                    initialize_directory.await?;
                    None
                }
                RequestTarget::Bucket(name)
                | RequestTarget::NewIndex { bucket: name, .. }
                | RequestTarget::Index { bucket: name, .. } => {
                    initialize_directory.await?;
                    let usecase = self.buckets();
                    let handle = match usecase
                        .resolve_bucket_handle(
                            BucketKind::Vector,
                            &AccountNamespaceId::try_new(String::new()).map_err(|_| unavailable())?,
                            &self.region,
                            &BucketPublicName::try_new(name.clone()).map_err(|_| denied())?,
                        )
                        .await
                    {
                        Ok(handle) => handle,
                        Err(error) => {
                            let mapped = bucket_error(error);
                            if mapped.code() == ErrorCode::NotFound {
                                self.authorize_missing_bucket(&verified, envelope, &target, name).await?;
                            }
                            return Err(mapped);
                        }
                    };
                    match &target {
                        RequestTarget::Index { index, .. } => {
                            let store = match self.catalog(&handle, reader.clone()).await {
                                Ok(store) => store,
                                Err(mapped) => {
                                    if mapped.code() == ErrorCode::NotFound {
                                        self.authorize_missing_index(&verified, envelope, &target, &usecase, &handle, index)
                                            .await?;
                                    }
                                    return Err(mapped);
                                }
                            };
                            let (operation, entry) = match store.begin_vector_operation(&handle, &index_namespace()?, index).await
                            {
                                Ok(opened) => opened,
                                Err(error) => {
                                    let mapped = catalog_error(error);
                                    if mapped.code() == ErrorCode::NotFound {
                                        self.authorize_missing_index(&verified, envelope, &target, &usecase, &handle, index)
                                            .await?;
                                    }
                                    return Err(mapped);
                                }
                            };
                            let guard = operation.lifecycle_guard().map_err(catalog_error)?;
                            if let Err(error) = usecase.verify_committed_vector_bucket_directory_handle(&handle).await {
                                let mapped = bucket_error(error);
                                if mapped.code() == ErrorCode::NotFound {
                                    self.authorize_missing_bucket(&verified, envelope, &target, name).await?;
                                }
                                return Err(mapped);
                            }
                            let snapshot = match usecase.read_managed_bucket_metadata(&handle, &guard).await {
                                Ok(snapshot) => snapshot,
                                Err(error) => {
                                    let mapped = bucket_error(error);
                                    if mapped.code() == ErrorCode::NotFound {
                                        self.authorize_missing_bucket(&verified, envelope, &target, name).await?;
                                    }
                                    return Err(mapped);
                                }
                            };
                            let facts = bucket::authorization_facts(&handle, &snapshot)?;
                            verified
                                .authorize_with_envelope(
                                    envelope,
                                    request,
                                    &VectorTarget::Index {
                                        bucket: &facts,
                                        index_name: index,
                                        resource: operation.resource_identity(),
                                        definition: entry.definition(),
                                    },
                                )
                                .await?;
                            operation.check_held().map_err(catalog_error)?;
                            resource = Some(operation.resource_identity().clone());
                            catalog = Some(store);
                        }
                        RequestTarget::Bucket(_) | RequestTarget::NewIndex { .. } => {
                            let guard = match usecase.acquire_active_vector_bucket_guard(&handle).await {
                                Ok(guard) => guard,
                                Err(error) => {
                                    let mapped = bucket_error(error);
                                    if mapped.code() == ErrorCode::NotFound {
                                        self.authorize_missing_bucket(&verified, envelope, &target, name).await?;
                                    }
                                    return Err(mapped);
                                }
                            };
                            let snapshot = match usecase.read_managed_bucket_metadata(&handle, &guard).await {
                                Ok(snapshot) => snapshot,
                                Err(error) => {
                                    let mapped = bucket_error(error);
                                    if mapped.code() == ErrorCode::NotFound {
                                        self.authorize_missing_bucket(&verified, envelope, &target, name).await?;
                                    }
                                    return Err(mapped);
                                }
                            };
                            let facts = bucket::authorization_facts(&handle, &snapshot)?;
                            let target = match &target {
                                RequestTarget::NewIndex { index, .. } => VectorTarget::NewIndex {
                                    bucket: &facts,
                                    index_name: index,
                                },
                                _ => VectorTarget::Bucket(&facts),
                            };
                            verified.authorize_with_envelope(envelope, request, &target).await?;
                        }
                        _ => return Err(denied()),
                    }
                    Some(handle)
                }
            };
            if matches!(target, RequestTarget::NewIndex { .. })
                && let Some(bucket) = &bucket
            {
                catalog = Some(self.catalog(bucket, reader.clone()).await?);
            }
            let bound = BoundVectorRequest::new(request.clone(), resource.clone());
            let request_id = VectorRequestId::try_new(Uuid::new_v4()).map_err(|error| service_error(operation, error))?;
            Ok(AuthorizedVectorRequest {
                verified,
                target,
                bucket,
                catalog,
                resource,
                bound,
                reader,
                request_id,
                audit: None,
            })
        }
        .boxed()
    }

    fn catalog<'a>(
        &'a self,
        bucket: &'a BucketHandle,
        reader: Arc<dataset::CandidateReader>,
    ) -> BoxFuture<'a, Result<Arc<Catalog>, ProtocolError>> {
        async move {
            let app = self.server.installed_app_context().ok_or_else(unavailable)?;
            Ok(Arc::new(
                Catalog::for_vector_scope(Backend::new_with_managed_candidate_reader(app.object_store(), reader), bucket.clone())
                    .await
                    .map_err(catalog_error)?,
            ))
        }
        .boxed()
    }

    fn execute_authorized(
        &self,
        authorization: AuthorizedVectorRequest,
        request: Request,
    ) -> BoxFuture<'_, Result<Response, ProtocolError>> {
        async move {
            let (response, _permit) = self.execute_authorized_with_permit(authorization, request).await?;
            Ok(response)
        }
        .boxed()
    }

    fn execute_authorized_http(
        &self,
        authorization: AuthorizedVectorRequest,
        request: Request,
    ) -> BoxFuture<'_, Result<http::Response<Vec<u8>>, ProtocolError>> {
        async move {
            // Hold any `ListVectorsPagePermit` across JSON response body serialization so the
            // decoded `ListVectorsOutput` (`Vec<ListOutputVector>` + `serde_json::Value` DOM)
            // is dropped and freed before its memory reservation returns to the node pool.
            let (response, _permit) = self.execute_authorized_with_permit(authorization, request).await?;
            response.into_response()
        }
        .boxed()
    }

    fn execute_authorized_with_permit(
        &self,
        mut authorization: AuthorizedVectorRequest,
        request: Request,
    ) -> BoxFuture<'_, Result<(Response, Option<crate::vector::engine::ListVectorsPagePermit>), ProtocolError>> {
        if matches!(request, Request::ListVectors(_)) {
            // Execute read-only ListVectors inline on the caller's request future so client
            // disconnects or timeouts immediately drop the Lance scan stream, Arrow batch
            // buffers, and ListVectorsMemoryBudget permit. `OperationHelper::drop` records a
            // failure audit if cancelled mid-scan, while `ManagedLanceObjects::create_only`
            // retains `run_owned_mutation` for any already-started session object write.
            return async move {
                let helper = authorization.audit.take().ok_or_else(unavailable)?;
                let result = self.execute_owned_with_permit(authorization, &request).await;
                complete_audit(helper, result.as_ref().err());
                result
            }
            .boxed();
        }
        async move {
            let owner = self.clone();
            crate::app::storage_api::vector_usecase::run_owned_mutation(async move {
                let helper = authorization.audit.take().ok_or_else(|| OwnedExecutionError(unavailable()))?;
                let result = owner.execute_owned_with_permit(authorization, &request).await;
                complete_audit(helper, result.as_ref().err());
                result.map_err(OwnedExecutionError)
            })
            .await
            .map_err(|error| error.0)
        }
        .boxed()
    }

    #[cfg(test)]
    fn execute_owned(
        &self,
        authorization: AuthorizedVectorRequest,
        request: Request,
    ) -> BoxFuture<'_, Result<Response, ProtocolError>> {
        async move {
            let (response, _permit) = self.execute_owned_with_permit(authorization, &request).await?;
            Ok(response)
        }
        .boxed()
    }

    fn index_service(&self, authorization: &AuthorizedVectorRequest) -> Result<VectorService<Backend>, ProtocolError> {
        let catalog = authorization.catalog.as_ref().ok_or_else(unavailable)?.clone();
        Ok(VectorService::new(catalog, self.limits, self.max_write_attempts)
            .with_numeric_proof_cache(self.numeric_proof_cache.clone())
            .with_diagnostics(self.diagnostics.clone())
            .with_local_mutation_locks(self.local_mutation_locks.clone()))
    }

    fn execute_owned_with_permit<'a>(
        &'a self,
        authorization: AuthorizedVectorRequest,
        request: &'a Request,
    ) -> BoxFuture<'a, Result<(Response, Option<crate::vector::engine::ListVectorsPagePermit>), ProtocolError>> {
        async move {
            let operation = request.operation();
            let result = async {
                authorization
                    .bound
                    .require_same(request, authorization.resource.as_ref())
                    .map_err(access_error)?;
                match &authorization.target {
                    RequestTarget::Index { index, .. } | RequestTarget::NewIndex { index, .. } => {
                        let service = self.index_service(&authorization)?;
                        if matches!(request, Request::CreateIndex(_)) {
                            self.initialize_index_catalog(&authorization, index).await?;
                        }
                        let context = dataset::IndexRequest {
                            owner: self,
                            authorization: &authorization,
                            index,
                        };
                        let execution = service.execute_with_permit(&context).await;
                        #[cfg(test)]
                        if let Err(error) = &execution {
                            crate::vector::fault_test::observe_sdk_request_failure(
                                crate::vector::fault_test::SdkRequestFailureContext {
                                    instance_id: self.server.installed_app_context().map(|app| app.object_store().id),
                                    resource: authorization.resource.as_ref(),
                                    request_id: authorization.request_id.as_uuid(),
                                    http_request_id: authorization.verified.fault_http_request_id(),
                                    account: authorization.verified.fault_account(),
                                },
                                error,
                            );
                        }
                        let (execution, permit) = execution.map_err(|error| service_error_for_operation(operation, error))?;
                        let response = match execution {
                            VectorExecution::Complete(response) => response,
                            VectorExecution::QueryVectors(prepared) => Response::QueryVectors(
                                prepared
                                    .into_output()
                                    .map_err(|error| service_error_for_operation(operation, error))?,
                            ),
                        };
                        Ok((response, permit))
                    }
                    _ => Ok((self.execute_bucket(authorization, request).await?, None)),
                }
            }
            .await;
            result.map_err(|error| protocol_error_for_operation(operation, error))
        }
        .boxed()
    }
}

#[cfg(test)]
pub(crate) async fn catalog_worker_test_identity() -> (Arc<crate::runtime_sources::AppContext>, rustfs_credentials::Credentials) {
    let fixture = tests::Fixture::new().await;
    (fixture.app, fixture.credentials)
}

#[cfg(test)]
pub(crate) struct CatalogWorkerBucketDeleteReplay {
    service: DefaultVectorUsecase,
    authorization: AuthorizedVectorRequest,
    request: Request,
    execution_identity: crate::table_catalog::VectorMaintenanceExecutionIdentityV1,
}

#[cfg(test)]
impl CatalogWorkerBucketDeleteReplay {
    pub(crate) async fn execute(
        self,
        identity: &crate::table_catalog::VectorMaintenanceExecutionIdentityV1,
    ) -> Result<Response, ProtocolError> {
        let identity = identity.clone();
        crate::app::storage_api::vector_usecase::run_owned_mutation(async move {
            let Self {
                service,
                mut authorization,
                request,
                execution_identity,
            } = self;
            let helper = authorization.audit.take().ok_or_else(|| OwnedExecutionError(unavailable()))?;
            let result = async move {
                if identity != execution_identity {
                    return Err(denied());
                }
                let app = service.server.installed_app_context().ok_or_else(unavailable)?;
                let (current, _) = maintenance::resolve_identity(&app, identity.account())
                    .await
                    .map_err(|error| s3_error(error.into()))?;
                if current.user_generation() != identity.user_generation() {
                    return Err(denied());
                }
                service.execute_owned(authorization, request).await
            }
            .await;
            complete_audit(helper, result.as_ref().err());
            result.map_err(OwnedExecutionError)
        })
        .await
        .map_err(|error| error.0)
    }
}

/// Captures the same one-shot authorization owner used by the existing stale-admission tests.
#[cfg(test)]
pub(crate) async fn catalog_worker_capture_bucket_delete(
    server: Arc<ServerContextSlot>,
    expected: &BucketHandle,
    execution_identity: &crate::table_catalog::VectorMaintenanceExecutionIdentityV1,
) -> Result<CatalogWorkerBucketDeleteReplay, ProtocolError> {
    let app = server.installed_app_context().ok_or_else(unavailable)?;
    let (current, credentials) = maintenance::resolve_identity(&app, execution_identity.account())
        .await
        .map_err(|error| s3_error(error.into()))?;
    if current.user_generation() != execution_identity.user_generation() {
        return Err(denied());
    }
    let service = DefaultVectorUsecase::new(
        server.clone(),
        ManifestIoLimits {
            max_manifest_bytes: std::num::NonZeroU64::new(64 * 1024 * 1024).expect("positive worker manifest limit"),
            max_concurrent_reads: NonZeroUsize::new(4).expect("positive worker read concurrency"),
        },
        NonZeroUsize::new(3).expect("positive worker write attempts"),
    )?;
    let request = Request::DeleteVectorBucket(dto::DeleteVectorBucketInput {
        vector_bucket_name: Some(expected.public_name().as_str().into()),
        vector_bucket_arn: None,
    });
    let mut extensions = http::Extensions::new();
    extensions.insert(server.clone());
    extensions.insert(crate::app::storage_api::vector_usecase::RequestContext::fallback());
    let envelope = RequestEnvelope::from_parts(
        crate::app::RequestHead {
            method: http::Method::POST,
            uri: http::Uri::from_static("/DeleteVectorBucket"),
            headers: http::HeaderMap::new(),
            credentials: Some(
                crate::app::RequestCredentials::new(credentials.access_key, credentials.secret_key, None)
                    .map_err(|_| denied())?,
            ),
            region: Some(service.region.clone()),
            service: Some("s3vectors".into()),
        },
        extensions,
    );
    let verified = VerifiedVectorRequest::for_test(server, envelope, request.clone(), service.region.clone());
    let mut authorization = service.admit(verified).await?;
    if authorization.bucket.as_ref() != Some(expected) || authorization.catalog.is_some() || authorization.resource.is_some() {
        let error = denied();
        let helper = authorization.audit.take().ok_or_else(unavailable)?;
        complete_audit(helper, Some(&error));
        return Err(error);
    }
    Ok(CatalogWorkerBucketDeleteReplay {
        service,
        authorization,
        request,
        execution_identity: execution_identity.clone(),
    })
}

struct OwnedExecutionError(ProtocolError);

fn complete_audit(helper: crate::app::storage_api::vector_usecase::OperationHelper, error: Option<&ProtocolError>) {
    let result: rustfs_s3_types::S3Result<()> = match error {
        None => Ok(()),
        Some(error) => {
            let mut audit_error = rustfs_s3_types::S3Error::with_message(
                rustfs_s3_types::S3ErrorCode::Custom(error.code().name().into()),
                error.to_string(),
            );
            audit_error.set_status_code(error.status_code());
            Err(audit_error)
        }
    };
    drop(helper.complete_owned(&result, http::StatusCode::OK, &http::HeaderMap::new()));
}

impl From<rustfs_s3_types::S3Error> for OwnedExecutionError {
    fn from(error: rustfs_s3_types::S3Error) -> Self {
        Self(s3_error(error))
    }
}

impl VectorGatewayService for DefaultVectorUsecase {
    type Authorization = AuthorizedVectorRequest;
    fn authorize<'a>(
        &'a self,
        context: &'a rustfs_gateway::RequestContextView,
        request: &'a Request,
    ) -> rustfs_gateway::BoxFuture<'a, Result<Self::Authorization, ProtocolError>> {
        Box::pin(async move {
            self.admit(VerifiedVectorRequest::from_gateway(self.server.clone(), context, request, &self.region).await?)
                .await
        })
    }
    fn execute<'a>(
        &'a self,
        authorization: Self::Authorization,
        request: Request,
    ) -> rustfs_gateway::BoxFuture<'a, Result<Response, ProtocolError>> {
        self.execute_authorized(authorization, request)
    }
    fn execute_http<'a>(
        &'a self,
        authorization: Self::Authorization,
        request: Request,
    ) -> rustfs_gateway::BoxFuture<'a, Result<http::Response<Vec<u8>>, ProtocolError>> {
        self.execute_authorized_http(authorization, request)
    }
}

fn index_namespace() -> Result<Namespace, ProtocolError> {
    Namespace::parse("indexes").map_err(|_| unavailable())
}
fn denied() -> ProtocolError {
    ProtocolError::new(ErrorCode::AccessDenied, "Vector access is denied")
}
fn unavailable() -> ProtocolError {
    ProtocolError::new(ErrorCode::ServiceUnavailable, "Vector service is unavailable")
}
fn access_error(error: VectorAccessError) -> ProtocolError {
    match error {
        VectorAccessError::Denied | VectorAccessError::ResourceMismatch => denied(),
        VectorAccessError::Iam(_) => unavailable(),
        VectorAccessError::Policy(_) => ProtocolError::validation("policy", "invalid Vector policy"),
    }
}
fn s3_error(error: rustfs_s3_types::S3Error) -> ProtocolError {
    api_code(error.code().as_str())
}
fn api_code(code: &str) -> ProtocolError {
    ProtocolError::new(
        match code {
            "AccessDenied"
            | "InvalidAccessKeyId"
            | "ExpiredToken"
            | "InvalidToken"
            | "SignatureDoesNotMatch"
            | "KMS.AccessDeniedException" => ErrorCode::AccessDenied,
            "KMS.NotFoundException" => ErrorCode::KmsNotFound,
            "NoSuchBucket" | "NoSuchKey" | "NoSuchVersion" => ErrorCode::NotFound,
            "BucketAlreadyExists" | "BucketAlreadyOwnedByYou" | "BucketNotEmpty" | "PreconditionFailed" => ErrorCode::Conflict,
            "InvalidRequest" | "InvalidArgument" => ErrorCode::Validation,
            "SlowDown" | "ServiceUnavailable" => ErrorCode::ServiceUnavailable,
            _ => ErrorCode::InternalServer,
        },
        "Vector operation failed",
    )
}
fn bucket_error(error: crate::app::bucket_usecase::BucketResolveError) -> ProtocolError {
    use crate::app::bucket_usecase::BucketResolveError as E;
    match error {
        E::MissingIdentity => ProtocolError::new(ErrorCode::NotFound, "Vector bucket does not exist"),
        E::CapabilityUnavailable => unavailable(),
        E::Storage(error) => {
            if crate::storage_api::error::is_unreadable_config_error(&error) {
                return ProtocolError::new(ErrorCode::InternalServer, "Vector operation failed");
            }
            if let crate::app::storage_api::vector_usecase::StorageError::Io(context) = &error
                && let Some(catalog) = context
                    .get_ref()
                    .and_then(|source| source.downcast_ref::<TableCatalogStoreError>())
            {
                return catalog_error_ref(catalog);
            }
            api_code(crate::error::ApiError::from(error).code.as_str())
        }
        _ => denied(),
    }
}
fn catalog_error(error: TableCatalogStoreError) -> ProtocolError {
    catalog_error_ref(&error)
}
fn catalog_error_ref(error: &TableCatalogStoreError) -> ProtocolError {
    use TableCatalogStoreError as E;
    let code = match error {
        E::NotFound(_) | E::NamespaceNotFound(_) | E::TableNotFound(_) => ErrorCode::NotFound,
        E::AlreadyExists(_) | E::Conflict(_) => ErrorCode::Conflict,
        E::Unsupported(_) | E::Unavailable(_) | E::LockUnavailable { .. } => ErrorCode::ServiceUnavailable,
        E::Io {
            classification: crate::table_catalog::CatalogIoErrorKind::Denied,
            ..
        } => ErrorCode::AccessDenied,
        _ => ErrorCode::InternalServer,
    };
    ProtocolError::new(code, "Vector Catalog operation failed")
}
fn operation_declares_kms_exceptions(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::PutVectors | Operation::GetVectors | Operation::DeleteVectors | Operation::QueryVectors
    )
}
fn operation_declares_conflict_exception(operation: Operation) -> bool {
    matches!(
        operation,
        Operation::CreateIndex
            | Operation::CreateVectorBucket
            | Operation::DeleteVectorBucket
            | Operation::TagResource
            | Operation::UntagResource
            | Operation::UpdateMetadataConfiguration
    )
}
fn conflict_error(operation: Operation) -> ProtocolError {
    let code = if operation_declares_conflict_exception(operation) {
        ErrorCode::Conflict
    } else {
        ErrorCode::TooManyRequests
    };
    ProtocolError::new(code, "Vector Index changed")
}
fn protocol_error_for_operation(operation: Operation, error: ProtocolError) -> ProtocolError {
    let error = if error.code() == ErrorCode::Conflict && !operation_declares_conflict_exception(operation) {
        ProtocolError::new(ErrorCode::TooManyRequests, error.message())
    } else {
        error
    };
    if operation_declares_kms_exceptions(operation) {
        return error;
    }
    let message = match error.code() {
        ErrorCode::KmsDisabled => "KMS key is disabled",
        ErrorCode::KmsInvalidKeyUsage => "KMS key cannot encrypt Vector data",
        ErrorCode::KmsInvalidState => "KMS key is in an invalid state",
        ErrorCode::KmsNotFound => "KMS key was not found",
        _ => return error,
    };
    ProtocolError::new(ErrorCode::Validation, message)
}
fn service_error_for_operation(operation: Operation, error: VectorServiceError) -> ProtocolError {
    let mut source: &(dyn std::error::Error + 'static) = &error;
    loop {
        if matches!(
            source.downcast_ref::<crate::app::storage_api::vector_usecase::StorageError>(),
            Some(crate::app::storage_api::vector_usecase::StorageError::QuotaExceeded { .. })
        ) {
            return if matches!(operation, Operation::CreateIndex | Operation::PutVectors) {
                ProtocolError::new(ErrorCode::ServiceQuotaExceeded, "Vector storage quota exceeded")
            } else {
                unavailable()
            };
        }
        let next = if let Some(error) = source.downcast_ref::<std::io::Error>() {
            error.get_ref().map(|inner| inner as &(dyn std::error::Error + 'static))
        } else {
            source.source()
        };
        let Some(next) = next else {
            break;
        };
        source = next;
    }
    protocol_error_for_operation(operation, service_error(operation, error))
}
fn service_error(operation: Operation, error: VectorServiceError) -> ProtocolError {
    let mut source: &(dyn std::error::Error + 'static) = &error;
    loop {
        if let Some(error) = source.downcast_ref::<rustfs_s3_types::S3Error>() {
            return api_code(error.code().as_str());
        }
        if let Some(error) = source.downcast_ref::<crate::error::ApiError>() {
            return api_code(error.code.as_str());
        }
        let Some(next) = source.source() else {
            break;
        };
        source = next;
    }
    match error {
        VectorServiceError::Protocol(error) => error,
        VectorServiceError::Catalog(error) => catalog_error(error),
        VectorServiceError::Filter(error) => ProtocolError::validation("filter", error.to_string()),
        VectorServiceError::InvalidMetadataShape { position } => {
            ProtocolError::validation(format!("vectors[{position}].metadata"), "metadata must be a JSON object")
        }
        VectorServiceError::Dataset(crate::vector::lance::DatasetError::DuplicateInputKey { position }) => {
            ProtocolError::validation(format!("vectors[{position}].key"), "duplicate vector key in request batch")
        }
        VectorServiceError::Dataset(crate::vector::lance::DatasetError::TextSearchRequiresNewIndex) => {
            ProtocolError::validation("add.textSearchConfigurations", "Full-text search requires recreating this legacy index")
        }
        VectorServiceError::Dataset(crate::vector::lance::DatasetError::InvalidQueryLimit) => {
            ProtocolError::validation("topK", "query topK exceeds supported bounds")
        }
        VectorServiceError::Dataset(crate::vector::lance::DatasetError::InvalidOffset) => {
            ProtocolError::validation("nextToken", "invalid pagination offset")
        }
        VectorServiceError::Pagination(crate::vector::pagination::PaginationError::InvalidToken) => {
            crate::vector::pagination::PaginationError::invalid_token()
        }
        VectorServiceError::Input(error)
        | VectorServiceError::Dataset(crate::vector::lance::DatasetError::InvalidVector(error)) => {
            use crate::vector::model::VectorInputError::{
                DuplicateNonFilterableKey, InvalidNonFilterableKeyCount, InvalidNonFilterableKeyLength,
            };
            let path = match (operation, &error) {
                (Operation::QueryVectors, _) => "queryVector.float32",
                (
                    Operation::CreateIndex,
                    InvalidNonFilterableKeyCount | InvalidNonFilterableKeyLength | DuplicateNonFilterableKey,
                ) => "metadataConfiguration.nonFilterableMetadataKeys",
                (Operation::CreateIndex, _) => "dimension",
                _ => "vectors",
            };
            ProtocolError::validation(path, error.to_string())
        }
        VectorServiceError::OperationUnavailable(_) => unavailable(),
        VectorServiceError::Manifest(
            crate::vector::lance::LanceManifestError::ExpectedHeadConflict
            | crate::vector::lance::LanceManifestError::Catalog(crate::table_catalog::TableCatalogStoreError::Conflict(_)),
        ) => conflict_error(operation),
        VectorServiceError::Dataset(error) if error.is_definite_conflict() => conflict_error(operation),
        _ => ProtocolError::new(ErrorCode::InternalServer, "Vector operation failed"),
    }
}
