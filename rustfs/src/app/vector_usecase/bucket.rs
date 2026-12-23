// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::resource_list_pagination::ResourceListPagination;
use super::*;
use crate::app::storage_api::managed::{ManagedBucketConfigMutation, ManagedBucketPrecheckError};
use futures::{FutureExt as _, future::BoxFuture};
use rustfs_gateway_types::cors_tagging::{PersistedTag, PersistedTagging};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

pub(super) const LIST_INDEXES_MAX_SCANNED_OBJECTS: usize = 80 * crate::table_catalog::TABLE_CATALOG_LIST_MAX_KEYS;
const LIST_INDEXES_SCAN_DEADLINE: Duration = Duration::from_secs(15);

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VectorBucketPausePoint {
    BeforeIndexCatalogParent,
    BeforeBucketControlMutationLock,
    BeforeDirectoryUnbind,
    AfterDeletePreparation,
    AfterPhysicalDelete,
    AfterListIndexesPageFetched,
}

#[cfg(test)]
type VectorBucketPauseHook = Arc<
    dyn Fn(&BucketHandle, VectorBucketPausePoint) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>
        + Send
        + Sync,
>;

#[cfg(test)]
static VECTOR_BUCKET_PAUSE_HOOK: std::sync::Mutex<Option<VectorBucketPauseHook>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(super) struct VectorBucketPauseGuard;

#[cfg(test)]
impl VectorBucketPauseGuard {
    pub(super) fn install<F, Fut>(hook: F) -> Self
    where
        F: Fn(BucketHandle, VectorBucketPausePoint) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut slot = VECTOR_BUCKET_PAUSE_HOOK.lock().expect("vector bucket pause hook");
        assert!(slot.is_none(), "vector bucket pause hook already installed");
        *slot = Some(Arc::new(move |bucket, stage| Box::pin(hook(bucket.clone(), stage))));
        Self
    }
}

#[cfg(test)]
impl Drop for VectorBucketPauseGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = VECTOR_BUCKET_PAUSE_HOOK.lock() {
            *slot = None;
        }
    }
}

#[cfg(test)]
async fn maybe_pause_vector_bucket(bucket: &BucketHandle, stage: VectorBucketPausePoint) {
    let hook = VECTOR_BUCKET_PAUSE_HOOK.lock().expect("vector bucket pause hook").clone();
    if let Some(hook) = hook {
        hook(bucket, stage).await;
    }
}

#[cfg(test)]
pub(in crate::app) async fn maybe_pause_vector_bucket_after_physical_delete(bucket: &BucketHandle) {
    maybe_pause_vector_bucket(bucket, VectorBucketPausePoint::AfterPhysicalDelete).await;
}

#[derive(Debug, Clone, Copy)]
struct ListIndexesScanLimits {
    initial_object_scan_limit: NonZeroUsize,
    max_object_scan_limit: NonZeroUsize,
    max_scanned_objects: usize,
    #[cfg(test)]
    elapsed: Option<Duration>,
}

impl ListIndexesScanLimits {
    fn elapsed(&self, started: Instant) -> Duration {
        #[cfg(test)]
        if let Some(elapsed) = self.elapsed {
            return elapsed;
        }
        started.elapsed()
    }
}

#[cfg(test)]
#[derive(Default)]
struct ListIndexesScanOverride {
    object_scan_limit: Option<usize>,
    max_scanned_objects: Option<usize>,
    elapsed: Option<Duration>,
}

#[cfg(test)]
static LIST_INDEXES_SCAN_BUDGET_OVERRIDE: std::sync::Mutex<Option<(BucketHandle, ListIndexesScanOverride)>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
struct ListIndexesScanBudgetGuard;

#[cfg(test)]
impl ListIndexesScanBudgetGuard {
    fn install(bucket: BucketHandle, limits: ListIndexesScanOverride) -> Self {
        let mut slot = LIST_INDEXES_SCAN_BUDGET_OVERRIDE
            .lock()
            .expect("list indexes scan budget override");
        assert!(slot.is_none(), "list indexes scan budget override already installed");
        *slot = Some((bucket, limits));
        Self
    }
}

#[cfg(test)]
impl Drop for ListIndexesScanBudgetGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = LIST_INDEXES_SCAN_BUDGET_OVERRIDE.lock() {
            *slot = None;
        }
    }
}

#[cfg(test)]
pub(super) async fn with_list_indexes_scan_budget_for_test<F, T>(
    bucket: &BucketHandle,
    object_scan_limit: usize,
    max_scanned_objects: usize,
    future: F,
) -> T
where
    F: std::future::Future<Output = T>,
{
    let _guard = ListIndexesScanBudgetGuard::install(
        bucket.clone(),
        ListIndexesScanOverride {
            object_scan_limit: Some(object_scan_limit),
            max_scanned_objects: Some(max_scanned_objects),
            elapsed: None,
        },
    );
    future.await
}

#[cfg(test)]
pub(super) async fn with_list_indexes_scan_time_for_test<F, T>(
    bucket: &BucketHandle,
    elapsed: Duration,
    max_scanned_objects: Option<usize>,
    future: F,
) -> T
where
    F: std::future::Future<Output = T>,
{
    let _guard = ListIndexesScanBudgetGuard::install(
        bucket.clone(),
        ListIndexesScanOverride {
            elapsed: Some(elapsed),
            max_scanned_objects,
            ..Default::default()
        },
    );
    future.await
}

#[cfg(test)]
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct ListIndexesScanObservation {
    pub(super) catalog_pages_fetched: usize,
    pub(super) backend_list_calls: usize,
    pub(super) backend_raw_objects_scanned: usize,
    pub(super) catalog_entries_listed: usize,
    pub(super) indexes_opened: usize,
}

#[cfg(test)]
static LIST_INDEXES_SCAN_OBSERVATION: std::sync::Mutex<Option<(BucketHandle, ListIndexesScanObservation)>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
struct ListIndexesScanObservationGuard;

#[cfg(test)]
impl ListIndexesScanObservationGuard {
    fn install(bucket: BucketHandle) -> Self {
        let mut slot = LIST_INDEXES_SCAN_OBSERVATION.lock().expect("list indexes scan observation");
        assert!(slot.is_none(), "list indexes scan observation already installed");
        *slot = Some((bucket, ListIndexesScanObservation::default()));
        Self
    }
}

#[cfg(test)]
impl Drop for ListIndexesScanObservationGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = LIST_INDEXES_SCAN_OBSERVATION.lock() {
            *slot = None;
        }
    }
}

#[cfg(test)]
fn record_list_indexes_catalog_page(
    bucket: &BucketHandle,
    backend_list_calls: usize,
    raw_objects_listed: usize,
    entries_listed: usize,
) {
    if let Ok(mut slot) = LIST_INDEXES_SCAN_OBSERVATION.lock()
        && let Some((target, stats)) = slot.as_mut()
        && target == bucket
    {
        stats.catalog_pages_fetched += 1;
        stats.backend_list_calls += backend_list_calls;
        stats.backend_raw_objects_scanned += raw_objects_listed;
        stats.catalog_entries_listed += entries_listed;
    }
}

#[cfg(test)]
fn record_list_indexes_opened_index(bucket: &BucketHandle) {
    if let Ok(mut slot) = LIST_INDEXES_SCAN_OBSERVATION.lock()
        && let Some((target, stats)) = slot.as_mut()
        && target == bucket
    {
        stats.indexes_opened += 1;
    }
}

#[cfg(test)]
pub(super) async fn observe_list_indexes_scan_for_test<F, T>(bucket: &BucketHandle, future: F) -> (T, ListIndexesScanObservation)
where
    F: std::future::Future<Output = T>,
{
    let _guard = ListIndexesScanObservationGuard::install(bucket.clone());
    let output = future.await;
    let observation = LIST_INDEXES_SCAN_OBSERVATION
        .lock()
        .expect("list indexes scan observation")
        .as_ref()
        .map(|(_, stats)| *stats)
        .unwrap_or_default();
    (output, observation)
}

#[cfg_attr(not(test), allow(unused_variables))]
fn list_indexes_scan_limits(bucket: &BucketHandle, page_size: NonZeroUsize) -> ListIndexesScanLimits {
    let default_initial = Catalog::default_vector_index_list_object_scan_limit(page_size);
    let default_max = NonZeroUsize::new(crate::table_catalog::TABLE_CATALOG_LIST_MAX_KEYS).unwrap_or(default_initial);
    #[cfg(test)]
    {
        let guard = LIST_INDEXES_SCAN_BUDGET_OVERRIDE
            .lock()
            .expect("list indexes scan budget override");
        if let Some((target, limits)) = guard.as_ref()
            && target == bucket
        {
            let (initial_object_scan_limit, max_object_scan_limit) = match limits.object_scan_limit {
                Some(limit) => {
                    let scan_limit = NonZeroUsize::new(limit).unwrap_or(NonZeroUsize::MIN);
                    (scan_limit, scan_limit)
                }
                None => (default_initial, default_max),
            };
            return ListIndexesScanLimits {
                initial_object_scan_limit,
                max_object_scan_limit,
                max_scanned_objects: limits.max_scanned_objects.unwrap_or(LIST_INDEXES_MAX_SCANNED_OBJECTS),
                elapsed: limits.elapsed,
            };
        }
    }
    ListIndexesScanLimits {
        initial_object_scan_limit: default_initial,
        max_object_scan_limit: default_max,
        max_scanned_objects: LIST_INDEXES_MAX_SCANNED_OBJECTS,
        #[cfg(test)]
        elapsed: None,
    }
}

pub(super) fn authorization_facts(
    handle: &BucketHandle,
    metadata: &BucketMetadata,
) -> Result<BucketAuthorizationFacts, ProtocolError> {
    metadata.validate_bucket_handle(handle).map_err(|_| denied())?;
    let mut tags = BTreeMap::new();
    if let Some(config) = &metadata.tagging_config {
        for tag in &config.tag_set {
            let key = tag.key.as_ref().ok_or_else(unavailable)?;
            let value = tag.value.as_ref().ok_or_else(unavailable)?;
            if tags.insert(key.clone(), value.clone()).is_some() {
                return Err(unavailable());
            }
        }
    }
    Ok(BucketAuthorizationFacts {
        handle: handle.clone(),
        tags,
        policy: metadata.policy_config.clone(),
        encryption: encryption::stored(metadata)?,
    })
}

fn authorize_bucket_metadata<'a>(
    authorization: &'a AuthorizedVectorRequest,
    request: &'a Request,
    bucket: &'a BucketHandle,
    metadata: &'a BucketMetadata,
) -> BoxFuture<'a, Result<BucketAuthorizationFacts, ProtocolError>> {
    async move {
        let facts = authorization_facts(bucket, metadata)?;
        authorization
            .verified
            .authorize(request, &VectorTarget::Bucket(&facts))
            .await?;
        Ok(facts)
    }
    .boxed()
}

fn arn(handle: &BucketHandle) -> String {
    format!("arn:aws:s3vectors:{}::bucket/{}", handle.region(), handle.public_name().as_str())
}

/// Normalize residual `409 Conflict` errors (such as storage `PreconditionFailed`
/// from lock loss) on `ListVectorBuckets` / `ListIndexes`, whose botocore models
/// do not declare `ConflictException`.
pub(super) fn normalize_resource_list_error(error: ProtocolError) -> ProtocolError {
    if error.code() == ErrorCode::Conflict {
        unavailable()
    } else {
        error
    }
}

pub(super) fn map_list_indexes_non_race_conflict(message: &str) -> ProtocolError {
    if message == "Vector bucket Catalog retirement prevents ordinary admission" {
        unavailable()
    } else {
        ProtocolError::new(ErrorCode::InternalServer, "Vector Catalog operation failed")
    }
}

fn is_per_index_lifetime_conflict(message: &str) -> bool {
    message == "Vector Index lifetime changed"
}

enum AuthorizedBucketMutationPlan {
    DeleteBucket,
    MutateConfig {
        mutation: ManagedBucketConfigMutation,
        response: Response,
    },
}

fn bucket_mutation_plan(request: &Request) -> Option<AuthorizedBucketMutationPlan> {
    match request {
        Request::DeleteVectorBucket(_) => Some(AuthorizedBucketMutationPlan::DeleteBucket),
        Request::PutVectorBucketPolicy(input) => Some(AuthorizedBucketMutationPlan::MutateConfig {
            mutation: ManagedBucketConfigMutation::PutPolicy {
                policy_json: input.policy.as_bytes().to_vec(),
            },
            response: Response::PutVectorBucketPolicy(dto::PutVectorBucketPolicyOutput {}),
        }),
        Request::DeleteVectorBucketPolicy(_) => Some(AuthorizedBucketMutationPlan::MutateConfig {
            mutation: ManagedBucketConfigMutation::DeletePolicy,
            response: Response::DeleteVectorBucketPolicy(dto::DeleteVectorBucketPolicyOutput {}),
        }),
        Request::TagResource(input) => Some(AuthorizedBucketMutationPlan::MutateConfig {
            mutation: ManagedBucketConfigMutation::Tag {
                tags: input.tags.clone(),
            },
            response: Response::TagResource(dto::TagResourceOutput {}),
        }),
        Request::UntagResource(input) => Some(AuthorizedBucketMutationPlan::MutateConfig {
            mutation: ManagedBucketConfigMutation::Untag {
                keys: input.tag_keys.iter().cloned().collect(),
            },
            response: Response::UntagResource(dto::UntagResourceOutput {}),
        }),
        _ => None,
    }
}

fn validate_put_bucket_policy_input(request: &Request) -> Result<(), ProtocolError> {
    if let Request::PutVectorBucketPolicy(input) = request {
        let policy =
            serde_json::from_str(&input.policy).map_err(|_| ProtocolError::validation("policy", "invalid Vector policy"))?;
        crate::vector::access_core::validate_private_bucket_policy(&policy).map_err(access_error)?;
    }
    Ok(())
}

type AuthorizedBucketFence = (BucketIncarnationFenceGuard, Arc<BucketMetadata>, BucketAuthorizationFacts);

impl DefaultVectorUsecase {
    fn authorize_bucket_with_fence<'a>(
        &'a self,
        authorization: &'a AuthorizedVectorRequest,
        request: &'a Request,
        bucket: &'a BucketHandle,
    ) -> BoxFuture<'a, Result<AuthorizedBucketFence, ProtocolError>> {
        async move {
            let guard = self
                .buckets()
                .acquire_active_vector_bucket_guard(bucket)
                .await
                .map_err(bucket_error)?;
            let metadata = self
                .buckets()
                .read_managed_bucket_metadata(bucket, &guard)
                .await
                .map_err(bucket_error)?;
            let facts = authorize_bucket_metadata(authorization, request, bucket, &metadata).await?;
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            Ok((guard, metadata, facts))
        }
        .boxed()
    }

    pub(super) fn delete_vector_bucket_with_precheck<'a, P, PFut, E>(
        &'a self,
        identity: &'a BucketHandle,
        precheck: P,
    ) -> BoxFuture<'a, Result<(), ManagedBucketPrecheckError<E, crate::app::bucket_usecase::BucketResolveError>>>
    where
        P: FnOnce(&BucketMetadata) -> PFut + Send + 'a,
        PFut: std::future::Future<Output = Result<(), E>> + Send + 'a,
        E: Send + 'a,
    {
        async move {
            use crate::app::storage_api::vector_usecase::StorageError;

            let buckets = self.buckets();
            let store = buckets
                .checked_vector_store(identity)
                .map_err(ManagedBucketPrecheckError::Storage)?;
            let _active_cleanup = buckets
                .register_active_vector_bucket_cleanup(identity)
                .map_err(ManagedBucketPrecheckError::Storage)?;
            #[cfg(test)]
            let mut diagnostic = crate::table_catalog::CatalogRetirementDeleteProbe::begin(identity, store.id);
            let binding = buckets
                .verify_committed_vector_bucket_directory_handle(identity)
                .await
                .map_err(ManagedBucketPrecheckError::Storage)?;
            let _ = binding;
            let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(store.clone());
            let catalog = crate::table_catalog::ObjectTableCatalogStore::for_vector_scope(backend.clone(), identity.clone())
                .await
                .map_err(StorageError::other);
            #[cfg(test)]
            diagnostic.catalog_scope_returned(&catalog);
            let catalog = catalog
                .map_err(crate::app::bucket_usecase::BucketResolveError::Storage)
                .map_err(ManagedBucketPrecheckError::Storage)?;
            let prepared_identity = identity.clone();
            let deleted_resources_slot = std::sync::Mutex::new(Vec::new());
            let deleted_resources_ref = &deleted_resources_slot;
            let prepare_backend = &backend;
            #[cfg(test)]
            diagnostic.managed_started();
            #[cfg(test)]
            let mut callback_diagnostic = diagnostic.callback();
            let result = crate::app::storage_api::managed::retire_managed_bucket_with_precheck(
                &store,
                identity,
                precheck,
                move |guard| async move {
                    #[cfg(test)]
                    callback_diagnostic.entered();
                    let result = async {
                        let Some(current_binding) = crate::table_catalog::lookup_vector_bucket_directory_entry(
                            prepare_backend,
                            prepared_identity.account_namespace_id(),
                            prepared_identity.region(),
                            prepared_identity.public_name(),
                        )
                        .await
                        .map_err(StorageError::other)?
                        else {
                            return Err(StorageError::other(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                                "Vector bucket {}",
                                prepared_identity.public_name().as_str()
                            ))));
                        };
                        if current_binding.bucket_handle() != &prepared_identity {
                            return Err(StorageError::other(crate::table_catalog::TableCatalogStoreError::NotFound(format!(
                                "Vector bucket {} instance changed",
                                prepared_identity.public_name().as_str()
                            ))));
                        }
                        if !current_binding.is_committed() {
                            return Err(StorageError::other(crate::table_catalog::TableCatalogStoreError::Conflict(
                                "Vector bucket directory entry is not in Committed phase".to_string(),
                            )));
                        }
                        let expected_etag = current_binding.etag().map_err(StorageError::other)?.to_owned();
                        let deleted_resources = catalog
                            .ensure_no_active_vector_indexes(&prepared_identity, guard.clone())
                            .await
                            .map_err(StorageError::other)?;
                        if guard.is_lock_lost() {
                            return Err(StorageError::PreconditionFailed);
                        }
                        #[cfg(any(test, feature = "e2e-test-hooks"))]
                        let before_unbind_identity = prepared_identity.clone();
                        crate::table_catalog::unbind_vector_bucket_for_retirement(
                            prepare_backend,
                            &prepared_identity,
                            Some(expected_etag.as_str()),
                            Some(guard),
                            move |_staged| async move {
                                #[cfg(feature = "e2e-test-hooks")]
                                crate::app::bucket_usecase::pause_vector_bucket_for_crash(
                                    &before_unbind_identity,
                                    "before-directory-unbind",
                                )
                                .await
                                .map_err(|err| crate::table_catalog::TableCatalogStoreError::Unavailable(err.to_string()))?;
                                #[cfg(test)]
                                maybe_pause_vector_bucket(&before_unbind_identity, VectorBucketPausePoint::BeforeDirectoryUnbind)
                                    .await;
                                Ok(())
                            },
                        )
                        .await
                        .map_err(StorageError::other)?;
                        *deleted_resources_ref.lock().expect("deleted vector resources") = deleted_resources;
                        #[cfg(feature = "e2e-test-hooks")]
                        crate::app::bucket_usecase::pause_vector_bucket_for_crash(&prepared_identity, "after-delete-preparation")
                            .await?;
                        #[cfg(test)]
                        maybe_pause_vector_bucket(&prepared_identity, VectorBucketPausePoint::AfterDeletePreparation).await;
                        Ok(())
                    }
                    .await;
                    #[cfg(test)]
                    callback_diagnostic.returned(&result);
                    result
                },
            )
            .await;
            match result {
                Ok(()) => {
                    let storage_bucket = identity.storage_bucket_id().as_str();
                    let cache_adapter = crate::app::runtime_sources::current_object_data_cache_for_context(
                        self.server.installed_app_context().as_deref(),
                    );
                    let _ = crate::app::object_data_cache::invalidate_object_data_cache_bucket_after_delete(
                        &cache_adapter,
                        storage_bucket,
                    )
                    .await;
                    rustfs_scanner::record_scanner_maintenance_change(storage_bucket);
                    crate::app::bucket_usecase::notify_bucket_metadata_delete(storage_bucket.to_owned(), None);
                    #[cfg(test)]
                    diagnostic.managed_returned(&Ok::<(), StorageError>(()));
                    // Release `_active_cleanup` before waking background retirement so a
                    // peer worker task on multi-threaded Tokio never observes
                    // `is_active_cleanup(identity) == true` and drops the immediate wakeup.
                    drop(_active_cleanup);
                    let deleted_resources =
                        std::mem::take(&mut *deleted_resources_slot.lock().expect("deleted vector resources"));
                    for resource in deleted_resources {
                        self.server
                            .text_build_requests
                            .submit_deleted_resource_for_retiring_bucket(resource);
                    }
                    if let Some(app) = self.server.installed_app_context() {
                        app.vector_bucket_directory_runtime().notify_bucket_retirement();
                    }
                    Ok(())
                }
                Err(ManagedBucketPrecheckError::Storage(error)) => {
                    let probe_result = Err::<(), StorageError>(error);
                    #[cfg(test)]
                    diagnostic.managed_returned(&probe_result);
                    let Err(error) = probe_result else { unreachable!() };
                    Err(ManagedBucketPrecheckError::Storage(error.into()))
                }
                Err(ManagedBucketPrecheckError::Precheck(error)) => {
                    #[cfg(test)]
                    diagnostic.managed_returned(&Err::<(), StorageError>(StorageError::PrefixAccessDenied(
                        identity.storage_bucket_id().as_str().to_owned(),
                        String::new(),
                    )));
                    Err(ManagedBucketPrecheckError::Precheck(error))
                }
            }
        }
        .boxed()
    }

    #[cfg(test)]
    pub(super) async fn delete_vector_bucket_for_test(
        &self,
        identity: &BucketHandle,
    ) -> Result<(), crate::app::bucket_usecase::BucketResolveError> {
        match self
            .delete_vector_bucket_with_precheck(identity, |_| async { Ok::<(), std::convert::Infallible>(()) })
            .await
        {
            Ok(()) => Ok(()),
            Err(ManagedBucketPrecheckError::Precheck(never)) => match never {},
            Err(ManagedBucketPrecheckError::Storage(error)) => Err(error),
        }
    }

    fn execute_authorized_bucket_mutation<'a>(
        &'a self,
        authorization: &'a AuthorizedVectorRequest,
        request: &'a Request,
        bucket: &'a BucketHandle,
        plan: AuthorizedBucketMutationPlan,
    ) -> BoxFuture<'a, Result<Response, ProtocolError>> {
        async move {
            #[cfg(test)]
            maybe_pause_vector_bucket(bucket, VectorBucketPausePoint::BeforeBucketControlMutationLock).await;
            match plan {
                AuthorizedBucketMutationPlan::DeleteBucket => {
                    let deletion = self.delete_vector_bucket_with_precheck(bucket, |metadata| {
                        let facts = authorization_facts(bucket, metadata);
                        async move {
                            let facts = facts?;
                            authorization
                                .verified
                                .authorize(request, &VectorTarget::Bucket(&facts))
                                .await?;
                            Ok::<(), ProtocolError>(())
                        }
                    });
                    #[cfg(test)]
                    let deletion = crate::table_catalog::with_catalog_retirement_request(
                        authorization.request_id.as_uuid(),
                        authorization.verified.fault_http_request_id(),
                        deletion,
                    );
                    match deletion.await {
                        Ok(()) => Ok(Response::DeleteVectorBucket(dto::DeleteVectorBucketOutput {})),
                        Err(ManagedBucketPrecheckError::Precheck(error)) => Err(error),
                        Err(ManagedBucketPrecheckError::Storage(error)) => Err(bucket_error(error)),
                    }
                }
                AuthorizedBucketMutationPlan::MutateConfig { mutation, response } => {
                    match self
                        .buckets()
                        .mutate_managed_bucket_config_with_precheck(bucket, mutation, |metadata| {
                            let facts = authorization_facts(bucket, metadata);
                            async move {
                                let facts = facts?;
                                authorization
                                    .verified
                                    .authorize(request, &VectorTarget::Bucket(&facts))
                                    .await?;
                                validate_put_bucket_policy_input(request)
                            }
                        })
                        .await
                    {
                        Ok(_) => Ok(response),
                        Err(ManagedBucketPrecheckError::Precheck(error)) => Err(error),
                        Err(ManagedBucketPrecheckError::Storage(error)) => Err(bucket_error(error)),
                    }
                }
            }
        }
        .boxed()
    }

    pub(super) fn initialize_index_catalog<'a>(
        &'a self,
        authorization: &'a AuthorizedVectorRequest,
        index: &'a CatalogName,
    ) -> BoxFuture<'a, Result<(), ProtocolError>> {
        async move {
            let bucket = authorization.bucket.as_ref().ok_or_else(unavailable)?;
            let catalog = authorization.catalog.as_ref().ok_or_else(unavailable)?;
            let lifecycle = Arc::new(
                self.buckets()
                    .acquire_active_vector_bucket_guard(bucket)
                    .await
                    .map_err(bucket_error)?,
            );
            let metadata = self
                .buckets()
                .read_managed_bucket_metadata(bucket, &lifecycle)
                .await
                .map_err(bucket_error)?;
            let facts = authorization_facts(bucket, &metadata)?;
            authorization
                .verified
                .authorize(
                    authorization.verified.request(),
                    &VectorTarget::NewIndex {
                        bucket: &facts,
                        index_name: index,
                    },
                )
                .await?;
            #[cfg(test)]
            maybe_pause_vector_bucket(bucket, VectorBucketPausePoint::BeforeIndexCatalogParent).await;
            catalog
                .ensure_vector_catalog_parent(bucket, lifecycle.clone())
                .await
                .map_err(catalog_error)?;
            if lifecycle.is_lock_lost() {
                return Err(unavailable());
            }
            Ok(())
        }
        .boxed()
    }

    pub(super) fn execute_bucket<'a>(
        &'a self,
        authorization: AuthorizedVectorRequest,
        request: &'a Request,
    ) -> BoxFuture<'a, Result<Response, ProtocolError>> {
        async move {
            if let Request::CreateVectorBucket(input) = request {
                let envelope = authorization
                    .verified
                    .authorize(
                        request,
                        &VectorTarget::NewBucket {
                            public_name: &input.vector_bucket_name,
                        },
                    )
                    .await?;
                let effective = encryption::requested(input.encryption_configuration.as_ref(), None)?;
                encryption::preflight(&self.server, &envelope, &effective, true).await?;
                let account = AccountNamespaceId::try_new(String::new()).map_err(|_| unavailable())?;
                let public_name = BucketPublicName::try_new(input.vector_bucket_name.clone()).map_err(|_| denied())?;
                let tagging = PersistedTagging {
                    tag_set: input
                        .tags
                        .iter()
                        .flat_map(|tags| tags.iter())
                        .map(|(key, value)| PersistedTag {
                            key: Some(key.clone()),
                            value: Some(value.clone()),
                        })
                        .collect(),
                };
                let tags = if tagging.tag_set.is_empty() {
                    Vec::new()
                } else {
                    crate::app::storage_api::vector_usecase::serialize(&tagging).map_err(|_| unavailable())?
                };
                let handle = self
                    .buckets()
                    .create_vector_bucket(&account, &self.region, &public_name, encryption::configuration_xml(&effective)?, tags)
                    .await
                    .map_err(bucket_error)?;
                return Ok(Response::CreateVectorBucket(dto::CreateVectorBucketOutput {
                    vector_bucket_arn: arn(&handle),
                }));
            }
            if let Request::ListVectorBuckets(input) = request {
                authorization
                    .verified
                    .authorize(request, &VectorTarget::Service)
                    .await
                    .map_err(normalize_resource_list_error)?;
                let pagination = ResourceListPagination::for_request(self, &authorization, request, None)
                    .map_err(normalize_resource_list_error)?;
                let cursor = pagination
                    .decode(input.next_token.as_deref())
                    .map_err(normalize_resource_list_error)?;
                let account = AccountNamespaceId::try_new(String::new()).map_err(|_| unavailable())?;
                let max = usize::try_from(input.max_results.unwrap_or(500)).map_err(|_| denied())?;
                let usecase = self.buckets();
                if let Some(cursor) = &cursor
                    && let Some(anchor) = usecase
                        .resolve_listed_vector_bucket_anchor(&account, &self.region, &cursor.after)
                        .await
                        .map_err(|error| normalize_resource_list_error(bucket_error(error)))?
                {
                    pagination
                        .check_identity(cursor, &anchor, None)
                        .map_err(normalize_resource_list_error)?;
                }
                let page = usecase
                    .list_vector_buckets_page(
                        &account,
                        &self.region,
                        input.prefix.as_deref(),
                        cursor.as_ref().map(|cursor| cursor.after.as_str()),
                        max,
                    )
                    .await
                    .map_err(|error| normalize_resource_list_error(bucket_error(error)))?;
                let next_token = if page.has_more {
                    let last = page.entries.last().ok_or_else(unavailable)?;
                    Some(
                        pagination
                            .encode(last.handle.public_name().as_str(), &last.handle, None)
                            .map_err(normalize_resource_list_error)?,
                    )
                } else {
                    None
                };
                authorization
                    .verified
                    .authorize(request, &VectorTarget::Service)
                    .await
                    .map_err(normalize_resource_list_error)?;
                return Ok(Response::ListVectorBuckets(dto::ListVectorBucketsOutput {
                    vector_buckets: page
                        .entries
                        .into_iter()
                        .map(|entry| dto::VectorBucketSummary {
                            vector_bucket_name: entry.handle.public_name().as_str().into(),
                            vector_bucket_arn: arn(&entry.handle),
                            creation_time: entry.created.unix_timestamp_nanos() as f64 / 1_000_000_000.0,
                        })
                        .collect(),
                    next_token,
                }));
            }
            let bucket = authorization.bucket.as_ref().ok_or_else(unavailable)?;
            if let Some(plan) = bucket_mutation_plan(request) {
                return self
                    .execute_authorized_bucket_mutation(&authorization, request, bucket, plan)
                    .await;
            }
            if let Request::ListIndexes(input) = request {
                return self
                    .list_indexes(&authorization, request, bucket, input)
                    .await
                    .map_err(normalize_resource_list_error);
            }
            let (guard, metadata, facts) = self.authorize_bucket_with_fence(&authorization, request, bucket).await?;
            let response = match request {
                Request::GetVectorBucket(_) => Response::GetVectorBucket(dto::GetVectorBucketOutput {
                    vector_bucket: dto::VectorBucket {
                        vector_bucket_name: bucket.public_name().as_str().into(),
                        vector_bucket_arn: arn(bucket),
                        creation_time: metadata.created.unix_timestamp_nanos() as f64 / 1_000_000_000.0,
                        encryption_configuration: encryption::public_configuration(&encryption::stored(&metadata)?),
                        default_index_mode: Some(dto::IndexMode::Enhanced),
                    },
                }),
                Request::GetVectorBucketPolicy(_) => {
                    if metadata.policy_config_json.is_empty() {
                        return Err(ProtocolError::new(ErrorCode::NotFound, "The vector bucket policy does not exist"));
                    }
                    Response::GetVectorBucketPolicy(dto::GetVectorBucketPolicyOutput {
                        policy: Some(String::from_utf8(metadata.policy_config_json.clone()).map_err(|_| unavailable())?),
                    })
                }
                Request::ListTagsForResource(_) => {
                    Response::ListTagsForResource(dto::ListTagsForResourceOutput { tags: facts.tags })
                }
                Request::PutVectorBucketDefaultIndexMode(input) => {
                    if input.default_index_mode != dto::IndexMode::Enhanced {
                        return Err(ProtocolError::validation("defaultIndexMode", "only ENHANCED is supported"));
                    }
                    Response::PutVectorBucketDefaultIndexMode(dto::PutVectorBucketDefaultIndexModeOutput {})
                }
                _ => {
                    return Err(ProtocolError::new(
                        ErrorCode::InternalServer,
                        "request does not match its admitted target",
                    ));
                }
            };
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            Ok(response)
        }
        .boxed()
    }

    fn verify_list_indexes_parent_bucket<'a>(&'a self, bucket: &'a BucketHandle) -> BoxFuture<'a, Result<(), ProtocolError>> {
        async move {
            let guard = self
                .buckets()
                .acquire_active_vector_bucket_guard(bucket)
                .await
                .map_err(|error| normalize_resource_list_error(bucket_error(error)))?;
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            Ok(())
        }
        .boxed()
    }

    fn open_listed_vector_index<'a>(
        &'a self,
        catalog: &'a Catalog,
        bucket: &'a BucketHandle,
        namespace: &'a crate::table_catalog::Namespace,
        name: &'a CatalogName,
    ) -> BoxFuture<
        'a,
        Result<
            Option<(
                crate::table_catalog::VectorCatalogOperationGuard,
                crate::table_catalog::VectorCatalogEntry,
            )>,
            ProtocolError,
        >,
    > {
        async move {
            for _attempt in 0..2 {
                match catalog.begin_vector_operation(bucket, namespace, name).await {
                    Ok((operation, current)) => {
                        if operation.resource_identity().vector_bucket() != Some(bucket) {
                            self.verify_list_indexes_parent_bucket(bucket).await?;
                            return Err(unavailable());
                        }
                        operation
                            .check_held()
                            .map_err(|error| normalize_resource_list_error(catalog_error(error)))?;
                        return Ok(Some((operation, current)));
                    }
                    Err(
                        TableCatalogStoreError::NotFound(_)
                        | TableCatalogStoreError::NamespaceNotFound(_)
                        | TableCatalogStoreError::TableNotFound(_),
                    ) => {
                        self.verify_list_indexes_parent_bucket(bucket).await?;
                        return Ok(None);
                    }
                    Err(TableCatalogStoreError::Conflict(message)) if is_per_index_lifetime_conflict(&message) => {
                        self.verify_list_indexes_parent_bucket(bucket).await?;
                    }
                    Err(TableCatalogStoreError::Conflict(message)) => {
                        self.verify_list_indexes_parent_bucket(bucket).await?;
                        return Err(map_list_indexes_non_race_conflict(&message));
                    }
                    Err(TableCatalogStoreError::Internal(message)) => {
                        self.verify_list_indexes_parent_bucket(bucket).await?;
                        return Err(catalog_error(TableCatalogStoreError::Internal(message)));
                    }
                    Err(error) => return Err(normalize_resource_list_error(catalog_error(error))),
                }
            }
            self.verify_list_indexes_parent_bucket(bucket).await?;
            Err(unavailable())
        }
        .boxed()
    }

    fn list_indexes<'a>(
        &'a self,
        authorization: &'a AuthorizedVectorRequest,
        request: &'a Request,
        bucket: &'a BucketHandle,
        input: &'a dto::ListIndexesInput,
    ) -> BoxFuture<'a, Result<Response, ProtocolError>> {
        async move {
            use crate::table_catalog::VectorIndexListPrefix;

            // Authorize against the authoritative bucket state before touching the Catalog,
            // then drop the fence so Catalog list/read methods do not nest lifecycle locks.
            let (pre_guard, _, _) = self
                .authorize_bucket_with_fence(authorization, request, bucket)
                .await
                .map_err(normalize_resource_list_error)?;
            drop(pre_guard);

            let pagination = ResourceListPagination::for_request(self, authorization, request, Some(bucket))
                .map_err(normalize_resource_list_error)?;
            let position = pagination
                .decode(input.next_token.as_deref())
                .map_err(normalize_resource_list_error)?;
            let list_prefix = input
                .prefix
                .as_deref()
                .map(VectorIndexListPrefix::from_requested)
                .transpose()
                .map_err(|error| normalize_resource_list_error(catalog_error(error)))?;
            let max = usize::try_from(input.max_results.unwrap_or(500)).map_err(|_| denied())?;
            let raw_page_size = max.checked_add(1).ok_or_else(unavailable)?;
            let page_size = NonZeroUsize::new(raw_page_size).ok_or_else(unavailable)?;
            let scan_limits = list_indexes_scan_limits(bucket, page_size);
            let catalog = match self.catalog(bucket, authorization.reader.clone()).await {
                Ok(catalog) => catalog,
                Err(error) => {
                    self.verify_list_indexes_parent_bucket(bucket).await?;
                    return Err(normalize_resource_list_error(error));
                }
            };
            let namespace = index_namespace()?;
            let mut cursor = if let Some(position) = &position {
                let name = CatalogName::parse(&position.after).map_err(|_| unavailable())?;
                let mut anchor_verified = false;
                for _attempt in 0..2 {
                    match catalog.begin_vector_operation(bucket, &namespace, &name).await {
                        Ok((operation, _)) => {
                            let resource = operation.resource_identity();
                            if resource.vector_bucket() != Some(bucket) {
                                self.verify_list_indexes_parent_bucket(bucket).await?;
                                return Err(unavailable());
                            }
                            pagination.check_identity(position, bucket, Some(resource.table_id().as_str()))?;
                            operation
                                .check_held()
                                .map_err(|error| normalize_resource_list_error(catalog_error(error)))?;
                            anchor_verified = true;
                            break;
                        }
                        Err(
                            TableCatalogStoreError::NotFound(_)
                            | TableCatalogStoreError::NamespaceNotFound(_)
                            | TableCatalogStoreError::TableNotFound(_),
                        ) => {
                            self.verify_list_indexes_parent_bucket(bucket).await?;
                            anchor_verified = true;
                            break;
                        }
                        Err(TableCatalogStoreError::Conflict(message)) if is_per_index_lifetime_conflict(&message) => {
                            self.verify_list_indexes_parent_bucket(bucket).await?;
                        }
                        Err(TableCatalogStoreError::Conflict(message)) => {
                            self.verify_list_indexes_parent_bucket(bucket).await?;
                            return Err(map_list_indexes_non_race_conflict(&message));
                        }
                        Err(TableCatalogStoreError::Internal(message)) => {
                            self.verify_list_indexes_parent_bucket(bucket).await?;
                            return Err(catalog_error(TableCatalogStoreError::Internal(message)));
                        }
                        Err(error) => return Err(normalize_resource_list_error(catalog_error(error))),
                    }
                }
                if !anchor_verified {
                    // Anchor index lifetime kept changing across retries (`Vector Index lifetime changed`)
                    // while the parent bucket remained the same, so its table_id cannot match the token.
                    return Err(ProtocolError::validation("nextToken", "Invalid continuation token"));
                }
                Some(
                    catalog
                        .vector_index_list_cursor_after(bucket, &namespace, &name)
                        .map_err(|error| normalize_resource_list_error(catalog_error(error)))?,
                )
            } else {
                None
            };

            let mut indexes = Vec::with_capacity(max.min(64));
            let mut last_returned: Option<(String, String)> = None;
            let mut next_token = None;
            let mut scanned_raw_objects = 0usize;
            let mut current_object_scan_limit = scan_limits.initial_object_scan_limit;
            let scan_started = Instant::now();

            'pages: loop {
                if scanned_raw_objects >= scan_limits.max_scanned_objects
                    || scan_limits.elapsed(scan_started) >= LIST_INDEXES_SCAN_DEADLINE
                {
                    return Err(ProtocolError::new(
                        ErrorCode::ServiceUnavailable,
                        "Vector Index prefix scan budget exceeded",
                    ));
                }
                let remaining_object_budget = scan_limits.max_scanned_objects - scanned_raw_objects;
                let request_object_scan_limit = NonZeroUsize::new(current_object_scan_limit.get().min(remaining_object_budget))
                    .ok_or_else(|| {
                    ProtocolError::new(ErrorCode::ServiceUnavailable, "Vector Index prefix scan budget exceeded")
                })?;

                let page = match catalog
                    .list_vector_indexes_page_with_scan_limit(
                        bucket,
                        &namespace,
                        list_prefix.as_ref(),
                        cursor.as_deref(),
                        page_size,
                        request_object_scan_limit,
                    )
                    .await
                {
                    Ok(page) => page,
                    Err(TableCatalogStoreError::Conflict(message)) => {
                        self.verify_list_indexes_parent_bucket(bucket).await?;
                        return Err(map_list_indexes_non_race_conflict(&message));
                    }
                    Err(error) => {
                        if matches!(error, TableCatalogStoreError::NotFound(_) | TableCatalogStoreError::Internal(_)) {
                            self.verify_list_indexes_parent_bucket(bucket).await?;
                        }
                        return Err(normalize_resource_list_error(catalog_error(error)));
                    }
                };
                scanned_raw_objects = scanned_raw_objects.saturating_add(page.raw_objects_listed);
                let skipped_non_active_objects = page.skipped_objects > 0;
                #[cfg(test)]
                record_list_indexes_catalog_page(bucket, page.backend_list_calls, page.raw_objects_listed, page.entries.len());
                #[cfg(test)]
                maybe_pause_vector_bucket(bucket, VectorBucketPausePoint::AfterListIndexesPageFetched).await;

                for listed in page.entries {
                    if let Some(prefix) = input.prefix.as_deref()
                        && !listed.table.starts_with(prefix)
                    {
                        break 'pages;
                    }
                    if indexes.len() == max {
                        let (name, table_id) = last_returned.as_ref().ok_or_else(unavailable)?;
                        next_token = Some(pagination.encode(name, bucket, Some(table_id))?);
                        break 'pages;
                    }
                    let name = CatalogName::parse(&listed.table).map_err(|_| unavailable())?;
                    #[cfg(test)]
                    record_list_indexes_opened_index(bucket);
                    let Some((operation, current)) = self.open_listed_vector_index(&catalog, bucket, &namespace, &name).await?
                    else {
                        continue;
                    };
                    let table_id = operation.resource_identity().table_id().as_str().to_owned();
                    last_returned = Some((listed.table.clone(), table_id));
                    indexes.push(dto::IndexSummary {
                        vector_bucket_name: bucket.public_name().as_str().into(),
                        index_name: listed.table,
                        index_arn: format!("{}/index/{}", arn(bucket), name.as_str()),
                        creation_time: current.created_at().map_err(catalog_error)?.unix_timestamp_nanos() as f64
                            / 1_000_000_000.0,
                    });
                }
                match page.next_cursor {
                    Some(next) if cursor.as_ref() != Some(&next) => {
                        if skipped_non_active_objects {
                            current_object_scan_limit = scan_limits.max_object_scan_limit;
                        }
                        cursor = Some(next);
                    }
                    Some(_) => return Err(unavailable()),
                    None => break,
                }
            }

            let (_post_guard, _, _) = self.authorize_bucket_with_fence(authorization, request, bucket).await?;
            Ok(Response::ListIndexes(dto::ListIndexesOutput { next_token, indexes }))
        }
        .boxed()
    }
}
