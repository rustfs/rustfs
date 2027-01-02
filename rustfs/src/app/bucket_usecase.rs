// Copyright 2024 RustFS Team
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

//! Bucket application use-case contracts.
//!
//! The struct, admission control and helpers shared by every configuration family stay here. Each family
//! keeps its operations and their tests in its own file under `bucket_usecase/`.

use super::storage_api::bucket_usecase::ECStore;
use super::storage_api::managed;
use super::storage_api::managed::{
    AccountNamespaceId, BucketHandle, BucketIdentityError, BucketIncarnationFenceGuard, BucketKind, BucketPublicName,
    StorageBucketId,
};

#[cfg(test)]
pub(crate) type ManagedBucketSnapshotList = Vec<(BucketHandle, Arc<managed::BucketMetadata>)>;

use super::storage_api::bucket_usecase::StorageObjectInfo as ObjectInfo;
#[cfg(test)]
use super::storage_api::bucket_usecase::access::ReqInfo;
use super::storage_api::bucket_usecase::access::{
    authorize_request, bucket_config_mutation_incarnation, log_list_buckets_iam_explicit_deny,
    log_list_buckets_iam_implicit_deny, prepare_list_buckets_iam_authorization, prepare_odm_read_generation, req_info_ref,
};
#[cfg(test)]
use super::storage_api::bucket_usecase::bucket::target::BucketTarget;
use super::storage_api::bucket_usecase::bucket::{
    lifecycle::bucket_lifecycle_ops::{
        LIFECYCLE_MALFORMED_XML_ERROR_KIND, enqueue_expiry_for_existing_objects, enqueue_transition_for_existing_objects,
        run_stale_multipart_upload_cleanup_once, validate_lifecycle_config, validate_transition_tier,
    },
    metadata::{
        BUCKET_ACCELERATE_CONFIG, BUCKET_CORS_CONFIG, BUCKET_LIFECYCLE_CONFIG, BUCKET_NOTIFICATION_CONFIG, BUCKET_POLICY_CONFIG,
        BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG, BUCKET_REPLICATION_CONFIG, BUCKET_REQUEST_PAYMENT_CONFIG, BUCKET_SSECONFIG,
        BUCKET_TARGETS_FILE, BUCKET_VERSIONING_CONFIG, BUCKET_WEBSITE_CONFIG,
    },
    metadata_sys,
    policy_sys::PolicySys,
    replication::{
        OperatorRuleContract, ReplicationTargetValidationError, invalid_replication_config_status_field,
        merge_user_replication_config, replication_target_arns, should_remove_replication_target,
        unsupported_replication_config_field, validate_replication_config_structure, validate_replication_config_target_arns,
    },
    target::{BucketTargetType, BucketTargets},
    utils::{BucketConfigXml, serialize},
    versioning_sys::BucketVersioningSys,
};
#[cfg(test)]
use super::storage_api::bucket_usecase::contract::bucket::DeleteBucketOptions;
use super::storage_api::bucket_usecase::contract::bucket::{BucketOperations, BucketOptions, MakeBucketOptions};
use super::storage_api::bucket_usecase::contract::list::{
    ListObjectVersionsInfo as StorageListObjectVersionsInfo, ListObjectsV2Info as StorageListObjectsV2Info,
};
use super::storage_api::bucket_usecase::error::StorageError;
use super::storage_api::bucket_usecase::helper::{OperationHelper, spawn_background_with_context, spawn_detached_mutation_owner};
use super::storage_api::bucket_usecase::s3_api::bucket::{
    ListObjectVersionsParams, ListObjectsV2Params, encode_list_objects_v2_continuation_token, parse_list_object_versions_params,
    parse_list_objects_v2_params, rustfs_owner,
};
use super::storage_api::bucket_usecase::{get_validated_store, request_context, validate_list_object_unordered_with_delimiter};
#[cfg(feature = "diagnostic-read-version-caller")]
use super::storage_api::diagnostic;
use crate::app::RequestEnvelope;
use crate::app::bucket_list_through as list_through;
use crate::app::dto_values;
use crate::app::object_data_cache::invalidate_object_data_cache_bucket_after_delete;
use crate::app::runtime_sources::{
    AppContext, current_app_context, current_encryption_service, current_notification_system,
    current_notification_system_for_context, current_notify_interface_for_context, current_object_data_cache_for_context,
    current_object_store_handle_for_context,
};
use crate::app::table_list_isolation;
use crate::auth::get_condition_values_with_client_info;
use crate::bucket_engine::{self, EngineRegistry};
use crate::error::ApiError;
use crate::site_replication::{
    cancel_site_replication_delete_bucket, commit_site_replication_delete_bucket, prepare_site_replication_delete_bucket,
    site_replication_bucket_meta_hook, site_replication_make_bucket_hook, with_site_replication_bucket_mutation_lock,
};
use crate::storage::storage_api::lock_bucket_targets_metadata;
use futures::{FutureExt as _, future::BoxFuture};
use http::StatusCode;
use metrics::counter;
use rustfs_config::RUSTFS_REGION;
use rustfs_gateway_types::OpaqueString;
use rustfs_gateway_types::cors_tagging::{PersistedCorsConfiguration, PersistedTagging};
use rustfs_gateway_types::dto as gateway_dto;
use rustfs_gateway_types::persistence::{
    PersistedBucketEncryptionConfiguration, PersistedNotificationConfiguration,
    PersistedObjectLockConfiguration as ObjectLockConfiguration, PersistedPublicAccessBlockConfiguration,
    PersistedVersioningConfiguration,
};
use rustfs_gateway_types::persistence::{PersistedLifecycleConfiguration, PersistedReplicationConfiguration};
use rustfs_madmin::{SITE_REPL_API_VERSION, SRBucketMeta};
use rustfs_policy::policy::{
    action::{Action, S3Action},
    {BucketPolicy, BucketPolicyArgs, Effect},
};
use rustfs_s3_ops::S3Operation;
use rustfs_s3_types::{Region, S3Error, S3ErrorCode, S3Result};
use rustfs_targets::{
    EventName,
    arn::{ARN, TargetID, TargetIDError},
};
use rustfs_utils::http::get_header;
use rustfs_utils::obj::extract_user_defined_metadata;
use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    fmt::Display,
    future::Future,
    io::Write,
    sync::{Arc, LazyLock},
    time::Duration,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, TryAcquireError};
use tracing::{Instrument as _, debug, error, info, instrument, warn};

mod accelerate;
mod acl;
mod core;
pub(crate) use self::core::requested_location_constraint;
mod cors;
pub(crate) use cors::replace_bucket_cors;
#[cfg(test)]
mod delete_config_tests;
mod encryption;
pub(crate) use encryption::replace_bucket_encryption;
#[cfg(test)]
mod guards;
mod lifecycle;
pub(crate) use lifecycle::{
    PreparedLifecycleConfiguration, replace_bucket_standard_lifecycle, set_lifecycle_item, validate_lifecycle_rule_status,
};
mod list_object_versions;
pub(crate) mod list_objects;
mod listing;
mod logging;
mod notification;
pub(crate) use notification::NotificationDestination;
mod object_lock;
pub(crate) use object_lock::{replace_bucket_object_lock_retention, validate_object_lock_configuration_input};
pub(crate) use versioning::replace_bucket_versioning_status;
mod policy;
pub(crate) use policy::{bucket_policy_has_unconditional_public_grant, replace_bucket_policy};
mod public_access_block;
mod replication;
pub(crate) use replication::validate_replication_config_targets;
mod request_payment;
mod tagging;
pub(crate) use tagging::replace_bucket_tags;
#[cfg(test)]
mod test_support;
mod versioning;
pub(crate) use versioning::{validate_versioning_configuration_shape, versioning_configuration_excludes_keys};
mod website;

const LOG_COMPONENT_APP: &str = "app";
const LOG_SUBSYSTEM_BUCKET: &str = "bucket";
const BUCKET_OPERATION_CONCURRENCY: usize = 8;
const BUCKET_OPERATION_QUEUE_CAPACITY: usize = 128;
const BUCKET_OPERATION_QUEUE_TIMEOUT: Duration = Duration::from_secs(30);
static BUCKET_OPERATION_ADMISSION: LazyLock<Arc<BucketOperationAdmission>> = LazyLock::new(|| {
    Arc::new(BucketOperationAdmission::new(
        BUCKET_OPERATION_CONCURRENCY,
        BUCKET_OPERATION_QUEUE_CAPACITY,
    ))
});

struct BucketOperationAdmission {
    active: Arc<Semaphore>,
    waiting: Semaphore,
    in_flight: Arc<Semaphore>,
}

impl BucketOperationAdmission {
    fn new(concurrency: usize, queue_capacity: usize) -> Self {
        Self {
            active: Arc::new(Semaphore::new(concurrency)),
            waiting: Semaphore::new(queue_capacity),
            in_flight: Arc::new(Semaphore::new(concurrency + queue_capacity)),
        }
    }

    fn acquire(&self, operation: &'static str) -> BoxFuture<'_, S3Result<(OwnedSemaphorePermit, OwnedSemaphorePermit)>> {
        async move {
            // Reserve the entire operation before mutation, including post-commit
            // work that can outlive both its execution slot and the request.
            let in_flight = self.in_flight.clone().try_acquire_owned().map_err(|err| match err {
                TryAcquireError::NoPermits => bucket_admission_slow_down(operation, "in-flight limit reached"),
                TryAcquireError::Closed => bucket_admission_closed(operation),
            })?;
            match self.active.clone().try_acquire_owned() {
                Ok(permit) => return Ok((permit, in_flight)),
                Err(TryAcquireError::Closed) => return Err(bucket_admission_closed(operation)),
                Err(TryAcquireError::NoPermits) => {}
            }

            // Wait on the request task; only admitted mutations become detached tasks.
            // The queue permit bounds waiting requests and is released on cancellation.
            let _waiting = self.waiting.try_acquire().map_err(|err| match err {
                TryAcquireError::NoPermits => bucket_admission_slow_down(operation, "queue is full"),
                TryAcquireError::Closed => bucket_admission_closed(operation),
            })?;
            let active = tokio::time::timeout(BUCKET_OPERATION_QUEUE_TIMEOUT, self.active.clone().acquire_owned())
                .await
                .map_err(|_| bucket_admission_slow_down(operation, "queue wait timed out"))?
                .map_err(|_| bucket_admission_closed(operation))?;
            Ok((active, in_flight))
        }
        .boxed()
    }
}

fn bucket_admission_closed(operation: &'static str) -> S3Error {
    S3Error::with_message(S3ErrorCode::InternalError, format!("{operation} admission closed"))
}

fn bucket_admission_slow_down(operation: &'static str, reason: &'static str) -> S3Error {
    let mut error = S3Error::with_message(S3ErrorCode::SlowDown, format!("{operation} {reason}; retry later"));
    let mut headers = http::HeaderMap::new();
    headers.insert(http::header::RETRY_AFTER, http::HeaderValue::from_static("1"));
    error.set_headers(headers);
    error
}
use urlencoding::encode;

fn serialize_config<T: BucketConfigXml>(value: &T) -> S3Result<Vec<u8>> {
    serialize(value).map_err(to_internal_error)
}

fn update_bucket_config_for_incarnation<'a>(
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Option<uuid::Uuid>,
) -> BoxFuture<'a, Result<time::OffsetDateTime, StorageError>> {
    async move {
        match expected_incarnation_id {
            Some(incarnation_id) => metadata_sys::update_if_incarnation(bucket, config_file, data, incarnation_id).await,
            None => metadata_sys::update(bucket, config_file, data).await,
        }
    }
    .boxed()
}

fn delete_bucket_config_for_incarnation<'a>(
    bucket: &'a str,
    config_file: &'a str,
    expected_incarnation_id: Option<uuid::Uuid>,
) -> BoxFuture<'a, Result<time::OffsetDateTime, StorageError>> {
    async move {
        match expected_incarnation_id {
            Some(incarnation_id) => metadata_sys::delete_if_incarnation(bucket, config_file, incarnation_id).await,
            None => metadata_sys::delete(bucket, config_file).await,
        }
    }
    .boxed()
}

fn to_internal_error(err: impl Display) -> S3Error {
    S3Error::with_message(S3ErrorCode::InternalError, format!("{err}"))
}

/// `updated_at` is the time the local write stored. A later one would let the item win on a peer over
/// a change made there at the same moment, while the peer's item wins here: the values swap for good.
pub(crate) fn sr_bucket_meta_item(bucket: String, item_type: &str, updated_at: time::OffsetDateTime) -> SRBucketMeta {
    SRBucketMeta {
        bucket,
        r#type: item_type.to_string(),
        updated_at: Some(updated_at),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        derived_rule_contract: true,
        ..Default::default()
    }
}

fn notify_bucket_metadata_reload(
    bucket: String,
    operation: &'static str,
    request_context: Option<request_context::RequestContext>,
    scanner_maintenance_change: bool,
) -> BoxFuture<'static, ()> {
    notify_bucket_metadata_reload_with_context(bucket, operation, request_context, scanner_maintenance_change, None)
}

pub(crate) fn publish_hourly_lifecycle_update<'a>(
    bucket: String,
    store: Arc<ECStore>,
    context: Arc<AppContext>,
    request_context: Option<request_context::RequestContext>,
    config: &'a metadata_sys::HourlyLifecycleConfiguration,
) -> BoxFuture<'a, ()> {
    async move {
        notify_bucket_metadata_reload_with_context(
            bucket.clone(),
            "put hourly lifecycle",
            request_context.clone(),
            true,
            Some(context),
        )
        .await;
        if config.has_active_rules("") {
            lifecycle::spawn_expiry_scan(store, bucket, request_context);
        }
    }
    .boxed()
}

pub(crate) fn notify_table_bucket_metadata_reload(
    bucket: String,
    operation: &'static str,
    app_context: Option<Arc<AppContext>>,
) -> BoxFuture<'static, ()> {
    notify_bucket_metadata_reload_with_context(bucket, operation, None, false, app_context)
}

#[cfg(test)]
type BucketMetadataReloadObserver = Box<dyn Fn(bool, &'static str, bool) + Send + Sync>;

#[cfg(test)]
tokio::task_local! {
    static BUCKET_METADATA_RELOAD_PROBE: (String, BucketMetadataReloadObserver);
}

#[cfg(test)]
type ListManagedBucketsPauseHook = Arc<dyn Fn() -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[cfg(test)]
static LIST_MANAGED_BUCKETS_PAUSE_HOOK: std::sync::Mutex<Option<ListManagedBucketsPauseHook>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) struct ListManagedBucketsPauseGuard;

#[cfg(test)]
impl ListManagedBucketsPauseGuard {
    pub(crate) fn install<F, Fut>(hook: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut slot = LIST_MANAGED_BUCKETS_PAUSE_HOOK.lock().expect("list managed buckets hook");
        assert!(slot.is_none(), "list_managed_buckets pause hook already installed");
        *slot = Some(Arc::new(move || Box::pin(hook())));
        Self
    }
}

#[cfg(test)]
impl Drop for ListManagedBucketsPauseGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = LIST_MANAGED_BUCKETS_PAUSE_HOOK.lock() {
            *slot = None;
        }
    }
}

#[cfg(test)]
fn record_bucket_metadata_reload(bucket: &str, completed: bool, operation: &'static str, scanner_maintenance_change: bool) {
    let _ = BUCKET_METADATA_RELOAD_PROBE.try_with(|(observed_bucket, record)| {
        if observed_bucket == bucket {
            record(completed, operation, scanner_maintenance_change);
        }
    });
}

pub(crate) fn notify_bucket_metadata_reload_with_context(
    bucket: String,
    operation: &'static str,
    request_context: Option<request_context::RequestContext>,
    scanner_maintenance_change: bool,
    app_context: Option<Arc<AppContext>>,
) -> BoxFuture<'static, ()> {
    async move {
        #[cfg(test)]
        record_bucket_metadata_reload(&bucket, false, operation, scanner_maintenance_change);
        #[cfg(test)]
        let observed_bucket = bucket.clone();

        record_local_scanner_maintenance_reload(&bucket, scanner_maintenance_change);
        // Keep reload detached across request cancellation, but wait before a healthy peer can serve the previous config.
        let (completed_tx, completed_rx) = tokio::sync::oneshot::channel();
        spawn_background_with_context(request_context, async move {
            let notification_sys = if let Some(context) = app_context.as_deref() {
                current_notification_system_for_context(Some(context))
            } else {
                current_notification_system()
            };
            if let Some(notification_sys) = notification_sys {
                let result = if scanner_maintenance_change {
                    notification_sys.load_bucket_metadata_for_scanner_maintenance(&bucket).await
                } else {
                    notification_sys.load_bucket_metadata(&bucket).await
                };
                if let Err(err) = result {
                    warn!(bucket = %bucket, error = %err, "failed to notify peers after {operation}");
                }
            }
            let _ = completed_tx.send(());
        });
        let completed = completed_rx.await;
        #[cfg(test)]
        if completed.is_ok() {
            record_bucket_metadata_reload(&observed_bucket, true, operation, scanner_maintenance_change);
        }
        let _ = completed;
    }
    .boxed()
}

fn record_local_scanner_maintenance_reload(bucket: &str, scanner_maintenance_change: bool) {
    if scanner_maintenance_change {
        rustfs_scanner::record_scanner_maintenance_change(bucket);
    }
}

/// Notify peers to drop their cached metadata for a bucket that was just deleted,
/// so they stop serving stale bucket configuration. Runs in the background to
/// avoid blocking the delete response.
pub(crate) fn notify_bucket_metadata_delete(bucket: String, request_context: Option<request_context::RequestContext>) {
    spawn_background_with_context(request_context, async move {
        if let Some(notification_sys) = current_notification_system() {
            for peer_err in notification_sys
                .delete_bucket_metadata(&bucket)
                .await
                .into_iter()
                .filter(|e| e.err.is_some())
            {
                warn!(
                    bucket = %bucket,
                    host = %peer_err.host,
                    error = ?peer_err.err,
                    "failed to notify peer to delete bucket metadata"
                );
            }
        }
    });
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum BucketResolveError {
    #[error(transparent)]
    InvalidIdentity(#[from] BucketIdentityError),
    #[error("bucket identity is missing")]
    MissingIdentity,
    #[error("bucket kind differs from the requested kind")]
    KindMismatch,
    #[error("bucket identity differs from the requested identity")]
    IdentityMismatch,
    #[error("managed bucket deployment capability is unavailable")]
    CapabilityUnavailable,
    #[error(transparent)]
    Storage(#[from] StorageError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListedVectorBucketSummary {
    pub handle: BucketHandle,
    pub created: time::OffsetDateTime,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct VectorBucketListStats {
    pub catalog_list_pages: usize,
    pub catalog_keys_listed: usize,
    pub catalog_records_read: usize,
    pub physical_bucket_metadata_reads: usize,
    pub physical_bucket_list_calls: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VectorBucketListPage {
    pub entries: Vec<ListedVectorBucketSummary>,
    pub has_more: bool,
    pub stats: VectorBucketListStats,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum VectorBucketRecoveryOutcome {
    ActiveInFlight,
    CleanedUp,
    Deferred,
    Published(BucketHandle),
}

/// Signal the exact lifecycle boundary to the crash harness and hold the operation until SIGKILL.
#[cfg(feature = "e2e-test-hooks")]
pub(super) async fn pause_vector_bucket_for_crash(handle: &BucketHandle, stage: &str) -> Result<(), StorageError> {
    let Ok(target) = std::env::var("RUSTFS_E2E_VECTOR_BUCKET_PAUSE") else {
        return Ok(());
    };
    if target.split_once(':') != Some((stage, handle.public_name().as_str())) {
        return Ok(());
    }
    // The harness runs each server in a private working directory. Only fixed stage names become paths.
    tokio::fs::create_dir(stage).await.map_err(StorageError::other)?;
    tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    Err(StorageError::other("Vector bucket crash harness timed out"))
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum VectorBucketCreateFaultPoint {
    AfterDirectoryReserve,
    DuringPhysicalCreateUncommitted,
    BeforeDirectoryPublish,
}

#[cfg(test)]
type VectorBucketCreateFaultHook = Arc<dyn Fn(&BucketHandle, VectorBucketCreateFaultPoint) -> bool + Send + Sync>;

#[cfg(test)]
static VECTOR_BUCKET_CREATE_FAULT_HOOK: std::sync::Mutex<Option<VectorBucketCreateFaultHook>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) struct VectorBucketCreateFaultGuard;

#[cfg(test)]
impl VectorBucketCreateFaultGuard {
    pub(crate) fn install<F>(hook: F) -> Self
    where
        F: Fn(&BucketHandle, VectorBucketCreateFaultPoint) -> bool + Send + Sync + 'static,
    {
        let mut slot = VECTOR_BUCKET_CREATE_FAULT_HOOK
            .lock()
            .expect("vector bucket create fault hook");
        assert!(slot.is_none(), "vector bucket create fault hook already installed");
        *slot = Some(Arc::new(hook));
        Self
    }
}

#[cfg(test)]
impl Drop for VectorBucketCreateFaultGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = VECTOR_BUCKET_CREATE_FAULT_HOOK.lock() {
            *slot = None;
        }
    }
}

#[cfg(test)]
fn should_inject_vector_bucket_create_fault(handle: &BucketHandle, point: VectorBucketCreateFaultPoint) -> bool {
    let hook = VECTOR_BUCKET_CREATE_FAULT_HOOK
        .lock()
        .expect("vector bucket create fault hook")
        .clone();
    hook.is_some_and(|hook| hook(handle, point))
}

#[cfg(test)]
type VectorBucketListStatsObserver = Arc<dyn Fn(VectorBucketListStats) + Send + Sync>;

#[cfg(test)]
static VECTOR_BUCKET_LIST_STATS_OBSERVER: std::sync::Mutex<Option<VectorBucketListStatsObserver>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) struct VectorBucketListStatsGuard;

#[cfg(test)]
impl VectorBucketListStatsGuard {
    pub(crate) fn install<F>(observer: F) -> Self
    where
        F: Fn(VectorBucketListStats) + Send + Sync + 'static,
    {
        let mut slot = VECTOR_BUCKET_LIST_STATS_OBSERVER
            .lock()
            .expect("vector bucket list stats observer");
        assert!(slot.is_none(), "vector bucket list stats observer already installed");
        *slot = Some(Arc::new(observer));
        Self
    }
}

#[cfg(test)]
impl Drop for VectorBucketListStatsGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = VECTOR_BUCKET_LIST_STATS_OBSERVER.lock() {
            *slot = None;
        }
    }
}

#[cfg(test)]
fn record_vector_bucket_list_stats(stats: VectorBucketListStats) {
    let observer = VECTOR_BUCKET_LIST_STATS_OBSERVER
        .lock()
        .expect("vector bucket list stats observer")
        .clone();
    if let Some(observer) = observer {
        observer(stats);
    }
}

#[cfg(test)]
type LegacyVectorBucketImportHook = Arc<dyn Fn(String) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[cfg(test)]
static LEGACY_VECTOR_BUCKET_IMPORT_HOOK: std::sync::Mutex<Option<LegacyVectorBucketImportHook>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) struct LegacyVectorBucketImportHookGuard;

#[cfg(test)]
impl LegacyVectorBucketImportHookGuard {
    pub(crate) fn install<F, Fut>(hook: F) -> Self
    where
        F: Fn(String) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut slot = LEGACY_VECTOR_BUCKET_IMPORT_HOOK
            .lock()
            .expect("legacy vector bucket import hook");
        assert!(slot.is_none(), "legacy vector bucket import hook already installed");
        *slot = Some(Arc::new(move |storage_id| Box::pin(hook(storage_id))));
        Self
    }
}

#[cfg(test)]
impl Drop for LegacyVectorBucketImportHookGuard {
    fn drop(&mut self) {
        if let Ok(mut slot) = LEGACY_VECTOR_BUCKET_IMPORT_HOOK.lock() {
            *slot = None;
        }
    }
}

/// Storage key used by releases predating the ordered directory.
pub(crate) fn legacy_vector_storage_bucket_id(
    account: &AccountNamespaceId,
    region: &str,
    public_name: &BucketPublicName,
) -> Result<StorageBucketId, BucketResolveError> {
    use sha2::{Digest, Sha256};
    let mut digest = Sha256::new();
    digest.update(b"rustfs.vector-bucket.v1");
    for value in [account.as_str(), region, public_name.as_str()] {
        let length = u32::try_from(value.len()).map_err(|_| BucketIdentityError::InvalidPublicName)?;
        digest.update(length.to_be_bytes());
        digest.update(value.as_bytes());
    }
    let digest = digest.finalize();
    let mut name = String::from(managed::BUCKET_VECTOR_STORAGE_PREFIX);
    for byte in &digest[..24] {
        use std::fmt::Write;
        write!(&mut name, "{byte:02x}").map_err(|_| BucketIdentityError::InvalidStorageBucketId)?;
    }
    Ok(StorageBucketId::try_new(name)?)
}

#[derive(Clone, Default)]
pub struct DefaultBucketUsecase {
    context: Option<Arc<AppContext>>,
}

fn await_bucket_usecase_on_fresh_task<T, F, MakeFuture>(
    operation: &'static str,
    make_future: MakeFuture,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: Future<Output = S3Result<T>> + Send + 'static,
    MakeFuture: FnOnce(OwnedSemaphorePermit) -> F + Send + 'static,
{
    await_bucket_usecase_on_fresh_task_with_admission(operation, Arc::clone(&BUCKET_OPERATION_ADMISSION), make_future)
}

fn await_bucket_usecase_on_fresh_task_with_admission<T, F, MakeFuture>(
    operation: &'static str,
    admission: Arc<BucketOperationAdmission>,
    make_future: MakeFuture,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: Future<Output = S3Result<T>> + Send + 'static,
    MakeFuture: FnOnce(OwnedSemaphorePermit) -> F + Send + 'static,
{
    async move {
        let (mutation_permit, in_flight) = admission.acquire(operation).await?;
        let future = async move {
            let _in_flight = in_flight;
            make_future(mutation_permit).await
        };
        #[cfg(feature = "diagnostic-read-version-caller")]
        let future = diagnostic::with_captured_read_version_context(diagnostic::ReadVersionContextBoundary::BucketTask, future);
        #[cfg(not(feature = "diagnostic-read-version-caller"))]
        let future = rustfs_io_metrics::s3_http_metrics::with_s3_http_operation_context(
            rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_context(),
            future,
        );
        spawn_detached_mutation_owner(future)
            .await
            .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("{operation} task failed: {err}")))?
    }
    .boxed()
}

fn is_managed_bucket_absent_error(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::ConfigNotFound
            | StorageError::BucketNotFound(_)
            | StorageError::VolumeNotFound
            | StorageError::ObjectNotFound(_, _)
    )
}

fn acquire_managed_bucket_incarnation_fence_checked<'a>(
    store: &'a Arc<ECStore>,
    bucket_id: &'a str,
    expected: uuid::Uuid,
) -> BoxFuture<'a, Result<BucketIncarnationFenceGuard, StorageError>> {
    async move {
        match managed::acquire_bucket_incarnation_fence(store, bucket_id, expected).await {
            Ok(guard) => Ok(guard),
            Err(error) if is_managed_bucket_absent_error(&error) => Err(StorageError::BucketNotFound(bucket_id.to_owned())),
            Err(error)
                if matches!(
                    &error,
                    StorageError::Io(io_err)
                        if io_err
                            .to_string()
                            .contains("bucket incarnation metadata is not authoritative")
                ) =>
            {
                match managed::get_bucket_metadata(store, bucket_id).await {
                    Err(meta_err) if is_managed_bucket_absent_error(&meta_err) => {
                        Err(StorageError::BucketNotFound(bucket_id.to_owned()))
                    }
                    Ok(_)
                        if store
                            .is_bucket_incarnation_retired(bucket_id, expected)
                            .await
                            .unwrap_or(false) =>
                    {
                        Err(StorageError::BucketNotFound(bucket_id.to_owned()))
                    }
                    Ok(_) | Err(_) => Err(error),
                }
            }
            Err(error) => Err(error),
        }
    }
    .boxed()
}

const LIST_BUCKETS_DEFAULT_MAX: usize = 10_000;
const LIST_BUCKETS_MAX: i32 = 10_000;

#[derive(Debug)]
struct ListBucketsPagination {
    prefix: Option<String>,
    max_buckets: usize,
    start_after: Option<String>,
    bucket_region: Option<String>,
    parameterized: bool,
}

/// The region this deployment reports for its buckets.
///
/// Kept in step with `HeadBucket`'s `x-amz-bucket-region`: the primary region,
/// falling back to `RUSTFS_REGION` when none is configured.
fn list_buckets_deployment_region(region: Option<Region>) -> String {
    region.map_or_else(|| RUSTFS_REGION.to_owned(), |region| region.to_string())
}

/// Validates a requested `bucket-region` against this deployment's endpoint.
///
/// AWS rejects a request whose `bucket-region` does not match the regional
/// endpoint it was sent to with `InvalidArgument` (400); it does not answer an
/// empty page. The comparison is ASCII case-insensitive, as on AWS.
fn validate_list_buckets_region(requested: Option<&str>, deployment_region: &str) -> rustfs_s3_types::S3Result<()> {
    let Some(requested) = requested else {
        return Ok(());
    };
    if requested.eq_ignore_ascii_case(deployment_region) {
        return Ok(());
    }
    if Region::new(requested.to_ascii_lowercase()).is_err() {
        return Err(rustfs_s3_types::s3_error!(
            InvalidArgument,
            "Argument value {requested} is not a valid AWS Region"
        ));
    }
    Err(rustfs_s3_types::s3_error!(
        InvalidArgument,
        "Requests with bucket-region specified must be made to the corresponding regional endpoint"
    ))
}

fn decode_list_buckets_continuation_token(token: &str) -> rustfs_s3_types::S3Result<String> {
    let bytes = base64_simd::STANDARD
        .decode_to_vec(token.as_bytes())
        .map_err(|_| rustfs_s3_types::s3_error!(InvalidArgument, "Invalid continuation token"))?;
    String::from_utf8(bytes).map_err(|_| rustfs_s3_types::s3_error!(InvalidArgument, "Invalid continuation token"))
}

fn parse_list_buckets_pagination(
    prefix: Option<String>,
    continuation_token: Option<OpaqueString>,
    max_buckets: Option<i32>,
    bucket_region: Option<String>,
) -> rustfs_s3_types::S3Result<ListBucketsPagination> {
    let token_text = continuation_token.as_ref().map(OpaqueString::as_str);
    let parameterized =
        prefix.is_some() || token_text.is_some_and(|token| !token.is_empty()) || max_buckets.is_some() || bucket_region.is_some();
    let max_buckets = match max_buckets {
        Some(value) if (1..=LIST_BUCKETS_MAX).contains(&value) => usize::try_from(value).unwrap_or(LIST_BUCKETS_DEFAULT_MAX),
        Some(_) => {
            return Err(rustfs_s3_types::s3_error!(InvalidArgument, "max-buckets must be between 1 and 10000"));
        }
        None => LIST_BUCKETS_DEFAULT_MAX,
    };
    let start_after = match token_text {
        Some("") | None => None,
        Some(token) => Some(decode_list_buckets_continuation_token(token)?),
    };
    Ok(ListBucketsPagination {
        prefix,
        max_buckets,
        start_after,
        bucket_region,
        parameterized,
    })
}

fn page_list_buckets(
    buckets: Vec<gateway_dto::Bucket>,
    params: &ListBucketsPagination,
) -> (Vec<gateway_dto::Bucket>, Option<String>, Option<String>) {
    let mut buckets = buckets;
    if let Some(prefix) = params.prefix.as_deref() {
        buckets.retain(|bucket| bucket.name.as_str().starts_with(prefix));
    }
    buckets.sort_by(|left, right| left.name.as_str().cmp(right.name.as_str()));
    if let Some(start_after) = params.start_after.as_deref() {
        buckets.retain(|bucket| bucket.name.as_str() > start_after);
    }
    let continuation_token = if buckets.len() > params.max_buckets {
        buckets.truncate(params.max_buckets);
        buckets
            .last()
            .map(|bucket| encode_list_objects_v2_continuation_token(bucket.name.as_str()))
    } else {
        None
    };
    (buckets, continuation_token, params.prefix.clone())
}

type VectorCatalogBackendParts = (
    Arc<AppContext>,
    Arc<ECStore>,
    crate::table_catalog::EcStoreTableCatalogObjectBackend<ECStore>,
);

impl DefaultBucketUsecase {
    fn validate_managed_bucket_deployment(&self, account: &AccountNamespaceId, region: &str) -> Result<(), BucketResolveError> {
        if self.context.is_none() {
            return Err(BucketResolveError::CapabilityUnavailable);
        }
        let current_region = self
            .global_region()
            .map(|region| region.to_string())
            .unwrap_or_else(|| RUSTFS_REGION.to_owned());
        if !account.as_str().is_empty() || region != current_region {
            return Err(BucketResolveError::IdentityMismatch);
        }
        Ok(())
    }

    fn vector_catalog_backend(&self) -> Result<VectorCatalogBackendParts, BucketResolveError> {
        let context = self.context.clone().ok_or(BucketResolveError::CapabilityUnavailable)?;
        let store = self.object_store().ok_or(BucketResolveError::CapabilityUnavailable)?;
        let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new_with_registration_cache(
            store.clone(),
            context.table_catalog_registration_cache(),
        );
        Ok((context, store, backend))
    }

    /// Unified syntax and deployment check for any resolved `BucketKind::Vector` handle.
    pub(crate) fn validate_vector_bucket_handle(&self, identity: &BucketHandle) -> Result<(), BucketResolveError> {
        if identity.kind() != BucketKind::Vector {
            return Err(BucketResolveError::KindMismatch);
        }
        self.validate_managed_bucket_deployment(identity.account_namespace_id(), identity.region())?;
        crate::table_catalog::validate_vector_bucket_handle_syntax(identity)?;
        Ok(())
    }

    /// Verify that `expected` remains the currently `Committed` Vector bucket instance
    /// in the Catalog Vector Bucket Directory.
    pub(crate) fn verify_committed_vector_bucket_directory_handle<'a>(
        &'a self,
        expected: &'a BucketHandle,
    ) -> BoxFuture<'a, Result<crate::table_catalog::VectorBucketDirectorySnapshot, BucketResolveError>> {
        async move {
            self.validate_vector_bucket_handle(expected)?;
            let (_, _, backend) = self.vector_catalog_backend()?;
            let snapshot = crate::table_catalog::resolve_committed_vector_bucket(
                &backend,
                expected.account_namespace_id(),
                expected.region(),
                expected.public_name(),
            )
            .await
            .map_err(StorageError::other)?;
            let Some(snapshot) = snapshot else {
                return Err(BucketResolveError::MissingIdentity);
            };
            if snapshot.bucket_handle() != expected {
                return Err(BucketResolveError::MissingIdentity);
            }
            Ok(snapshot)
        }
        .boxed()
    }

    /// Acquire the physical bucket incarnation fence AND verify `expected` is still
    /// the active committed instance in the Catalog Vector Bucket Directory.
    pub(crate) fn acquire_active_vector_bucket_guard<'a>(
        &'a self,
        expected: &'a BucketHandle,
    ) -> BoxFuture<'a, Result<BucketIncarnationFenceGuard, BucketResolveError>> {
        async move {
            let guard = self.acquire_bucket_handle_guard(expected).await?;
            self.verify_committed_vector_bucket_directory_handle(expected).await?;
            if guard.is_lock_lost() {
                return Err(StorageError::PreconditionFailed.into());
            }
            Ok(guard)
        }
        .boxed()
    }

    pub(crate) fn resolve_bucket_handle<'a>(
        &'a self,
        kind: BucketKind,
        account_namespace_id: &'a AccountNamespaceId,
        region: &'a str,
        public_name: &'a BucketPublicName,
    ) -> BoxFuture<'a, Result<BucketHandle, BucketResolveError>> {
        async move {
            self.validate_managed_bucket_deployment(account_namespace_id, region)?;
            if kind == BucketKind::Vector {
                if !crate::table_catalog::is_valid_vector_bucket_public_name(public_name.as_str()) {
                    return Err(BucketIdentityError::InvalidPublicName.into());
                }
                let (_, _, backend) = self.vector_catalog_backend()?;
                let Some(snapshot) =
                    crate::table_catalog::resolve_committed_vector_bucket(&backend, account_namespace_id, region, public_name)
                        .await
                        .map_err(StorageError::other)?
                else {
                    return Err(BucketResolveError::MissingIdentity);
                };
                let handle = snapshot.bucket_handle().clone();
                if handle.public_name() != public_name
                    || handle.account_namespace_id() != account_namespace_id
                    || handle.region() != region
                {
                    return Err(BucketResolveError::IdentityMismatch);
                }
                let _guard = self.acquire_active_vector_bucket_guard(&handle).await?;
                return Ok(handle);
            }

            let storage_id = StorageBucketId::try_new(public_name.as_str().to_owned())?;
            let store = self.object_store().ok_or(BucketResolveError::CapabilityUnavailable)?;
            let metadata = managed::get_bucket_metadata(&store, storage_id.as_str())
                .await
                .map_err(|error| match error {
                    StorageError::ConfigNotFound => BucketResolveError::MissingIdentity,
                    other => BucketResolveError::Storage(other),
                })?;
            if metadata.bucket_kind()? != kind {
                return Err(BucketResolveError::KindMismatch);
            }
            let handle = metadata.bucket_handle(account_namespace_id, region)?;
            if handle.public_name() != public_name || handle.storage_bucket_id() != &storage_id {
                return Err(BucketResolveError::IdentityMismatch);
            }
            self.validate_bucket_handle(&handle).await?;
            Ok(handle)
        }
        .boxed()
    }

    /// Import only deterministic pre-directory IDs. A random physical ID may
    /// belong to an interrupted creation and must never be published by discovery.
    pub(crate) fn import_legacy_vector_buckets<'a>(
        &'a self,
        account: &'a AccountNamespaceId,
        region: &'a str,
    ) -> BoxFuture<'a, Result<(), BucketResolveError>> {
        async move {
            self.validate_managed_bucket_deployment(account, region)?;
            let (_, store, _) = self.vector_catalog_backend()?;
            let mut first_error = None;
            for bucket in store
                .list_bucket(&BucketOptions {
                    no_metadata: true,
                    ..Default::default()
                })
                .await?
            {
                if bucket.name.len() == managed::BUCKET_VECTOR_STORAGE_PREFIX.len() + 48
                    && managed::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name)
                    && let Err(error) = self.import_legacy_vector_bucket(account, region, &bucket.name).await
                {
                    first_error.get_or_insert(error);
                }
            }
            first_error.map_or(Ok(()), Err)
        }
        .boxed()
    }

    pub(crate) fn register_active_vector_bucket_cleanup(
        &self,
        identity: &BucketHandle,
    ) -> Result<crate::table_catalog::ActiveVectorBucketCleanupGuard, BucketResolveError> {
        let context = self.context.as_ref().ok_or(BucketResolveError::CapabilityUnavailable)?;
        Ok(context.vector_bucket_directory_runtime().register_active_cleanup(identity))
    }

    async fn import_legacy_vector_bucket(
        &self,
        account: &AccountNamespaceId,
        region: &str,
        storage_id: &str,
    ) -> Result<(), BucketResolveError> {
        let (context, store, backend) = self.vector_catalog_backend()?;
        let metadata = match managed::load_vector_bucket_metadata_for_recovery(store.clone(), storage_id).await {
            Ok(Some(metadata)) => metadata,
            Ok(None) => return Ok(()),
            Err(err) if is_managed_bucket_absent_error(&err) => return Ok(()),
            Err(err) => return Err(err.into()),
        };
        if metadata.is_uncommitted_vector_creation_intent()? || metadata.is_retiring_vector_bucket()? {
            return Ok(());
        }
        if store
            .is_bucket_incarnation_retired(storage_id, metadata.bucket_incarnation_id)
            .await?
        {
            return Ok(());
        }
        if !metadata.matches_vector_deployment(account, region)? {
            return Ok(());
        }
        let handle = metadata.bucket_handle(account, region)?;
        self.validate_vector_bucket_handle(&handle)?;
        if legacy_vector_storage_bucket_id(account, region, handle.public_name())?.as_str() != storage_id
            || handle.storage_bucket_id().as_str() != storage_id
        {
            return Err(BucketResolveError::IdentityMismatch);
        }
        if crate::table_catalog::is_committed_pending_vector_bucket_retirement(&backend, &handle)
            .await
            .map_err(StorageError::other)?
        {
            return Ok(());
        }
        #[cfg(test)]
        {
            let hook = LEGACY_VECTOR_BUCKET_IMPORT_HOOK
                .lock()
                .expect("legacy vector bucket import hook")
                .clone();
            if let Some(hook) = hook {
                hook(storage_id.to_owned()).await;
            }
        }
        let guard = match self.acquire_bucket_handle_guard(&handle).await {
            Ok(guard) => guard,
            Err(BucketResolveError::MissingIdentity) => return Ok(()),
            Err(BucketResolveError::Storage(err)) if is_managed_bucket_absent_error(&err) => return Ok(()),
            Err(err) => return Err(err),
        };
        if crate::table_catalog::is_committed_pending_vector_bucket_retirement(&backend, &handle)
            .await
            .map_err(StorageError::other)?
        {
            return Ok(());
        }
        let snapshot = match self.read_managed_bucket_metadata(&handle, &guard).await {
            Ok(snapshot) => snapshot,
            Err(BucketResolveError::MissingIdentity) => return Ok(()),
            Err(BucketResolveError::Storage(err)) if is_managed_bucket_absent_error(&err) => return Ok(()),
            Err(err) => return Err(err),
        };
        match crate::table_catalog::import_legacy_vector_bucket(
            &backend,
            &handle,
            snapshot.created,
            context.vector_bucket_directory_runtime().boot_id(),
        )
        .await
        {
            Ok(()) | Err(crate::table_catalog::TableCatalogStoreError::NotFound(_)) => {}
            Err(
                err @ (crate::table_catalog::TableCatalogStoreError::AlreadyExists(_)
                | crate::table_catalog::TableCatalogStoreError::Conflict(_)),
            ) => {
                if store
                    .is_bucket_incarnation_retired(storage_id, handle.incarnation().as_uuid())
                    .await?
                    || matches!(
                        managed::get_bucket_metadata(&store, storage_id).await,
                        Err(meta_err) if is_managed_bucket_absent_error(&meta_err)
                    )
                {
                    return Ok(());
                }
                return Err(StorageError::other(err).into());
            }
            Err(err) => return Err(StorageError::other(err).into()),
        }
        if guard.is_lock_lost() {
            return Err(StorageError::PreconditionFailed.into());
        }
        Ok(())
    }

    /// Allocate a fresh physical storage bucket ID and incarnation, reserve the public
    /// name in the Catalog Vector Bucket Directory, create and persist the physical
    /// managed bucket configuration, and publish the committed directory record.
    pub(crate) fn create_vector_bucket<'a>(
        &'a self,
        account: &'a AccountNamespaceId,
        region: &'a str,
        public_name: &'a BucketPublicName,
        encryption_config_xml: Vec<u8>,
        tagging_config_xml: Vec<u8>,
    ) -> BoxFuture<'a, Result<BucketHandle, BucketResolveError>> {
        async move {
            self.validate_managed_bucket_deployment(account, region)?;
            let handle =
                crate::table_catalog::allocate_vector_bucket_handle(account.clone(), region.to_owned(), public_name.clone())?;
            // A single legacy lookup also protects a name created by an older
            // server after this node completed its startup scan.
            let legacy = legacy_vector_storage_bucket_id(account, region, public_name)?;
            self.import_legacy_vector_bucket(account, region, legacy.as_str()).await?;
            self.create_managed_bucket(handle, encryption_config_xml, tagging_config_xml)
                .await
        }
        .boxed()
    }

    /// Creation retains the existing lifecycle/metadata/namespace lock order and EC commit behavior,
    /// coordinated through two-phase Catalog Vector Bucket Directory reservation and publication.
    pub(crate) fn create_managed_bucket(
        &self,
        identity: BucketHandle,
        encryption_config_xml: Vec<u8>,
        tagging_config_xml: Vec<u8>,
    ) -> BoxFuture<'_, Result<BucketHandle, BucketResolveError>> {
        async move {
            self.validate_vector_bucket_handle(&identity)?;
            let (context, store, backend) = self.vector_catalog_backend()?;
            let runtime = context.vector_bucket_directory_runtime();

            if let Some(existing) = crate::table_catalog::lookup_vector_bucket_directory_entry(
                &backend,
                identity.account_namespace_id(),
                identity.region(),
                identity.public_name(),
            )
            .await
            .map_err(StorageError::other)?
            {
                if existing.is_committed() {
                    if existing.bucket_handle() == &identity {
                        let guard = self.acquire_active_vector_bucket_guard(&identity).await?;
                        let metadata = self.read_managed_bucket_metadata(&identity, &guard).await?;
                        if metadata.encryption_config_xml != encryption_config_xml
                            || metadata.tagging_config_xml != tagging_config_xml
                        {
                            return Err(BucketResolveError::IdentityMismatch);
                        }
                        return Ok(identity);
                    }
                    return Err(StorageError::PreconditionFailed.into());
                }
                match self.recover_vector_bucket_reservation(&existing, false).await? {
                    VectorBucketRecoveryOutcome::ActiveInFlight
                    | VectorBucketRecoveryOutcome::Deferred
                    | VectorBucketRecoveryOutcome::Published(_) => {
                        return Err(StorageError::PreconditionFailed.into());
                    }
                    VectorBucketRecoveryOutcome::CleanedUp => {}
                }
            }

            let reservation_id = uuid::Uuid::new_v4();
            let _active_reservation = runtime.register_active_reservation(reservation_id);
            let reservation = match crate::table_catalog::reserve_vector_bucket(
                &backend,
                &identity,
                reservation_id,
                runtime.boot_id(),
                runtime.lease_duration(),
            )
            .await
            {
                Ok(reservation) => reservation,
                Err(
                    crate::table_catalog::TableCatalogStoreError::AlreadyExists(_)
                    | crate::table_catalog::TableCatalogStoreError::Conflict(_),
                ) => {
                    return Err(StorageError::PreconditionFailed.into());
                }
                Err(err) => return Err(StorageError::other(err).into()),
            };

            #[cfg(feature = "e2e-test-hooks")]
            pause_vector_bucket_for_crash(&identity, "after-directory-reserve").await?;
            #[cfg(test)]
            if should_inject_vector_bucket_create_fault(&identity, VectorBucketCreateFaultPoint::AfterDirectoryReserve) {
                return Err(StorageError::other("injected interruption after Vector bucket directory reservation").into());
            }

            let created_at = match managed::make_reserved_vector_bucket(
                &store,
                &identity,
                &encryption_config_xml,
                &tagging_config_xml,
                Box::pin(async {
                    crate::table_catalog::verify_vector_bucket_snapshot(&backend, &reservation)
                        .await
                        .map_err(StorageError::other)
                }),
            )
            .await
            {
                Ok(()) => {
                    #[cfg(test)]
                    if should_inject_vector_bucket_create_fault(
                        &identity,
                        VectorBucketCreateFaultPoint::DuringPhysicalCreateUncommitted,
                    ) {
                        let mut uncommitted = (*store
                            .get_bucket_metadata_from_disk(identity.storage_bucket_id().as_str())
                            .await?)
                            .clone();
                        uncommitted.mark_creation_uncommitted_for_test();
                        uncommitted.save_with_store(store.clone()).await?;
                        return Err(StorageError::other("injected interruption during physical Vector bucket creation").into());
                    }
                    let guard = self.acquire_bucket_handle_guard(&identity).await?;
                    let metadata = self.read_managed_bucket_metadata(&identity, &guard).await?;
                    metadata.created
                }
                Err(StorageError::PreconditionFailed) => {
                    let guard = self.acquire_bucket_handle_guard(&identity).await?;
                    let metadata = self.read_managed_bucket_metadata(&identity, &guard).await?;
                    if metadata.encryption_config_xml != encryption_config_xml
                        || metadata.tagging_config_xml != tagging_config_xml
                    {
                        return Err(BucketResolveError::IdentityMismatch);
                    }
                    metadata.created
                }
                // A failed write may have committed. Recovery checks the persisted
                // intent and owns cleanup after this active reservation is dropped.
                Err(error) => return Err(error.into()),
            };

            #[cfg(feature = "e2e-test-hooks")]
            pause_vector_bucket_for_crash(&identity, "before-directory-publish").await?;
            #[cfg(test)]
            if should_inject_vector_bucket_create_fault(&identity, VectorBucketCreateFaultPoint::BeforeDirectoryPublish) {
                return Err(StorageError::other("injected interruption before Vector bucket directory publication").into());
            }

            crate::table_catalog::publish_vector_bucket(&backend, &reservation, created_at)
                .await
                .map_err(StorageError::other)?;
            let _guard = self.acquire_active_vector_bucket_guard(&identity).await?;
            Ok(identity)
        }
        .boxed()
    }

    /// Recover an abandoned reservation or finish a previously fenced cleanup.
    /// The directory ETag and the physical incarnation must both match.
    pub(crate) fn recover_vector_bucket_reservation<'a>(
        &'a self,
        reservation: &'a crate::table_catalog::VectorBucketDirectorySnapshot,
        single_node_restart: bool,
    ) -> BoxFuture<'a, Result<VectorBucketRecoveryOutcome, BucketResolveError>> {
        use crate::table_catalog::VectorBucketDirectoryPhase as Phase;
        async move {
            let handle = reservation.bucket_handle();
            self.validate_vector_bucket_handle(handle)?;
            let (context, store, backend) = self.vector_catalog_backend()?;
            let runtime = context.vector_bucket_directory_runtime();
            let Some(current) = crate::table_catalog::lookup_vector_bucket_directory_entry(
                &backend,
                handle.account_namespace_id(),
                handle.region(),
                handle.public_name(),
            )
            .await
            .map_err(StorageError::other)?
            else {
                return Ok(VectorBucketRecoveryOutcome::CleanedUp);
            };
            if current.bucket_handle() != handle || current.record.reservation_id != reservation.record.reservation_id {
                return Err(StorageError::PreconditionFailed.into());
            }
            if current.is_committed() {
                return Ok(VectorBucketRecoveryOutcome::Published(handle.clone()));
            }
            if runtime.is_active_reservation(current.record.reservation_id) || runtime.is_active_cleanup(handle) {
                return Ok(VectorBucketRecoveryOutcome::ActiveInFlight);
            }
            if current.record.phase == Phase::Reserved {
                if !runtime
                    .is_reservation_abandoned(&current.record, time::OffsetDateTime::now_utc(), single_node_restart)
                    .map_err(StorageError::other)?
                {
                    return Ok(VectorBucketRecoveryOutcome::ActiveInFlight);
                }
                let storage_id = handle.storage_bucket_id().as_str();
                match managed::load_vector_bucket_metadata_for_recovery(store.clone(), storage_id).await {
                    Ok(Some(metadata))
                        if !metadata.is_uncommitted_vector_creation_intent()?
                            && !metadata.is_retiring_vector_bucket()?
                            && !store
                                .is_bucket_incarnation_retired(storage_id, handle.incarnation().as_uuid())
                                .await? =>
                    {
                        let published = async {
                            let guard = self.acquire_bucket_handle_guard(handle).await?;
                            let validated = self.read_managed_bucket_metadata(handle, &guard).await?;
                            crate::table_catalog::publish_vector_bucket(&backend, &current, validated.created)
                                .await
                                .map_err(|err| match err {
                                    crate::table_catalog::TableCatalogStoreError::NotFound(_) => {
                                        BucketResolveError::MissingIdentity
                                    }
                                    crate::table_catalog::TableCatalogStoreError::Conflict(_) => {
                                        StorageError::PreconditionFailed.into()
                                    }
                                    other => StorageError::other(other).into(),
                                })
                        }
                        .await;
                        match published {
                            Ok(published) => return Ok(VectorBucketRecoveryOutcome::Published(published.handle)),
                            Err(BucketResolveError::MissingIdentity) => {}
                            Err(BucketResolveError::Storage(err))
                                if is_managed_bucket_absent_error(&err) || matches!(err, StorageError::PreconditionFailed) =>
                            {
                                let Some(latest) = crate::table_catalog::lookup_vector_bucket_directory_entry(
                                    &backend,
                                    handle.account_namespace_id(),
                                    handle.region(),
                                    handle.public_name(),
                                )
                                .await
                                .map_err(StorageError::other)?
                                else {
                                    return Ok(VectorBucketRecoveryOutcome::CleanedUp);
                                };
                                if latest.bucket_handle() != handle
                                    || latest.record.reservation_id != reservation.record.reservation_id
                                {
                                    return Err(StorageError::PreconditionFailed.into());
                                }
                                if latest.is_committed() {
                                    return Ok(VectorBucketRecoveryOutcome::Published(latest.handle));
                                }
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    Ok(_) => {}
                    Err(error) if is_managed_bucket_absent_error(&error) => {}
                    Err(error) => return Err(error.into()),
                }
            }

            let _active_cleanup = runtime.register_active_cleanup(handle);
            let pending = std::sync::Mutex::new(None);
            let pending_slot = &pending;
            let cleaned_up = managed::recover_managed_bucket_cleanup(
                &store,
                handle,
                current.record.phase != Phase::Deleting,
                Box::pin(async {
                    match crate::table_catalog::begin_vector_bucket_cleanup_if_present(&backend, &current)
                        .await
                        .map_err(StorageError::other)?
                    {
                        Some(claimed) => {
                            *pending_slot.lock().expect("pending vector bucket recovery cleanup") = Some(claimed);
                            Ok(true)
                        }
                        None => Ok(false),
                    }
                }),
                Box::pin(async {
                    let pending = pending_slot.lock().expect("pending vector bucket recovery cleanup").take();
                    if let Some(pending) = pending {
                        crate::table_catalog::finish_vector_bucket_cleanup(&backend, &pending)
                            .await
                            .map_err(StorageError::other)?;
                    }
                    Ok(())
                }),
            )
            .await?;
            if !cleaned_up {
                return Ok(VectorBucketRecoveryOutcome::ActiveInFlight);
            }
            Ok(VectorBucketRecoveryOutcome::CleanedUp)
        }
        .boxed()
    }

    /// Reconcile or physically reclaim a pending Vector bucket retirement record.
    pub(crate) fn recover_pending_vector_bucket_retirement<'a>(
        &'a self,
        pending: &'a crate::table_catalog::VectorBucketPendingRetirementSnapshot,
        text_build_requests: Option<&'a crate::table_catalog::VectorTextBuildRequests>,
    ) -> BoxFuture<'a, Result<VectorBucketRecoveryOutcome, BucketResolveError>> {
        async move {
            let handle = &pending.handle;
            self.validate_vector_bucket_handle(handle)?;
            let (context, store, backend) = self.vector_catalog_backend()?;
            let runtime = context.vector_bucket_directory_runtime();
            if runtime.is_active_cleanup(handle) {
                return Ok(VectorBucketRecoveryOutcome::ActiveInFlight);
            }
            let _active_cleanup = runtime.register_active_cleanup(handle);
            let committed_slot = std::sync::Mutex::new(None);
            let committed_ref = &committed_slot;
            let deferred_resources_slot = std::sync::Mutex::new(Vec::new());
            let deferred_resources_ref = &deferred_resources_slot;
            let reconcile_backend = &backend;
            let prepare_backend = &backend;
            let finalize_backend = &backend;
            let cleanup_instance_id = store.id;
            let outcome = managed::recover_retired_managed_bucket_cleanup(
                &store,
                handle,
                move |guard| async move {
                    if guard.is_lock_lost() {
                        return Err(StorageError::PreconditionFailed);
                    }
                    match crate::table_catalog::reconcile_pending_vector_bucket_retirement(
                        reconcile_backend,
                        handle,
                        Some(guard.clone()),
                    )
                    .await
                    .map_err(StorageError::other)?
                    {
                        crate::table_catalog::PendingVectorBucketRetirementStatus::Committed(committed) => {
                            if guard.is_lock_lost() {
                                return Err(StorageError::PreconditionFailed);
                            }
                            *committed_ref.lock().expect("committed pending vector bucket retirement") = Some(*committed);
                            Ok(true)
                        }
                        crate::table_catalog::PendingVectorBucketRetirementStatus::Absent
                        | crate::table_catalog::PendingVectorBucketRetirementStatus::RolledBackPreCommit => {
                            if guard.is_lock_lost() {
                                return Err(StorageError::PreconditionFailed);
                            }
                            Ok(false)
                        }
                    }
                },
                move |guard| async move {
                    let catalog =
                        crate::table_catalog::ObjectTableCatalogStore::for_vector_scope(prepare_backend.clone(), handle.clone())
                            .await
                            .map_err(StorageError::other)?;
                    let execution =
                        crate::table_catalog::CatalogCleanupExecution::new(cleanup_instance_id).map_err(StorageError::other)?;
                    match catalog.prepare_vector_bucket_delete(handle, guard.clone(), execution).await {
                        Ok(()) => Ok(()),
                        Err(error) => {
                            if crate::table_catalog::is_vector_bucket_delete_draining_conflict(&error)
                                && let Ok(deleted_resources) = catalog.ensure_no_active_vector_indexes(handle, guard).await
                                && !deleted_resources.is_empty()
                            {
                                *deferred_resources_ref.lock().expect("deferred deleted vector resources") = deleted_resources;
                                return Err(StorageError::BucketNotEmpty(handle.storage_bucket_id().as_str().to_owned()));
                            }
                            Err(StorageError::other(error))
                        }
                    }
                },
                move || async move {
                    #[cfg(feature = "e2e-test-hooks")]
                    pause_vector_bucket_for_crash(handle, "after-physical-delete").await?;
                    #[cfg(test)]
                    crate::app::vector_usecase::maybe_pause_vector_bucket_after_physical_delete(handle).await;
                    let committed = committed_ref
                        .lock()
                        .expect("committed pending vector bucket retirement")
                        .take()
                        .ok_or(StorageError::PreconditionFailed)?;
                    crate::table_catalog::finish_pending_vector_bucket_retirement(finalize_backend, &committed)
                        .await
                        .map_err(StorageError::other)
                },
            )
            .await?;
            match outcome {
                managed::ManagedBucketRetirementOutcome::ActiveInFlight => Ok(VectorBucketRecoveryOutcome::ActiveInFlight),
                managed::ManagedBucketRetirementOutcome::Completed => Ok(VectorBucketRecoveryOutcome::CleanedUp),
                managed::ManagedBucketRetirementOutcome::DeferredNotEmpty => {
                    if let Some(requests) = text_build_requests {
                        let from_catalog_conflict = {
                            let guard = deferred_resources_slot.lock().expect("deferred deleted vector resources");
                            !guard.is_empty()
                        };
                        let mut deferred =
                            std::mem::take(&mut *deferred_resources_slot.lock().expect("deferred deleted vector resources"));
                        let catalog =
                            crate::table_catalog::ObjectTableCatalogStore::for_vector_scope(backend.clone(), handle.clone())
                                .await
                                .ok();
                        if deferred.is_empty()
                            && let Some(catalog) = &catalog
                            && let Ok(guard) = self.acquire_bucket_handle_guard(handle).await
                            && let Ok(resources) = catalog.ensure_no_active_vector_indexes(handle, Arc::new(guard)).await
                        {
                            deferred = resources;
                        }
                        let now = time::OffsetDateTime::now_utc();
                        for resource in deferred {
                            let prefix = format!(".rustfs-table/{}/", resource.table_id());
                            let still_has_objects = crate::table_catalog::TableCatalogObjectBackend::list_catalog_objects_page(
                                &backend,
                                handle.storage_bucket_id().as_str(),
                                &prefix,
                                None,
                                std::num::NonZeroUsize::MIN,
                            )
                            .await
                            .map(|page| !page.objects.is_empty())
                            .unwrap_or(true);
                            if !from_catalog_conflict && !still_has_objects {
                                continue;
                            }
                            let has_due_work = match &catalog {
                                Some(catalog) => catalog
                                    .vector_deleted_resource_has_due_retirement_work(&resource, still_has_objects, now)
                                    .await
                                    .unwrap_or(still_has_objects),
                                None => still_has_objects,
                            };
                            if !has_due_work {
                                continue;
                            }
                            requests.submit_deleted_resource_for_retiring_bucket(resource);
                        }
                    }
                    Ok(VectorBucketRecoveryOutcome::Deferred)
                }
            }
        }
        .boxed()
    }

    #[cfg(test)]
    /// Visit every pending entry, reporting the first failure after the sweep.
    pub(crate) fn recover_vector_bucket_directory<'a>(
        &'a self,
        account: &'a AccountNamespaceId,
        region: &'a str,
        single_node_restart: bool,
    ) -> BoxFuture<'a, Result<Vec<VectorBucketRecoveryOutcome>, BucketResolveError>> {
        self.recover_vector_bucket_directory_with_requests(account, region, single_node_restart, None)
    }

    /// Visit every pending reservation and pending bucket retirement entry, reporting
    /// the first failure after the sweep.
    pub(crate) fn recover_vector_bucket_directory_with_requests<'a>(
        &'a self,
        account: &'a AccountNamespaceId,
        region: &'a str,
        single_node_restart: bool,
        text_build_requests: Option<&'a crate::table_catalog::VectorTextBuildRequests>,
    ) -> BoxFuture<'a, Result<Vec<VectorBucketRecoveryOutcome>, BucketResolveError>> {
        async move {
            self.validate_managed_bucket_deployment(account, region)?;
            let (_, _, backend) = self.vector_catalog_backend()?;
            let mut outcomes = Vec::new();
            let mut first_error = None;
            let mut marker = None;
            loop {
                let page = crate::table_catalog::list_pending_vector_buckets(&backend, account, region, marker.as_deref())
                    .await
                    .map_err(StorageError::other)?;
                for entry in page.entries {
                    let result = match entry {
                        Ok(entry) => self.recover_vector_bucket_reservation(&entry, single_node_restart).await,
                        Err(error) => Err(StorageError::other(error).into()),
                    };
                    match result {
                        Ok(outcome) => outcomes.push(outcome),
                        Err(error) => {
                            first_error.get_or_insert(error);
                        }
                    }
                }
                marker = page.next_marker;
                if marker.is_none() {
                    break;
                }
            }
            let mut retirement_marker = None;
            loop {
                let page = crate::table_catalog::list_pending_vector_bucket_retirements(
                    &backend,
                    account,
                    region,
                    retirement_marker.as_deref(),
                )
                .await
                .map_err(StorageError::other)?;
                for entry in page.entries {
                    let result = match entry {
                        Ok(entry) => {
                            self.recover_pending_vector_bucket_retirement(&entry, text_build_requests)
                                .await
                        }
                        Err(error) => Err(StorageError::other(error).into()),
                    };
                    match result {
                        Ok(outcome) => outcomes.push(outcome),
                        Err(error) => {
                            first_error.get_or_insert(error);
                        }
                    }
                }
                retirement_marker = page.next_marker;
                if retirement_marker.is_none() {
                    break;
                }
            }
            first_error.map_or(Ok(outcomes), Err)
        }
        .boxed()
    }

    #[cfg(test)]
    /// Conditionally update or unbind a committed Vector bucket directory record.
    pub(crate) fn conditionally_update_vector_bucket_directory<'a>(
        &'a self,
        expected: &'a BucketHandle,
        expected_etag: Option<&'a str>,
        lifecycle: Option<Arc<BucketIncarnationFenceGuard>>,
        update: crate::table_catalog::VectorBucketDirectoryUpdate,
    ) -> BoxFuture<'a, Result<Option<crate::table_catalog::VectorBucketDirectorySnapshot>, BucketResolveError>> {
        async move {
            self.validate_vector_bucket_handle(expected)?;
            let (_, _, backend) = self.vector_catalog_backend()?;
            crate::table_catalog::conditionally_update_vector_bucket_directory(
                &backend,
                expected,
                expected_etag,
                lifecycle,
                update,
            )
            .await
            .map_err(|err| StorageError::other(err).into())
        }
        .boxed()
    }

    pub(crate) fn acquire_bucket_handle_guard<'a>(
        &'a self,
        expected: &'a BucketHandle,
    ) -> BoxFuture<'a, Result<BucketIncarnationFenceGuard, BucketResolveError>> {
        async move {
            if self.context.is_none() {
                return Err(BucketResolveError::CapabilityUnavailable);
            }
            if expected.kind() == BucketKind::Vector {
                self.validate_vector_bucket_handle(expected)?;
            } else {
                self.validate_managed_bucket_deployment(expected.account_namespace_id(), expected.region())?;
            }
            let store = self.object_store().ok_or(BucketResolveError::CapabilityUnavailable)?;
            let storage_id = expected.storage_bucket_id().as_str();
            let guard =
                acquire_managed_bucket_incarnation_fence_checked(&store, storage_id, expected.incarnation().as_uuid()).await?;
            let metadata = match managed::get_bucket_metadata(&store, storage_id).await {
                Ok(metadata) => metadata,
                Err(error) if is_managed_bucket_absent_error(&error) => {
                    return Err(StorageError::BucketNotFound(storage_id.to_owned()).into());
                }
                Err(error) => return Err(error.into()),
            };
            metadata.validate_bucket_handle(expected)?;
            if guard.is_lock_lost() {
                return Err(StorageError::PreconditionFailed.into());
            }
            Ok(guard)
        }
        .boxed()
    }

    pub(crate) fn checked_vector_store(&self, identity: &BucketHandle) -> Result<Arc<ECStore>, BucketResolveError> {
        self.validate_vector_bucket_handle(identity)?;
        self.object_store().ok_or(BucketResolveError::CapabilityUnavailable)
    }

    /// Update one Vector bucket configuration through its exact store after verifying
    /// `precheck` under the storage engine's lifecycle and metadata-transaction locks.
    ///
    /// The caller owns the accepted operation through storage and Vector audit completion,
    /// and must not hold a separate lifecycle guard across this call.
    pub(crate) fn mutate_managed_bucket_config_with_precheck<'a, P, PFut, E>(
        &'a self,
        identity: &'a BucketHandle,
        mutation: managed::ManagedBucketConfigMutation,
        precheck: P,
    ) -> BoxFuture<'a, Result<time::OffsetDateTime, managed::ManagedBucketPrecheckError<E, BucketResolveError>>>
    where
        P: FnOnce(&managed::BucketMetadata) -> PFut + Send + 'a,
        PFut: Future<Output = Result<(), E>> + Send + 'a,
        E: Send + 'a,
    {
        async move {
            enum DirectoryGuardedPrecheck<E> {
                Directory(BucketResolveError),
                Caller(E),
            }

            let store = self
                .checked_vector_store(identity)
                .map_err(managed::ManagedBucketPrecheckError::Storage)?;
            let usecase = self.clone();
            let expected = identity.clone();
            managed::mutate_managed_bucket_config_with_precheck(&store, identity, mutation, move |metadata| {
                let caller_fut = precheck(metadata);
                async move {
                    usecase
                        .verify_committed_vector_bucket_directory_handle(&expected)
                        .await
                        .map_err(DirectoryGuardedPrecheck::Directory)?;
                    caller_fut.await.map_err(DirectoryGuardedPrecheck::Caller)
                }
            })
            .await
            .map_err(|error| match error {
                managed::ManagedBucketPrecheckError::Precheck(DirectoryGuardedPrecheck::Directory(error)) => {
                    managed::ManagedBucketPrecheckError::Storage(error)
                }
                managed::ManagedBucketPrecheckError::Precheck(DirectoryGuardedPrecheck::Caller(error)) => {
                    managed::ManagedBucketPrecheckError::Precheck(error)
                }
                managed::ManagedBucketPrecheckError::Storage(error) => managed::ManagedBucketPrecheckError::Storage(error.into()),
            })
        }
        .boxed()
    }

    #[cfg(test)]
    pub(crate) async fn mutate_managed_bucket_config(
        &self,
        identity: &BucketHandle,
        mutation: managed::ManagedBucketConfigMutation,
    ) -> Result<time::OffsetDateTime, BucketResolveError> {
        match self
            .mutate_managed_bucket_config_with_precheck(identity, mutation, |_| async { Ok::<(), std::convert::Infallible>(()) })
            .await
        {
            Ok(updated) => Ok(updated),
            Err(managed::ManagedBucketPrecheckError::Precheck(never)) => match never {},
            Err(managed::ManagedBucketPrecheckError::Storage(error)) => Err(error),
        }
    }

    /// The service retains its admitted lifecycle guard and owns Vector authorization and audit.
    pub(crate) fn read_managed_bucket_metadata<'a>(
        &'a self,
        expected: &'a BucketHandle,
        guard: &'a BucketIncarnationFenceGuard,
    ) -> BoxFuture<'a, Result<Arc<managed::BucketMetadata>, BucketResolveError>> {
        async move {
            use rustfs_policy::policy::Validator;
            let store = self.checked_vector_store(expected)?;
            let storage_id = expected.storage_bucket_id();
            managed::validate_bucket_incarnation_fence(&store, guard, storage_id.as_str())?;
            let metadata = match managed::get_bucket_metadata(&store, storage_id.as_str()).await {
                Ok(metadata) => metadata,
                Err(error) if is_managed_bucket_absent_error(&error) => {
                    return Err(StorageError::BucketNotFound(storage_id.as_str().to_owned()).into());
                }
                Err(error) => return Err(error.into()),
            };
            if let Some(policy) = managed::ConfigState::of(&metadata.policy_config_json, &metadata.policy_config)
                .require(storage_id.as_str(), BUCKET_POLICY_CONFIG)?
            {
                policy.is_valid().map_err(StorageError::other)?;
            }
            managed::ConfigState::of(&metadata.encryption_config_xml, &metadata.sse_config)
                .require(storage_id.as_str(), BUCKET_SSECONFIG)?;
            managed::ConfigState::of(&metadata.tagging_config_xml, &metadata.tagging_config)
                .require(storage_id.as_str(), managed::BUCKET_TAGGING_CONFIG)?;
            metadata.validate_bucket_handle(expected)?;
            if guard.is_lock_lost() {
                return Err(StorageError::PreconditionFailed.into());
            }
            Ok(metadata)
        }
        .boxed()
    }

    /// Point-resolve the committed Vector bucket handle at `public_name` for
    /// `ListVectorBuckets` continuation anchor identity verification without
    /// scanning physical or directory buckets.
    pub(crate) fn resolve_listed_vector_bucket_anchor<'a>(
        &'a self,
        account: &'a AccountNamespaceId,
        region: &'a str,
        public_name: &'a str,
    ) -> BoxFuture<'a, Result<Option<BucketHandle>, BucketResolveError>> {
        async move {
            self.validate_managed_bucket_deployment(account, region)?;
            if !crate::table_catalog::is_valid_vector_bucket_public_name(public_name) {
                return Err(BucketIdentityError::InvalidPublicName.into());
            }
            let name = BucketPublicName::try_new(public_name.to_owned())?;
            let (_, store, backend) = self.vector_catalog_backend()?;
            for _attempt in 0..2 {
                let Some(snapshot) = crate::table_catalog::lookup_vector_bucket_directory_entry(&backend, account, region, &name)
                    .await
                    .map_err(StorageError::other)?
                else {
                    return Ok(None);
                };
                if !snapshot.is_committed() {
                    return Err(BucketResolveError::CapabilityUnavailable);
                }
                let handle = snapshot.bucket_handle().clone();
                let storage_id = handle.storage_bucket_id().as_str();
                let raw_meta = match managed::get_bucket_metadata(&store, storage_id).await {
                    Ok(meta) => meta,
                    Err(err) if is_managed_bucket_absent_error(&err) => continue,
                    Err(err) => return Err(err.into()),
                };
                if raw_meta.is_uncommitted_vector_creation_intent()? || raw_meta.is_retiring_vector_bucket()? {
                    return Err(BucketResolveError::CapabilityUnavailable);
                }
                let guard =
                    match acquire_managed_bucket_incarnation_fence_checked(&store, storage_id, handle.incarnation().as_uuid())
                        .await
                    {
                        Ok(guard) => guard,
                        Err(err) if is_managed_bucket_absent_error(&err) => continue,
                        Err(err) => return Err(err.into()),
                    };
                match self.read_managed_bucket_metadata(&handle, &guard).await {
                    Ok(_) => {}
                    Err(BucketResolveError::Storage(err)) if is_managed_bucket_absent_error(&err) => continue,
                    Err(err) => return Err(err),
                }
                let Some(latest) = crate::table_catalog::lookup_vector_bucket_directory_entry(&backend, account, region, &name)
                    .await
                    .map_err(StorageError::other)?
                else {
                    return Ok(None);
                };
                if latest.is_committed() && latest.bucket_handle() == &handle && !guard.is_lock_lost() {
                    return Ok(Some(handle));
                }
            }
            // Only a confirmed absent directory key can skip token identity validation.
            Err(BucketResolveError::CapabilityUnavailable)
        }
        .boxed()
    }

    /// Read one bounded page of committed Vector buckets directly from the ordered
    /// Catalog Vector Bucket Directory starting at `prefix` / `start_after`,
    /// without enumerating physical S3 or system buckets.
    pub(crate) fn list_vector_buckets_page<'a>(
        &'a self,
        account: &'a AccountNamespaceId,
        region: &'a str,
        prefix: Option<&'a str>,
        start_after: Option<&'a str>,
        max_results: usize,
    ) -> BoxFuture<'a, Result<VectorBucketListPage, BucketResolveError>> {
        async move {
            self.validate_managed_bucket_deployment(account, region)?;
            let (_, store, backend) = self.vector_catalog_backend()?;
            let target_count = max_results
                .checked_add(1)
                .ok_or_else(|| StorageError::other("Vector bucket page size overflow"))?;
            let mut entries = Vec::with_capacity(target_count.min(64));
            let mut cursor = start_after.map(str::to_owned);
            let mut stats = VectorBucketListStats::default();

            if max_results == 0 {
                #[cfg(test)]
                record_vector_bucket_list_stats(stats);
                return Ok(VectorBucketListPage {
                    entries,
                    has_more: false,
                    stats,
                });
            }

            while entries.len() < target_count {
                let needed = std::num::NonZeroUsize::new(target_count - entries.len()).unwrap_or(std::num::NonZeroUsize::MIN);
                let raw_page = crate::table_catalog::list_committed_vector_buckets_raw_page(
                    &backend,
                    account,
                    region,
                    prefix,
                    cursor.as_deref(),
                    needed,
                )
                .await
                .map_err(StorageError::other)?;
                stats.catalog_list_pages += raw_page.stats.catalog_list_pages;
                stats.catalog_keys_listed += raw_page.stats.catalog_keys_listed;
                stats.catalog_records_read += raw_page.stats.catalog_records_read;

                #[cfg(test)]
                {
                    let hook = LIST_MANAGED_BUCKETS_PAUSE_HOOK
                        .lock()
                        .expect("list managed buckets hook")
                        .clone();
                    if let Some(hook) = hook {
                        hook().await;
                    }
                }

                for initial in raw_page.entries {
                    if entries.len() >= target_count {
                        break;
                    }
                    let public_name = initial.bucket_handle().public_name().clone();
                    let mut candidate = Some(initial);
                    for attempt in 0..2 {
                        let current = match candidate.take() {
                            Some(current) if attempt == 0 => current,
                            _ => {
                                stats.catalog_records_read += 1;
                                let Some(reloaded) = crate::table_catalog::resolve_committed_vector_bucket(
                                    &backend,
                                    account,
                                    region,
                                    &public_name,
                                )
                                .await
                                .map_err(StorageError::other)?
                                else {
                                    break;
                                };
                                reloaded
                            }
                        };
                        let handle = current.bucket_handle().clone();
                        let storage_id = handle.storage_bucket_id().as_str();
                        stats.physical_bucket_metadata_reads += 1;
                        let raw_meta = match managed::get_bucket_metadata(&store, storage_id).await {
                            Ok(meta) => meta,
                            Err(err) if is_managed_bucket_absent_error(&err) => continue,
                            Err(err) => return Err(err.into()),
                        };
                        if raw_meta.is_uncommitted_vector_creation_intent()? || raw_meta.is_retiring_vector_bucket()? {
                            break;
                        }
                        if raw_meta.bucket_kind()? != BucketKind::Vector {
                            return Err(BucketResolveError::KindMismatch);
                        }
                        let guard = match acquire_managed_bucket_incarnation_fence_checked(
                            &store,
                            storage_id,
                            handle.incarnation().as_uuid(),
                        )
                        .await
                        {
                            Ok(guard) => guard,
                            Err(err) if is_managed_bucket_absent_error(&err) => continue,
                            Err(err) => return Err(err.into()),
                        };
                        match self.read_managed_bucket_metadata(&handle, &guard).await {
                            Ok(_) => {}
                            Err(BucketResolveError::Storage(err)) if is_managed_bucket_absent_error(&err) => continue,
                            Err(err) => return Err(err),
                        }
                        stats.catalog_records_read += 1;
                        let Some(latest) =
                            crate::table_catalog::resolve_committed_vector_bucket(&backend, account, region, &public_name)
                                .await
                                .map_err(StorageError::other)?
                        else {
                            break;
                        };
                        if latest.bucket_handle() != &handle {
                            candidate = Some(latest);
                            continue;
                        }
                        let created = latest.created_at().map_err(StorageError::other)?;
                        entries.push(ListedVectorBucketSummary { handle, created });
                        break;
                    }
                }

                if entries.len() >= target_count || !raw_page.is_truncated {
                    break;
                }
                let Some(last_key) = raw_page.last_key_name else {
                    break;
                };
                if cursor.as_deref() == Some(last_key.as_str()) {
                    return Err(StorageError::other("Vector bucket directory pagination cursor did not advance").into());
                }
                cursor = Some(last_key);
            }

            let has_more = entries.len() > max_results;
            if has_more {
                entries.truncate(max_results);
            }
            #[cfg(test)]
            record_vector_bucket_list_stats(stats);
            Ok(VectorBucketListPage {
                entries,
                has_more,
                stats,
            })
        }
        .boxed()
    }

    /// Returns current validated snapshots for committed Vector buckets by walking
    /// the ordered Catalog Vector Bucket Directory rather than enumerating physical buckets.
    #[cfg(test)]
    pub(crate) fn list_managed_buckets<'a>(
        &'a self,
        account: &'a AccountNamespaceId,
        region: &'a str,
    ) -> BoxFuture<'a, Result<ManagedBucketSnapshotList, BucketResolveError>> {
        async move {
            self.validate_managed_bucket_deployment(account, region)?;
            let mut snapshots = Vec::new();
            let mut after: Option<String> = None;
            loop {
                let page = self
                    .list_vector_buckets_page(account, region, None, after.as_deref(), 500)
                    .await?;
                let last = page
                    .entries
                    .last()
                    .map(|entry| entry.handle.public_name().as_str().to_owned());
                for item in page.entries {
                    let guard = match self.acquire_active_vector_bucket_guard(&item.handle).await {
                        Ok(guard) => guard,
                        Err(BucketResolveError::MissingIdentity) => continue,
                        Err(BucketResolveError::Storage(err)) if is_managed_bucket_absent_error(&err) => continue,
                        Err(err) => return Err(err),
                    };
                    let snapshot = match self.read_managed_bucket_metadata(&item.handle, &guard).await {
                        Ok(snapshot) => snapshot,
                        Err(BucketResolveError::Storage(err)) if is_managed_bucket_absent_error(&err) => continue,
                        Err(err) => return Err(err),
                    };
                    snapshots.push((item.handle, snapshot));
                }
                if !page.has_more {
                    break;
                }
                after = last;
            }
            Ok(snapshots)
        }
        .boxed()
    }

    pub(crate) fn validate_bucket_handle<'a>(
        &'a self,
        expected: &'a BucketHandle,
    ) -> BoxFuture<'a, Result<(), BucketResolveError>> {
        async move {
            let _guard = self.acquire_bucket_handle_guard(expected).await?;
            Ok(())
        }
        .boxed()
    }

    #[cfg(test)]
    pub fn without_context() -> Self {
        Self { context: None }
    }

    pub fn from_global() -> Self {
        Self {
            context: current_app_context(),
        }
    }

    /// Build the use-case bound to an explicit application context
    /// (backlog#1052 S6): the per-server request path passes its own context
    /// so the use-case resolves that server's store; `None` falls back to the
    /// ambient default.
    pub fn with_context(context: Option<std::sync::Arc<crate::runtime_sources::AppContext>>) -> Self {
        Self { context }
    }

    fn global_region(&self) -> Option<Region> {
        self.context.as_ref().and_then(|context| context.region().get())
    }

    fn additional_regions(&self) -> Vec<Region> {
        self.context
            .as_ref()
            .map(|context| context.region().additional())
            .unwrap_or_default()
    }

    fn object_store(&self) -> Option<Arc<ECStore>> {
        current_object_store_handle_for_context(self.context.as_deref())
    }

    /// Lists the buckets the caller of `envelope` may see, for either edge.
    ///
    /// The access phase must have installed the caller's `ReqInfo`. A caller allowed
    /// `s3:ListAllMyBuckets` sees every bucket; any other caller sees the buckets it may list or
    /// locate. `prefix`, `max-buckets`, `continuation-token` and `bucket-region` are honored. A
    /// `bucket-region` that does not name this deployment's endpoint region is `InvalidArgument`,
    /// as AWS answers a request sent to the wrong regional endpoint. A parameterized listing
    /// reports this deployment's region on every bucket; an unparameterized listing omits it.
    ///
    /// # Errors
    ///
    /// `AccessDenied` for an anonymous caller and for one that may see no bucket; `InvalidArgument`
    /// for `max-buckets` outside `1..=10000`, an undecodable continuation token, or a
    /// `bucket-region` that is not this deployment's endpoint region; `InternalError` when the
    /// store or IAM is not initialized or the access phase did not run; otherwise the storage
    /// error of the listing.
    pub fn execute_list_buckets(
        &self,
        envelope: RequestEnvelope,
        input: gateway_dto::ListBucketsInput,
    ) -> BoxFuture<'_, rustfs_s3_types::S3Result<gateway_dto::ListBucketsOutput>> {
        async move {
            let Some(store) = self.object_store() else {
                return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
            };

            if envelope
                .credentials()
                .is_none_or(|credentials| credentials.access_key().is_empty())
            {
                return Err(rustfs_s3_types::s3_error!(AccessDenied, "Access Denied"));
            }

            let pagination =
                parse_list_buckets_pagination(input.prefix, input.continuation_token, input.max_buckets, input.bucket_region)?;
            let deployment_region = list_buckets_deployment_region(self.global_region());
            validate_list_buckets_region(pagination.bucket_region.as_deref(), &deployment_region)?;
            let iam_authorization = prepare_list_buckets_iam_authorization(&envelope).await?;
            if iam_authorization.denies_all_without_policy_evaluation() {
                log_list_buckets_iam_implicit_deny(&envelope)?;
                return Err(ApiError::access_denied().into());
            }
            if iam_authorization.is_list_all_my_buckets_explicitly_denied().await {
                log_list_buckets_iam_explicit_deny(&envelope)?;
                return Err(ApiError::access_denied().into());
            }
            let bucket_infos = if iam_authorization.is_allowed("", S3Action::ListAllMyBucketsAction).await {
                store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?
            } else {
                log_list_buckets_iam_implicit_deny(&envelope)?;
                let bucket_infos = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;
                let mut had_buckets = false;
                let mut visible_bucket_infos = Vec::new();
                for info in bucket_infos {
                    if managed::BucketMetadata::is_canonical_vector_storage_bucket_id(&info.name) {
                        continue;
                    }
                    had_buckets = true;
                    if iam_authorization.is_allowed(&info.name, S3Action::ListBucketAction).await
                        || iam_authorization
                            .is_allowed(&info.name, S3Action::GetBucketLocationAction)
                            .await
                    {
                        visible_bucket_infos.push(info);
                    }
                }

                if !had_buckets {
                    if !iam_authorization.has_bucket_discovery_potential().await {
                        return Err(ApiError::access_denied().into());
                    }
                } else if visible_bucket_infos.is_empty() {
                    return Err(ApiError::access_denied().into());
                }
                visible_bucket_infos
            };

            let buckets = bucket_infos
                .iter()
                .filter(|info| !managed::BucketMetadata::is_canonical_vector_storage_bucket_id(&info.name))
                .map(|info| {
                    Ok(gateway_dto::Bucket {
                        name: dto_values::stored_bucket_name(&info.name)?,
                        creation_date: dto_values::timestamp(info.created.unwrap_or(time::OffsetDateTime::UNIX_EPOCH)),
                        bucket_region: pagination.parameterized.then(|| deployment_region.clone()),
                        ..Default::default()
                    })
                })
                .collect::<rustfs_s3_types::S3Result<_>>()?;
            let (buckets, continuation_token, prefix) = if pagination.parameterized {
                page_list_buckets(buckets, &pagination)
            } else {
                (buckets, None, None)
            };
            Ok(gateway_dto::ListBucketsOutput {
                buckets,
                owner: dto_values::owner(),
                continuation_token: continuation_token.map(OpaqueString::from),
                prefix,
            })
        }
        .instrument(tracing::debug_span!("execute_list_buckets"))
        .boxed()
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    #[serial_test::serial]
    async fn managed_bucket_config_mutation_retains_locks_after_caller_cancellation() {
        use crate::app::object::ManagedEncryption;
        use crate::app::storage_api::bucket_usecase::helper::run_owned_mutation;
        use crate::app::storage_api::object_usecase::contract::namespace::NamespaceLocking as _;
        use crate::app::storage_api::test::{
            RUSTFS_META_BUCKET,
            metadata_sys::ConfigWriteLockProbe,
            set_disk::{PutObjectCommitBarrier, PutObjectCommitPause},
        };

        let (request, access, store, _reset) =
            crate::app::object::managed_request_fixture_with_encryption(ManagedEncryption::Unencrypted).await;
        let context = request
            .server_context()
            .expect("server")
            .installed_app_context()
            .expect("context");
        let usecase = DefaultBucketUsecase::with_context(Some(context.clone()));
        let identity = access.bucket().clone();
        let bucket = identity.storage_bucket_id().as_str();
        let original = managed::get_bucket_metadata(&store, bucket).await.expect("original metadata");
        let barrier = PutObjectCommitBarrier::install(
            RUSTFS_META_BUCKET,
            &original.save_file_path(),
            PutObjectCommitPause::AfterRenameQuorum,
        );
        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        let mutation_identity = identity.clone();
        let mutation_policy = policy.clone();
        let mutation_usecase = DefaultBucketUsecase::with_context(Some(context.clone()));
        let (completed, completion) = tokio::sync::oneshot::channel();
        let mut caller = tokio::spawn(async move {
            run_owned_mutation(async move {
                let result = mutation_usecase
                    .mutate_managed_bucket_config(
                        &mutation_identity,
                        managed::ManagedBucketConfigMutation::PutPolicy {
                            policy_json: mutation_policy,
                        },
                    )
                    .await
                    .map_err(to_internal_error);
                completed.send(result.is_ok()).expect("storage completion observer");
                result
            })
            .await
        });
        tokio::select! {
            () = barrier.wait_until_paused() => {}
            result = &mut caller => panic!("owned mutation must reach persistence: {result:?}"),
        }
        caller.abort();
        assert!(caller.await.expect_err("cancel HTTP waiter").is_cancelled());
        // Prove the owner's lifecycle coverage before another config reader can mask its loss.
        // Cancel this probe before starting that reader because queued writers take precedence.
        {
            let manager = crate::app::storage_api::test::bootstrap_instance_ctx().lock_manager();
            let manager = manager.as_fast_lock_manager().expect("fixture lock manager");
            let waiters_before = manager.current_lock_counts().1;
            let lock = store.new_ns_lock(bucket, "").await.expect("owner lifecycle probe");
            let acquire = lock.get_write_lock(Duration::from_secs(5));
            tokio::pin!(acquire);
            std::future::poll_fn(|cx| match std::future::Future::poll(acquire.as_mut(), cx) {
                std::task::Poll::Pending => std::task::Poll::Ready(()),
                std::task::Poll::Ready(result) => panic!("the detached owner must still hold its lifecycle fence: {result:?}"),
            })
            .await;
            assert!(
                manager.current_lock_counts().1 > waiters_before,
                "the lifecycle writer entered the actual wait queue"
            );
        }
        let probe = ConfigWriteLockProbe::install(bucket);
        let tag_identity = identity.clone();
        let tag_usecase = DefaultBucketUsecase::with_context(Some(context));
        let mut tag_writer = tokio::spawn(async move {
            tag_usecase
                .mutate_managed_bucket_config(
                    &tag_identity,
                    managed::ManagedBucketConfigMutation::Tag {
                        tags: std::collections::BTreeMap::from([("queued".to_owned(), "tag".to_owned())]),
                    },
                )
                .await
        });
        tokio::select! {
            () = probe.wait_until_attempted() => {}
            result = &mut tag_writer => panic!("metadata writer must remain queued after caller cancellation: {result:?}"),
        }
        let lifecycle_lock = store.new_ns_lock(bucket, "").await.expect("lifecycle lock");
        let (pending, queued) = tokio::sync::oneshot::channel();
        let (acquired, acquisition) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let lifecycle_writer = tokio::spawn(async move {
            let acquire = lifecycle_lock.get_write_lock(Duration::from_secs(5));
            tokio::pin!(acquire);
            let mut pending = Some(pending);
            let guard = std::future::poll_fn(|cx| match std::future::Future::poll(acquire.as_mut(), cx) {
                std::task::Poll::Pending => {
                    if let Some(pending) = pending.take() {
                        pending.send(()).expect("record lifecycle wait");
                    }
                    std::task::Poll::Pending
                }
                ready => ready,
            })
            .await
            .expect("lifecycle writer eventually acquires");
            acquired.send(()).expect("record lifecycle acquisition");
            released.await.expect("release lifecycle writer");
            drop(guard);
        });
        tokio::time::timeout(Duration::from_secs(5), queued)
            .await
            .expect("lifecycle writer reaches Pending")
            .expect("pending observer");
        assert!(!tag_writer.is_finished(), "the detached owner retains the metadata transaction");
        assert!(!lifecycle_writer.is_finished(), "the detached owner retains the lifecycle fence");
        drop(barrier);
        assert!(
            tokio::time::timeout(Duration::from_secs(5), completion)
                .await
                .expect("detached storage completes")
                .expect("storage completion result")
        );
        tokio::time::timeout(Duration::from_secs(5), tag_writer)
            .await
            .expect("queued tag writer resumes")
            .expect("tag task")
            .expect("tag write");
        tokio::time::timeout(Duration::from_secs(5), acquisition)
            .await
            .expect("lifecycle writer resumes")
            .expect("acquisition observer");
        let final_metadata = managed::get_bucket_metadata(&store, bucket)
            .await
            .expect("committed metadata");
        assert_eq!(final_metadata.policy_config_json, policy);
        assert_eq!(final_metadata.bucket_identity_config_json, original.bucket_identity_config_json);
        assert_eq!(final_metadata.encryption_config_xml, original.encryption_config_xml);
        assert_eq!(
            final_metadata
                .tagging_config
                .as_ref()
                .expect("tag configuration")
                .tag_set
                .len(),
            1
        );
        release.send(()).expect("release writer");
        lifecycle_writer.await.expect("lifecycle writer completes");
        let guard = tokio::time::timeout(Duration::from_secs(5), usecase.acquire_bucket_handle_guard(&identity))
            .await
            .expect("all fences released")
            .expect("same committed identity");
        drop(guard);
    }

    use super::*;
    use crate::app::bucket_usecase::test_support::owned_envelope;
    use http::Method;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use tokio::sync::Notify;

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[tokio::test]
    async fn diagnostic_bucket_usecase_task_keeps_entry_and_permits_after_waiter_drop() {
        use super::diagnostic::{ReadVersionEntrySource, current_read_version_entry_source, with_read_version_entry};
        use rustfs_io_metrics::s3_http_metrics::{
            S3HttpRequestGuard, current_s3_http_operation_context, current_s3_http_operation_name, observe_s3_http_operation,
            with_s3_http_operation_context,
        };

        let mut request = S3HttpRequestGuard::new("PUT");
        let operation = request.in_scope(|| {
            observe_s3_http_operation(S3Operation::CreateBucket);
            current_s3_http_operation_context().expect("captured bucket operation")
        });
        let admission = Arc::new(BucketOperationAdmission::new(1, 1));
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let mut caller = Box::pin(with_s3_http_operation_context(Some(operation), async {
            with_read_version_entry(ReadVersionEntrySource::TierConfigReload, async {
                await_bucket_usecase_on_fresh_task_with_admission(
                    "test bucket operation",
                    admission.clone(),
                    |permit| async move {
                        entered_tx.send(()).expect("caller is present");
                        release_rx.await.expect("bucket work may finish");
                        let observed = with_read_version_entry(ReadVersionEntrySource::ConfigRead, async {
                            (current_s3_http_operation_name(), current_read_version_entry_source())
                        })
                        .await;
                        drop(permit);
                        finished_tx.send(observed).expect("completion observer is present");
                        Ok(())
                    },
                )
                .await
            })
            .await
        }));
        assert!(futures::poll!(caller.as_mut()).is_pending());
        entered_rx.await.expect("bucket task entered");
        drop(caller);
        drop(request);
        assert_eq!(current_read_version_entry_source(), None);
        assert_eq!(admission.active.available_permits(), 0);
        assert_eq!(admission.in_flight.available_permits(), 1);
        release_tx.send(()).expect("detached bucket task remains alive");
        assert_eq!(
            finished_rx.await.expect("bucket task completes"),
            (Some("s3:CreateBucket"), Some(ReadVersionEntrySource::TierConfigReload))
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while admission.in_flight.available_permits() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("completed task releases admission");
        assert_eq!(admission.active.available_permits(), 1);
        let internal = await_bucket_usecase_on_fresh_task_with_admission("internal test", admission, |_permit| async {
            Ok((current_s3_http_operation_name(), current_read_version_entry_source()))
        })
        .await
        .expect("unscoped bucket task completes");
        assert_eq!(internal, (None, None));
    }

    #[tokio::test]
    async fn bucket_usecase_task_preserves_http_operation_context() {
        use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, current_s3_http_operation_name, observe_s3_http_operation};

        for operation in [S3Operation::CreateBucket, S3Operation::DeleteBucket] {
            for fail in [false, true] {
                let mut request = S3HttpRequestGuard::new("PUT");
                request.in_scope(|| observe_s3_http_operation(operation));
                let admission = Arc::new(BucketOperationAdmission::new(1, 1));
                let mut task = Box::pin(await_bucket_usecase_on_fresh_task_with_admission(
                    "test bucket operation",
                    admission.clone(),
                    move |_permit| async move {
                        assert_eq!(current_s3_http_operation_name(), Some(operation.as_str()));
                        tokio::task::yield_now().await;
                        assert_eq!(current_s3_http_operation_name(), Some(operation.as_str()));
                        if fail {
                            Err(S3Error::with_message(S3ErrorCode::InternalError, "test failure"))
                        } else {
                            Ok(())
                        }
                    },
                ));
                let result = std::future::poll_fn(|cx| request.in_scope(|| task.as_mut().poll(cx))).await;
                assert_eq!(result.is_err(), fail);
                assert_eq!(request.in_scope(current_s3_http_operation_name), Some(operation.as_str()));
                assert_eq!(current_s3_http_operation_name(), None);
                assert_eq!(admission.active.available_permits(), 1);
                assert_eq!(admission.in_flight.available_permits(), 2);
            }
        }

        let internal = await_bucket_usecase_on_fresh_task_with_admission(
            "internal bucket operation",
            Arc::new(BucketOperationAdmission::new(1, 1)),
            |_permit| async { Ok(current_s3_http_operation_name()) },
        )
        .await
        .expect("internal task should complete");
        assert_eq!(internal, None, "internal work must not inherit a previous request");
    }

    #[tokio::test]
    async fn bucket_usecase_task_finishes_post_commit_hooks_after_parent_cancellation() {
        let admission = Arc::new(BucketOperationAdmission::new(1, 1));
        let committed = Arc::new(Notify::new());
        let committed_wait = committed.notified();
        let release_hook = Arc::new(Notify::new());
        let finished = Arc::new(Notify::new());
        let finished_wait = finished.notified();
        let hook_ran = Arc::new(AtomicBool::new(false));
        let committed_for_task = committed.clone();
        let release_hook_for_task = release_hook.clone();
        let finished_for_task = finished.clone();
        let hook_ran_for_task = hook_ran.clone();
        let parent_task = await_bucket_usecase_on_fresh_task_with_admission(
            "test bucket operation",
            admission.clone(),
            move |mutation_permit| async move {
                drop(mutation_permit);
                committed_for_task.notify_one();
                release_hook_for_task.notified().await;
                assert_eq!(
                    rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_name(),
                    Some("s3:CreateBucket"),
                    "the detached hook retains attribution after the parent is cancelled"
                );
                hook_ran_for_task.store(true, Ordering::SeqCst);
                finished_for_task.notify_one();
                Ok(())
            },
        );
        let parent = tokio::spawn(async move {
            let mut request = rustfs_io_metrics::s3_http_metrics::S3HttpRequestGuard::new("PUT");
            request.in_scope(|| rustfs_io_metrics::s3_http_metrics::observe_s3_http_operation(S3Operation::CreateBucket));
            let mut parent_task = Box::pin(parent_task);
            std::future::poll_fn(|cx| request.in_scope(|| parent_task.as_mut().poll(cx))).await
        });
        committed_wait.await;

        parent.abort();
        let _ = parent.await;
        assert_eq!(admission.active.available_permits(), 1);
        assert_eq!(admission.in_flight.available_permits(), 1, "cancelled post-commit work stays bounded");
        release_hook.notify_waiters();
        tokio::time::timeout(Duration::from_secs(1), finished_wait)
            .await
            .expect("the post-commit hook should finish after request cancellation");

        assert!(
            hook_ran.load(Ordering::SeqCst),
            "the fresh task must own both the storage mutation and its post-commit hooks"
        );
        assert_eq!(admission.active.available_permits(), 1);
        assert_eq!(admission.in_flight.available_permits(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn bucket_usecase_admission_releases_execution_during_slow_post_commit_work() {
        let admission = Arc::new(BucketOperationAdmission::new(
            BUCKET_OPERATION_CONCURRENCY,
            BUCKET_OPERATION_QUEUE_CAPACITY,
        ));
        let active_mutations = Arc::new(AtomicUsize::new(0));
        let peak_mutations = Arc::new(AtomicUsize::new(0));
        let (committed_tx, mut committed_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut tasks = Vec::new();
        for _ in 0..100 {
            let active = active_mutations.clone();
            let peak = peak_mutations.clone();
            let committed = committed_tx.clone();
            tasks.push(tokio::spawn(await_bucket_usecase_on_fresh_task_with_admission(
                "bucket creation",
                admission.clone(),
                move |mutation_permit| async move {
                    let count = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(count, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    drop(mutation_permit);
                    committed.send(()).expect("record commit");
                    tokio::time::sleep(Duration::from_secs(4)).await;
                    Ok(())
                },
            )));
        }
        tokio::time::timeout(Duration::from_secs(1), async {
            for _ in 0..100 {
                committed_rx.recv().await.expect("every mutation commits");
            }
        })
        .await
        .expect("peer reloads must not serialize subsequent mutations");
        assert_eq!(peak_mutations.load(Ordering::SeqCst), BUCKET_OPERATION_CONCURRENCY);
        assert!(
            tasks.iter().all(|task| !task.is_finished()),
            "requests must still await their post-commit work"
        );
        assert_eq!(admission.active.available_permits(), BUCKET_OPERATION_CONCURRENCY);
        assert_eq!(
            admission.in_flight.available_permits(),
            BUCKET_OPERATION_CONCURRENCY + BUCKET_OPERATION_QUEUE_CAPACITY - 100
        );

        await_bucket_usecase_on_fresh_task_with_admission("bucket deletion", admission.clone(), |mutation_permit| async move {
            let _mutation_permit = mutation_permit;
            Ok(())
        })
        .await
        .expect("deletion can execute while creates await peer reloads");
        for task in tasks {
            task.await.expect("request joins").expect("queued creation succeeds");
        }
        assert_eq!(
            admission.in_flight.available_permits(),
            BUCKET_OPERATION_CONCURRENCY + BUCKET_OPERATION_QUEUE_CAPACITY
        );
    }

    #[tokio::test]
    async fn bucket_usecase_admission_bounds_post_commit_work_after_request_cancellation() {
        let admission = Arc::new(BucketOperationAdmission::new(1, 1));
        let release = Arc::new(Semaphore::new(0));
        let (committed_tx, mut committed_rx) = tokio::sync::mpsc::unbounded_channel();
        let (finished_tx, mut finished_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut parents = Vec::new();
        for _ in 0..2 {
            let release = release.clone();
            let committed = committed_tx.clone();
            let finished = finished_tx.clone();
            parents.push(tokio::spawn(await_bucket_usecase_on_fresh_task_with_admission(
                "bucket creation",
                admission.clone(),
                move |mutation_permit| async move {
                    drop(mutation_permit);
                    committed.send(()).expect("record commit");
                    release.acquire().await.expect("release hook").forget();
                    finished.send(()).expect("record completion");
                    Ok(())
                },
            )));
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..2 {
                committed_rx.recv().await.expect("operation commits");
            }
        })
        .await
        .expect("both operations reach post-commit work");
        for parent in parents {
            parent.abort();
            assert!(parent.await.expect_err("caller cancelled").is_cancelled());
        }
        assert_eq!(admission.active.available_permits(), 1);
        assert_eq!(admission.in_flight.available_permits(), 0);
        let started = Arc::new(AtomicBool::new(false));
        let started_for_task = started.clone();
        let error = await_bucket_usecase_on_fresh_task_with_admission(
            "bucket creation",
            admission.clone(),
            move |mutation_permit| async move {
                let _mutation_permit = mutation_permit;
                started_for_task.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await
        .expect_err("unfinished hooks consume the total operation budget");
        assert_eq!(error.code(), &S3ErrorCode::SlowDown);
        assert_eq!(error.message(), Some("bucket creation in-flight limit reached; retry later"));
        assert_eq!(error.headers().expect("retry headers")[http::header::RETRY_AFTER], "1");
        assert!(!started.load(Ordering::SeqCst));
        release.add_permits(2);
        tokio::time::timeout(Duration::from_secs(5), async {
            for _ in 0..2 {
                finished_rx.recv().await.expect("detached hook completes");
            }
            while admission.in_flight.available_permits() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("capacity recovers after hooks complete");
        let permits = admission.acquire("bucket deletion").await.expect("new operation is admitted");
        drop(permits);
    }

    #[tokio::test(start_paused = true)]
    async fn bucket_usecase_admission_times_out_without_starting_work() {
        let admission = Arc::new(BucketOperationAdmission::new(1, 1));
        let held = admission.active.clone().acquire_owned().await.expect("hold active slot");
        let started = Arc::new(AtomicBool::new(false));
        let started_for_task = started.clone();
        let result = await_bucket_usecase_on_fresh_task_with_admission(
            "test bucket operation",
            admission.clone(),
            move |mutation_permit| async move {
                let _mutation_permit = mutation_permit;
                started_for_task.store(true, Ordering::SeqCst);
                Ok(())
            },
        )
        .await;
        let error = result.expect_err("queued request must time out");
        assert_eq!(error.code(), &S3ErrorCode::SlowDown);
        assert_eq!(error.headers().expect("retry headers")[http::header::RETRY_AFTER], "1");
        assert!(!started.load(Ordering::SeqCst), "timed-out work must not start");
        assert_eq!(admission.waiting.available_permits(), 1);
        assert_eq!(admission.in_flight.available_permits(), 2);
        drop(held);
        assert_eq!(admission.active.available_permits(), 1);
    }

    #[tokio::test]
    async fn bucket_usecase_admission_queues_bursts_with_bounded_execution() {
        let admission = Arc::new(BucketOperationAdmission::new(
            BUCKET_OPERATION_CONCURRENCY,
            BUCKET_OPERATION_QUEUE_CAPACITY,
        ));
        let release = Arc::new(Semaphore::new(0));
        let started = Arc::new(AtomicUsize::new(0));
        let mut tasks = Vec::with_capacity(100);
        for _ in 0..100 {
            let admission_for_task = admission.clone();
            let release_for_task = release.clone();
            let started_for_task = started.clone();
            tasks.push(tokio::spawn(await_bucket_usecase_on_fresh_task_with_admission(
                "test bucket operation",
                admission_for_task,
                move |mutation_permit| async move {
                    let _mutation_permit = mutation_permit;
                    started_for_task.fetch_add(1, Ordering::SeqCst);
                    release_for_task.acquire().await.expect("release gate").forget();
                    Ok(())
                },
            )));
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while admission.waiting.available_permits() != BUCKET_OPERATION_QUEUE_CAPACITY - 92
                || started.load(Ordering::SeqCst) != BUCKET_OPERATION_CONCURRENCY
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all excess operations should queue");
        assert_eq!(started.load(Ordering::SeqCst), BUCKET_OPERATION_CONCURRENCY);
        release.add_permits(100);
        for task in tasks {
            task.await.expect("request task joins").expect("burst operation succeeds");
        }
        assert_eq!(started.load(Ordering::SeqCst), 100);
        assert_eq!(admission.active.available_permits(), BUCKET_OPERATION_CONCURRENCY);
        assert_eq!(admission.waiting.available_permits(), BUCKET_OPERATION_QUEUE_CAPACITY);
    }

    #[tokio::test]
    async fn bucket_usecase_admission_bounds_queue_and_cancels_waiters() {
        let admission = Arc::new(BucketOperationAdmission::new(1, 1));
        let held = admission.active.clone().acquire_owned().await.expect("hold active slot");
        let started = Arc::new(AtomicBool::new(false));
        let started_for_task = started.clone();
        let queued = tokio::spawn(await_bucket_usecase_on_fresh_task_with_admission(
            "test bucket operation",
            admission.clone(),
            move |mutation_permit| async move {
                let _mutation_permit = mutation_permit;
                started_for_task.store(true, Ordering::SeqCst);
                Ok(())
            },
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            while admission.waiting.available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("request should queue");
        let error = admission
            .acquire("test bucket operation")
            .await
            .expect_err("full queue rejects immediately");
        assert_eq!(error.code(), &S3ErrorCode::SlowDown);
        assert_eq!(error.headers().expect("retry headers")[http::header::RETRY_AFTER], "1");
        let response = error.to_http_response().expect("serialize admission error");
        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()[http::header::RETRY_AFTER], "1");
        use http_body_util::BodyExt as _;
        let body = response.into_body().collect().await.expect("read error XML").to_bytes();
        assert!(String::from_utf8_lossy(&body).contains("<Code>SlowDown</Code>"));
        queued.abort();
        assert!(queued.await.expect_err("queued request was cancelled").is_cancelled());
        assert_eq!(admission.waiting.available_permits(), 1);
        assert_eq!(admission.in_flight.available_permits(), 2);
        drop(held);
        assert!(!started.load(Ordering::SeqCst), "cancelled waiter must not mutate storage");
        await_bucket_usecase_on_fresh_task_with_admission("test bucket operation", admission, |mutation_permit| async move {
            let _mutation_permit = mutation_permit;
            Ok(())
        })
        .await
        .expect("admission recovers after cancellation");
    }

    #[tokio::test]
    async fn bucket_usecase_admission_maps_closed_semaphore_to_internal_error() {
        for close_in_flight in [false, true] {
            let admission = BucketOperationAdmission::new(1, 1);
            if close_in_flight {
                admission.in_flight.close();
            } else {
                admission.active.close();
            }
            let error = admission
                .acquire("test bucket operation")
                .await
                .expect_err("closed admission must fail");
            assert_eq!(error.code(), &S3ErrorCode::InternalError);
            assert_eq!(admission.in_flight.available_permits(), 2);
        }
    }

    #[tokio::test]
    async fn bucket_usecase_task_maps_panics_to_internal_errors() {
        for post_commit in [false, true] {
            let admission = Arc::new(BucketOperationAdmission::new(1, 1));
            let result: S3Result<()> = await_bucket_usecase_on_fresh_task_with_admission(
                "test bucket operation",
                admission.clone(),
                move |mutation_permit| async move {
                    let mut mutation_permit = Some(mutation_permit);
                    if post_commit {
                        drop(mutation_permit.take());
                    }
                    panic!("injected bucket task panic");
                },
            )
            .await;

            let err = result.expect_err("a bucket task panic must be returned as an error");
            assert_eq!(err.code(), &S3ErrorCode::InternalError);
            assert!(err.message().is_some_and(|message| message.contains("task failed")));
            assert_eq!(admission.active.available_permits(), 1);
            assert_eq!(admission.in_flight.available_permits(), 2);
        }
    }

    #[test]
    #[serial_test::serial]
    fn scanner_maintenance_reload_marks_only_scanner_owned_config_changes() {
        const BUCKET: &str = "scanner-maintenance-reload-test";
        rustfs_scanner::clear_dirty_usage_bucket(BUCKET);
        let before = rustfs_scanner::scanner_maintenance_generation();

        record_local_scanner_maintenance_reload(BUCKET, false);
        assert_eq!(rustfs_scanner::scanner_maintenance_generation(), before);

        record_local_scanner_maintenance_reload(BUCKET, true);
        assert_eq!(rustfs_scanner::scanner_maintenance_generation(), before.saturating_add(1));
        rustfs_scanner::clear_dirty_usage_bucket(BUCKET);
    }

    #[test]
    fn build_request_with_req_info_preserves_owner_state() {
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo {
            is_owner: true,
            ..Default::default()
        });

        // Same facts `RequestEnvelope::from_s3s` copies. Credentials, region, and service stay absent.
        let envelope = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::PUT,
                uri: http::Uri::from_static("/"),
                headers: http::HeaderMap::new(),
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        );
        assert!(envelope.req_info().expect("req info should be present").is_owner);
    }

    #[tokio::test]
    async fn execute_list_buckets_returns_internal_error_when_store_uninitialized() {
        let usecase = DefaultBucketUsecase::without_context();

        let err = usecase
            .execute_list_buckets(owned_envelope(Method::GET), gateway_dto::ListBucketsInput::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
    }

    fn listed_bucket(name: &str) -> gateway_dto::Bucket {
        gateway_dto::Bucket {
            name: rustfs_gateway_types::BucketName::new(name).expect("valid bucket name"),
            ..Default::default()
        }
    }

    #[test]
    fn list_buckets_pagination_rejects_out_of_range_max_buckets() {
        for value in [0, -1, LIST_BUCKETS_MAX + 1] {
            let error = parse_list_buckets_pagination(None, None, Some(value), None).expect_err("invalid max-buckets");
            assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        }
    }

    #[test]
    fn list_buckets_pagination_decodes_and_validates_the_continuation_token() {
        let token = encode_list_objects_v2_continuation_token("bucket-b");
        let params = parse_list_buckets_pagination(None, Some(OpaqueString::from(token)), None, None).expect("valid token");
        assert!(params.parameterized);
        assert_eq!(params.start_after.as_deref(), Some("bucket-b"));

        let empty =
            parse_list_buckets_pagination(None, Some(OpaqueString::from("")), None, None).expect("empty token is ignored");
        assert!(!empty.parameterized);
        assert_eq!(empty.start_after, None);

        let error =
            parse_list_buckets_pagination(None, Some(OpaqueString::from("not-base64")), None, None).expect_err("invalid token");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    }

    #[test]
    fn list_buckets_region_filter_is_parameterized_and_validates_the_endpoint_region() {
        let params =
            parse_list_buckets_pagination(None, None, None, Some(RUSTFS_REGION.to_owned())).expect("valid region filter");
        assert!(params.parameterized);
        assert_eq!(params.bucket_region.as_deref(), Some(RUSTFS_REGION));

        let unfiltered = parse_list_buckets_pagination(None, None, None, None).expect("no region filter");
        assert!(!unfiltered.parameterized);

        assert!(validate_list_buckets_region(None, RUSTFS_REGION).is_ok());
        assert!(validate_list_buckets_region(Some(RUSTFS_REGION), RUSTFS_REGION).is_ok());
        let upper = RUSTFS_REGION.to_ascii_uppercase();
        assert!(validate_list_buckets_region(Some(upper.as_str()), RUSTFS_REGION).is_ok());

        let wrong = validate_list_buckets_region(Some("eu-west-1"), RUSTFS_REGION).expect_err("wrong endpoint region");
        assert_eq!(wrong.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        let invalid = validate_list_buckets_region(Some("not a region"), RUSTFS_REGION).expect_err("invalid region");
        assert_eq!(invalid.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    }

    #[test]
    fn list_buckets_pagination_sorts_prefixes_pages_and_emits_the_next_token() {
        let buckets = vec![
            listed_bucket("delta"),
            listed_bucket("alpha"),
            listed_bucket("beta"),
            listed_bucket("alpine"),
        ];
        let params = ListBucketsPagination {
            prefix: Some("al".into()),
            max_buckets: 1,
            start_after: None,
            bucket_region: None,
            parameterized: true,
        };
        let (page, token, prefix) = page_list_buckets(buckets, &params);
        assert_eq!(page.iter().map(|bucket| bucket.name.as_str()).collect::<Vec<_>>(), vec!["alpha"]);
        assert_eq!(prefix.as_deref(), Some("al"));
        assert_eq!(token, Some(encode_list_objects_v2_continuation_token("alpha")));

        let next = ListBucketsPagination {
            prefix: Some("al".into()),
            max_buckets: 1,
            start_after: Some("alpha".into()),
            bucket_region: None,
            parameterized: true,
        };
        let (page, token, _) = page_list_buckets(vec![listed_bucket("alpine"), listed_bucket("alpha")], &next);
        assert_eq!(page.iter().map(|bucket| bucket.name.as_str()).collect::<Vec<_>>(), vec!["alpine"]);
        assert!(token.is_none());
    }

    #[test]
    fn list_buckets_pagination_omits_the_token_when_the_page_is_exact() {
        let params = ListBucketsPagination {
            prefix: None,
            max_buckets: 2,
            start_after: None,
            bucket_region: None,
            parameterized: true,
        };
        let (page, token, _) = page_list_buckets(vec![listed_bucket("bravo"), listed_bucket("alpha")], &params);
        assert_eq!(page.iter().map(|bucket| bucket.name.as_str()).collect::<Vec<_>>(), vec!["alpha", "bravo"]);
        assert!(token.is_none());
    }

    struct LegacyDiskBucketGuard {
        disk_paths: Vec<std::path::PathBuf>,
        bucket: String,
    }

    impl Drop for LegacyDiskBucketGuard {
        fn drop(&mut self) {
            for disk_path in &self.disk_paths {
                let _ = std::fs::remove_dir_all(disk_path.join(&self.bucket));
            }
        }
    }

    async fn seed_legacy_general_rustfs_v_bucket() -> LegacyDiskBucketGuard {
        let (disk_paths, _) = crate::app::gating_test_env::shared_gating_ecstore_and_disk_paths().await;
        let bucket = format!("rustfs-v-legacy-{}", uuid::Uuid::new_v4());
        assert!(!managed::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket));
        for disk_path in &disk_paths {
            tokio::fs::create_dir_all(disk_path.join(&bucket))
                .await
                .expect("seed pre-existing non-canonical rustfs-v-* directory");
        }
        LegacyDiskBucketGuard { disk_paths, bucket }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_list_buckets_hides_managed_storage_from_owner() {
        crate::app::gating_test_env::shared_gating_ambient().await;
        let (request, access, store, _reset) = crate::app::object::managed_request_fixture().await;
        let server = request.server_context().expect("server context").clone();
        let context = server.installed_app_context().expect("installed context");
        let general = format!("general-list-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&general, &MakeBucketOptions::default())
            .await
            .expect("ordinary bucket");
        let legacy = seed_legacy_general_rustfs_v_bucket().await;
        let mut extensions = http::Extensions::new();
        extensions.insert(ReqInfo {
            cred: Some(rustfs_credentials::Credentials {
                access_key: "managed-list-owner".into(),
                ..Default::default()
            }),
            is_owner: true,
            ..Default::default()
        });
        extensions.insert(server);
        let request = RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: Method::GET,
                uri: http::Uri::from_static("/"),
                headers: http::HeaderMap::new(),
                credentials: Some(
                    crate::app::RequestCredentials::new("managed-list-owner".into(), "managed-list-test-secret".into(), None)
                        .expect("nonempty test secret"),
                ),
                region: None,
                service: None,
            },
            extensions,
        );
        let output = DefaultBucketUsecase::with_context(Some(context))
            .execute_list_buckets(request, gateway_dto::ListBucketsInput::default())
            .await
            .expect("owner bucket listing");
        assert!(output.buckets.iter().any(|bucket| bucket.name.as_str() == general));
        assert!(
            output.buckets.iter().any(|bucket| bucket.name.as_str() == legacy.bucket),
            "pre-existing non-canonical rustfs-v-* general bucket must remain visible in ListBuckets"
        );
        assert!(
            output
                .buckets
                .iter()
                .all(|bucket| bucket.name.as_str() != access.bucket().storage_bucket_id().as_str())
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_list_buckets_validates_bucket_region_against_the_endpoint() {
        crate::app::gating_test_env::shared_gating_ambient().await;
        let (request, _access, store, _reset) = crate::app::object::managed_request_fixture().await;
        let server = request.server_context().expect("server context").clone();
        let context = server.installed_app_context().expect("installed context");
        let general = format!("general-region-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&general, &MakeBucketOptions::default())
            .await
            .expect("ordinary bucket");

        let envelope = || {
            let mut extensions = http::Extensions::new();
            extensions.insert(ReqInfo {
                cred: Some(rustfs_credentials::Credentials {
                    access_key: "managed-list-owner".into(),
                    ..Default::default()
                }),
                is_owner: true,
                ..Default::default()
            });
            extensions.insert(server.clone());
            RequestEnvelope::from_parts(
                crate::app::RequestHead {
                    method: Method::GET,
                    uri: http::Uri::from_static("/"),
                    headers: http::HeaderMap::new(),
                    credentials: Some(
                        crate::app::RequestCredentials::new("managed-list-owner".into(), "managed-list-test-secret".into(), None)
                            .expect("nonempty test secret"),
                    ),
                    region: None,
                    service: None,
                },
                extensions,
            )
        };

        let usecase = DefaultBucketUsecase::with_context(Some(context));
        let deployment_region = usecase
            .global_region()
            .map_or_else(|| RUSTFS_REGION.to_owned(), |region| region.to_string());
        let matching = usecase
            .execute_list_buckets(
                envelope(),
                gateway_dto::ListBucketsInput {
                    bucket_region: Some(deployment_region.clone()),
                    ..Default::default()
                },
            )
            .await
            .expect("matching region listing");
        assert!(matching.buckets.iter().any(|bucket| bucket.name.as_str() == general));
        assert!(matching.continuation_token.is_none());
        assert!(matching.prefix.is_none());
        assert!(
            matching
                .buckets
                .iter()
                .all(|bucket| bucket.bucket_region.as_deref() == Some(deployment_region.as_str())),
            "a parameterized listing carries the deployment region on every bucket"
        );

        let unpaginated = usecase
            .execute_list_buckets(envelope(), gateway_dto::ListBucketsInput::default())
            .await
            .expect("unparameterized listing");
        assert!(unpaginated.buckets.iter().any(|bucket| bucket.name.as_str() == general));
        assert!(
            unpaginated.buckets.iter().all(|bucket| bucket.bucket_region.is_none()),
            "an unparameterized listing omits the per-bucket region"
        );

        let upper = usecase
            .execute_list_buckets(
                envelope(),
                gateway_dto::ListBucketsInput {
                    bucket_region: Some(deployment_region.to_ascii_uppercase()),
                    ..Default::default()
                },
            )
            .await
            .expect("uppercase endpoint region listing");
        assert!(upper.buckets.iter().any(|bucket| bucket.name.as_str() == general));
        assert!(
            upper
                .buckets
                .iter()
                .all(|bucket| bucket.bucket_region.as_deref() == Some(deployment_region.as_str())),
            "the canonical deployment region is reported for an uppercase request"
        );

        let wrong = usecase
            .execute_list_buckets(
                envelope(),
                gateway_dto::ListBucketsInput {
                    bucket_region: Some(format!("not-{deployment_region}")),
                    ..Default::default()
                },
            )
            .await
            .expect_err("a different endpoint region is rejected");
        assert_eq!(wrong.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
    }

    #[test]
    fn vector_bucket_handle_allocation_assigns_distinct_physical_ids_and_incarnations() {
        let account = AccountNamespaceId::empty();
        let public_name = BucketPublicName::try_new("my-vectors".into()).expect("public name");
        let first = crate::table_catalog::allocate_vector_bucket_handle(account.clone(), "us-east-1".into(), public_name.clone())
            .expect("first allocated handle");
        let second = crate::table_catalog::allocate_vector_bucket_handle(account, "us-east-1".into(), public_name)
            .expect("second allocated handle");
        assert!(managed::BucketMetadata::is_canonical_vector_storage_bucket_id(
            first.storage_bucket_id().as_str()
        ));
        assert!(managed::BucketMetadata::is_canonical_vector_storage_bucket_id(
            second.storage_bucket_id().as_str()
        ));
        assert_ne!(first.storage_bucket_id(), second.storage_bucket_id());
        assert_ne!(first.incarnation(), second.incarnation());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn managed_bucket_resolver_checks_instance_region_kind_and_identity() {
        let (request, access, store, _reset) = crate::app::object::managed_request_fixture().await;
        let context = request
            .server_context()
            .expect("server")
            .installed_app_context()
            .expect("context");
        let usecase = DefaultBucketUsecase::with_context(Some(context));
        let identity = access.bucket();
        let account = AccountNamespaceId::empty();
        let resolved = usecase
            .resolve_bucket_handle(BucketKind::Vector, &account, identity.region(), identity.public_name())
            .await
            .expect("real committed binding");
        assert_eq!(&resolved, identity);
        assert!(matches!(
            usecase
                .resolve_bucket_handle(BucketKind::Vector, &account, "another-region", identity.public_name())
                .await,
            Err(BucketResolveError::IdentityMismatch)
        ));
        let internal_name = BucketPublicName::try_new(identity.storage_bucket_id().as_str().into()).expect("internal name");
        assert!(matches!(
            usecase
                .resolve_bucket_handle(BucketKind::General, &account, identity.region(), &internal_name)
                .await,
            Err(BucketResolveError::KindMismatch)
        ));
        for name in ["Abc", "abc.def", "-abc", "abc-", "ab"] {
            let name = BucketPublicName::try_new(name.into()).expect("basic name syntax");
            assert!(matches!(
                usecase
                    .resolve_bucket_handle(BucketKind::Vector, &account, identity.region(), &name)
                    .await,
                Err(BucketResolveError::InvalidIdentity(BucketIdentityError::InvalidPublicName))
            ));
        }
        let missing = BucketPublicName::try_new(format!("absent-{}", uuid::Uuid::new_v4().simple())).expect("missing name");
        assert!(matches!(
            usecase
                .resolve_bucket_handle(BucketKind::Vector, &account, identity.region(), &missing)
                .await,
            Err(BucketResolveError::MissingIdentity)
        ));
        let general = BucketPublicName::try_new(format!("legacy-{}", uuid::Uuid::new_v4().simple())).expect("general name");
        store
            .make_bucket(general.as_str(), &MakeBucketOptions::default())
            .await
            .expect("ordinary bucket");
        assert_eq!(
            usecase
                .resolve_bucket_handle(BucketKind::General, &account, identity.region(), &general)
                .await
                .expect("ordinary identity")
                .kind(),
            BucketKind::General
        );
        assert!(matches!(
            DefaultBucketUsecase::without_context().validate_bucket_handle(identity).await,
            Err(BucketResolveError::CapabilityUnavailable)
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn managed_bucket_create_retries_exact_identity_and_rejects_conflicts() {
        use crate::app::storage_api::managed::BucketIncarnation;
        let (request, access, store, _reset) = crate::app::object::managed_request_fixture().await;
        let context = request
            .server_context()
            .expect("server")
            .installed_app_context()
            .expect("context");
        let usecase = DefaultBucketUsecase::with_context(Some(context));
        let metadata = managed::get_bucket_metadata(&store, access.bucket().storage_bucket_id().as_str())
            .await
            .expect("SSE configuration");
        let name = BucketPublicName::try_new(format!("created-{}", uuid::Uuid::new_v4().simple())).expect("name");
        let account = AccountNamespaceId::empty();
        let identity = crate::table_catalog::allocate_vector_bucket_handle(account, access.bucket().region().into(), name)
            .expect("identity");
        for _ in 0..2 {
            assert_eq!(
                usecase
                    .create_managed_bucket(identity.clone(), metadata.encryption_config_xml.clone(), Vec::new())
                    .await
                    .expect("exact creation retry"),
                identity
            );
        }
        let conflicting = BucketHandle::try_from_parts(
            identity.kind(),
            identity.account_namespace_id().clone(),
            identity.region().into(),
            identity.public_name().clone(),
            identity.storage_bucket_id().clone(),
            BucketIncarnation::try_new(uuid::Uuid::new_v4()).expect("different incarnation"),
        )
        .expect("conflicting identity");
        assert!(matches!(
            usecase.acquire_bucket_handle_guard(&conflicting).await,
            Err(BucketResolveError::Storage(StorageError::BucketNotFound(_)))
        ));
        assert!(matches!(
            usecase
                .create_managed_bucket(conflicting, metadata.encryption_config_xml.clone(), Vec::new())
                .await,
            Err(BucketResolveError::Storage(StorageError::PreconditionFailed))
        ));
        assert!(
            usecase
                .create_managed_bucket(identity.clone(), Vec::new(), Vec::new())
                .await
                .is_err()
        );
        assert_eq!(
            usecase
                .resolve_bucket_handle(
                    identity.kind(),
                    identity.account_namespace_id(),
                    identity.region(),
                    identity.public_name()
                )
                .await
                .expect("original survives"),
            identity
        );
    }
    #[tokio::test]
    #[serial_test::serial]
    async fn managed_bucket_read_returns_exact_configuration_snapshot() {
        use crate::app::object::ManagedEncryption;
        for encryption in [ManagedEncryption::Unencrypted, ManagedEncryption::Aes256] {
            let (request, access, store, _reset) =
                crate::app::object::managed_request_fixture_with_encryption(encryption.clone()).await;
            let usecase = DefaultBucketUsecase::with_context(request.server_context().unwrap().installed_app_context());
            let identity = access.bucket();
            let mut stored = managed::get_bucket_metadata(&store, identity.storage_bucket_id().as_str())
                .await
                .unwrap()
                .as_ref()
                .clone();
            stored.policy_config_json = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
            stored.tagging_config_xml =
                b"<Tagging><TagSet><Tag><Key>purpose</Key><Value>vectors</Value></Tag></TagSet></Tagging>".to_vec();
            stored.save_with_store(store.clone()).await.unwrap();
            let guard = usecase.acquire_bucket_handle_guard(identity).await.unwrap();
            let snapshot = usecase
                .read_managed_bucket_metadata(identity, &guard)
                .await
                .expect("exact managed snapshot");
            assert_eq!(
                snapshot
                    .bucket_handle(identity.account_namespace_id(), identity.region())
                    .unwrap(),
                *identity
            );
            assert_eq!(snapshot.created, stored.created);
            assert_eq!(snapshot.policy_config_json, stored.policy_config_json);
            assert!(snapshot.policy_config.is_some());
            assert_eq!(snapshot.tagging_config_xml, stored.tagging_config_xml);
            let tags = snapshot.tagging_config.as_ref().expect("parsed tags");
            assert_eq!(tags.tag_set.len(), 1);
            assert_eq!(tags.tag_set[0].key.as_deref(), Some("purpose"));
            assert_eq!(tags.tag_set[0].value.as_deref(), Some("vectors"));
            assert_eq!(snapshot.encryption_config_xml, stored.encryption_config_xml);
            assert_eq!(snapshot.sse_config.is_some(), encryption == ManagedEncryption::Aes256);
            assert!(!guard.is_lock_lost());
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn managed_bucket_read_rejects_stale_identity_and_foreign_store_guard() {
        use crate::app::object::ManagedEncryption;
        use crate::app::storage_api::managed::BucketIncarnation;
        let (request, access, store, _reset) =
            crate::app::object::managed_request_fixture_with_encryption(ManagedEncryption::Unencrypted).await;
        let context = request.server_context().unwrap().installed_app_context().unwrap();
        let usecase = DefaultBucketUsecase::with_context(Some(context.clone()));
        let identity = access.bucket();
        let guard = usecase.acquire_bucket_handle_guard(identity).await.unwrap();
        let stale = BucketHandle::try_from_parts(
            identity.kind(),
            identity.account_namespace_id().clone(),
            identity.region().to_owned(),
            identity.public_name().clone(),
            identity.storage_bucket_id().clone(),
            BucketIncarnation::try_new(uuid::Uuid::new_v4()).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            usecase.read_managed_bucket_metadata(&stale, &guard).await,
            Err(BucketResolveError::Storage(_))
        ));
        let (_directory, _paths, other_store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        let other_context = Arc::new(AppContext::new(other_store.clone(), context.iam(), context.kms()));
        let other_usecase = DefaultBucketUsecase::with_context(Some(other_context));
        let tags = b"<Tagging><TagSet><Tag><Key>instance</Key><Value>other</Value></Tag></TagSet></Tagging>".to_vec();
        other_usecase
            .create_managed_bucket(identity.clone(), Vec::new(), tags.clone())
            .await
            .unwrap();
        assert!(matches!(
            other_usecase.read_managed_bucket_metadata(identity, &guard).await,
            Err(BucketResolveError::Storage(_))
        ));
        let other_guard = other_usecase.acquire_bucket_handle_guard(identity).await.unwrap();
        let other = other_usecase
            .read_managed_bucket_metadata(identity, &other_guard)
            .await
            .expect("own instance guard");
        assert_eq!(other.tagging_config_xml, tags);
        let original = usecase.read_managed_bucket_metadata(identity, &guard).await.unwrap();
        assert!(original.tagging_config_xml.is_empty());
        let listed = other_usecase
            .list_managed_buckets(identity.account_namespace_id(), identity.region())
            .await
            .unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(&listed[0].0, identity);
        assert_eq!(listed[0].1.tagging_config_xml, tags);
        assert!(
            managed::get_bucket_metadata(&store, identity.storage_bucket_id().as_str())
                .await
                .unwrap()
                .tagging_config_xml
                .is_empty()
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn managed_bucket_read_reuses_guard_with_waiting_bucket_delete() {
        use crate::app::object::ManagedEncryption;
        let (request, access, store, _reset) =
            crate::app::object::managed_request_fixture_with_encryption(ManagedEncryption::Unencrypted).await;
        let usecase = DefaultBucketUsecase::with_context(request.server_context().unwrap().installed_app_context());
        let identity = access.bucket();
        let guard = usecase.acquire_bucket_handle_guard(identity).await.unwrap();
        let lock_counts = || {
            crate::app::storage_api::test::bootstrap_instance_ctx()
                .lock_manager()
                .as_fast_lock_manager()
                .expect("fixture lock manager")
                .current_lock_counts()
        };
        let before = lock_counts().1;
        let bucket = identity.storage_bucket_id().as_str().to_owned();
        let writer = tokio::spawn(async move { store.delete_bucket(&bucket, &DeleteBucketOptions::default()).await });
        tokio::time::timeout(Duration::from_secs(5), async {
            while lock_counts().1 <= before {
                assert!(!writer.is_finished(), "bucket writer must reach the lock queue");
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("bucket writer queues");
        let snapshot = tokio::time::timeout(Duration::from_secs(5), usecase.read_managed_bucket_metadata(identity, &guard))
            .await
            .expect("metadata read reuses the admitted lifecycle guard")
            .expect("guarded metadata");
        assert_eq!(
            snapshot
                .bucket_handle(identity.account_namespace_id(), identity.region())
                .unwrap(),
            *identity
        );
        assert!(!writer.is_finished());
        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), writer)
            .await
            .unwrap()
            .unwrap()
            .expect("empty bucket deletion finishes");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn managed_bucket_list_returns_only_validated_vector_snapshots() {
        use crate::app::object::ManagedEncryption;
        let (request, access, store, _reset) =
            crate::app::object::managed_request_fixture_with_encryption(ManagedEncryption::Unencrypted).await;
        let usecase = DefaultBucketUsecase::with_context(request.server_context().unwrap().installed_app_context());
        let first = access.bucket();
        let public_name = BucketPublicName::try_new(format!("aaa-vector-{}", uuid::Uuid::new_v4().simple())).unwrap();
        let second = crate::table_catalog::allocate_vector_bucket_handle(
            first.account_namespace_id().clone(),
            first.region().to_owned(),
            public_name.clone(),
        )
        .unwrap();
        usecase
            .create_managed_bucket(second.clone(), Vec::new(), Vec::new())
            .await
            .unwrap();
        let general = format!("general-{}", uuid::Uuid::new_v4().simple());
        store.make_bucket(&general, &MakeBucketOptions::default()).await.unwrap();
        let legacy = seed_legacy_general_rustfs_v_bucket().await;
        let listed = usecase
            .list_managed_buckets(first.account_namespace_id(), first.region())
            .await
            .expect("managed listing");
        assert!(listed.iter().any(|(identity, _)| identity == first));
        assert!(listed.iter().any(|(identity, _)| identity == &second));
        assert!(
            listed
                .windows(2)
                .all(|pair| pair[0].0.public_name().as_str() < pair[1].0.public_name().as_str())
        );
        for (identity, snapshot) in &listed {
            assert_eq!(identity.kind(), BucketKind::Vector);
            assert_ne!(identity.storage_bucket_id().as_str(), general);
            assert_ne!(identity.storage_bucket_id().as_str(), legacy.bucket);
            snapshot.validate_bucket_handle(identity).unwrap();
            assert_eq!(snapshot.name, identity.storage_bucket_id().as_str());
        }
        assert!(matches!(
            usecase
                .list_managed_buckets(first.account_namespace_id(), "another-region")
                .await,
            Err(BucketResolveError::IdentityMismatch)
        ));
        assert!(matches!(
            DefaultBucketUsecase::without_context()
                .list_managed_buckets(first.account_namespace_id(), first.region())
                .await,
            Err(BucketResolveError::CapabilityUnavailable)
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn managed_bucket_read_and_list_reject_unreadable_metadata() {
        use crate::app::object::ManagedEncryption;
        let (request, access, store, _reset) =
            crate::app::object::managed_request_fixture_with_encryption(ManagedEncryption::Unencrypted).await;
        let usecase = DefaultBucketUsecase::with_context(request.server_context().unwrap().installed_app_context());
        let identity = access.bucket();
        let guard = usecase.acquire_bucket_handle_guard(identity).await.unwrap();
        let original = managed::get_bucket_metadata(&store, identity.storage_bucket_id().as_str())
            .await
            .unwrap();
        for config in ["policy", "policy-version", "encryption", "tags", "binding"] {
            let mut corrupt = original.as_ref().clone();
            match config {
                "policy" => corrupt.policy_config_json = b"broken policy".to_vec(),
                "policy-version" => corrupt.policy_config_json = br#"{"Version":"invalid","Statement":[]}"#.to_vec(),
                "encryption" => corrupt.encryption_config_xml = b"<broken>".to_vec(),
                "tags" => corrupt.tagging_config_xml = b"<broken>".to_vec(),
                "binding" => {
                    let mut record: serde_json::Value = serde_json::from_slice(&corrupt.bucket_identity_config_json).unwrap();
                    record["binding"]["public_name"] = serde_json::json!("another-vector-name");
                    corrupt.bucket_identity_config_json = serde_json::to_vec(&record).unwrap();
                }
                _ => unreachable!(),
            }
            corrupt
                .save_with_store(store.clone())
                .await
                .expect("persist exact corrupt bytes");
            let read = usecase.read_managed_bucket_metadata(identity, &guard).await;
            let listed = usecase
                .list_managed_buckets(identity.account_namespace_id(), identity.region())
                .await;
            let mut restored = original.as_ref().clone();
            restored.save_with_store(store.clone()).await.unwrap();
            assert!(
                matches!(read, Err(BucketResolveError::Storage(_))),
                "{config}: unreadable metadata must fail"
            );
            assert!(
                matches!(listed, Err(BucketResolveError::Storage(_) | BucketResolveError::IdentityMismatch)),
                "{config}: listing must preserve the error"
            );
        }
        usecase
            .read_managed_bucket_metadata(identity, &guard)
            .await
            .expect("restored metadata is readable");
    }
}
