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

//! Quota admin handlers for HTTP API

use crate::admin::auth::{
    AdminResourceScope, authorize_admin_envelope_with_context_and_scope, validate_admin_request,
    validate_admin_request_with_bucket,
};
use crate::admin::handlers::site_replication::site_replication_bucket_meta_hook;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    AppContext, app_context_from_envelope, current_bucket_metadata_handle, current_notification_system_for_context,
    current_object_store_handle, object_store_from_envelope,
};
use crate::admin::storage_api::bucket::metadata_sys::{self, BucketMetadataSys};
use crate::admin::storage_api::bucket::quota::checker::{
    BucketQuotaSnapshot, QuotaChecker, record_reservation_protocol_migration,
};
use crate::admin::storage_api::bucket::quota::{
    BucketQuota, QUOTA_RESERVATION_PROTOCOL_V1, QUOTA_RESERVATION_PROTOCOL_V2, QuotaError, QuotaOperation, QuotaProtocolMigration,
};
use crate::admin::storage_api::cluster::NotificationPeerErr;
use crate::admin::storage_api::contract::bucket::{BucketOperations as _, BucketOptions};
use crate::admin::storage_api::error::StorageError;
use crate::auth::{check_key_valid, get_session_token};
use crate::error::ApiError;
use crate::server::ADMIN_PREFIX;
use futures::future::BoxFuture;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_madmin::{SITE_REPL_API_VERSION, SRBucketMeta};
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::format_description::well_known::Rfc3339;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};
use url::form_urlencoded;
use uuid::Uuid;

mod receipt;

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_QUOTA: &str = "quota";
const EVENT_ADMIN_QUOTA_STATE: &str = "admin_quota_state";

fn notify_quota_metadata_reload(
    context: Option<Arc<AppContext>>,
    bucket: String,
    action: &'static str,
) -> BoxFuture<'static, QuotaMetadataReloadReport> {
    Box::pin(async move {
        let Some(notification_sys) = current_notification_system_for_context(context.as_deref()) else {
            return unavailable_quota_metadata_reload(&bucket, action, "notification_system_missing");
        };
        let reload_bucket = bucket.clone();
        run_quota_metadata_reload(bucket, action, async move {
            notification_sys.load_bucket_metadata_report(&reload_bucket).await
        })
        .await
    })
}

fn run_quota_metadata_reload(
    bucket: String,
    action: &'static str,
    reload: impl Future<Output = Result<Vec<NotificationPeerErr>, StorageError>> + Send + 'static,
) -> BoxFuture<'static, QuotaMetadataReloadReport> {
    Box::pin(async move {
        // The metadata transaction has committed and released its locks. Await
        // healthy peers, but keep the reload running if the request is cancelled.
        // Keep failure logging inside the owned task for cancelled requests too.
        let task_bucket = bucket.clone();
        match tokio::spawn(async move {
            let peers = match reload.await {
                Ok(peers) => peers,
                Err(_) => return unavailable_quota_metadata_reload(&task_bucket, action, "report_unavailable"),
            };
            let report = QuotaMetadataReloadReport::from_peer_results(peers);
            if let Some(peers) = report.unconfirmed_peers.as_ref().filter(|peers| !peers.is_empty()) {
                warn!(
                    event = EVENT_ADMIN_QUOTA_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_QUOTA,
                    state = "peer_metadata_reload_failed",
                    action,
                    bucket = %task_bucket,
                    unconfirmed_peer_count = peers.len(),
                    unconfirmed_peers = ?peers,
                    "admin quota state"
                );
            }
            report
        })
        .await
        {
            Ok(report) => report,
            Err(_) => unavailable_quota_metadata_reload(&bucket, action, "task_failed"),
        }
    })
}

fn unavailable_quota_metadata_reload(bucket: &str, action: &'static str, reason: &'static str) -> QuotaMetadataReloadReport {
    warn!(
        event = EVENT_ADMIN_QUOTA_STATE,
        component = LOG_COMPONENT_ADMIN,
        subsystem = LOG_SUBSYSTEM_QUOTA,
        state = "peer_metadata_reload_unavailable",
        action,
        bucket,
        reason,
        "admin quota state"
    );
    QuotaMetadataReloadReport {
        status: QuotaMetadataReloadStatus::Unknown,
        unconfirmed_peers: None,
    }
}

#[derive(Debug, Deserialize)]
pub struct SetBucketQuotaRequest {
    pub quota: Option<u64>,
    #[serde(default = "default_quota_type")]
    pub quota_type: String,
    /// Optional durable reservation protocol. Omitted keeps the v1 default.
    #[serde(default)]
    pub reservation_protocol: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct CompatibleBucketQuotaRequest {
    #[serde(default)]
    quota: Option<u64>,
    #[serde(default)]
    size: Option<u64>,
    #[serde(default, alias = "quotatype")]
    quota_type: Option<String>,
    #[serde(default)]
    reservation_protocol: Option<u32>,
}

#[derive(Debug, Serialize)]
struct CompatibleBucketQuotaResponse {
    quota: u64,
    size: u64,
    rate: u64,
    requests: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    quotatype: String,
}

fn default_quota_type() -> String {
    rustfs_config::QUOTA_TYPE_HARD.to_string()
}

fn is_compat_set_bucket_quota_path(path: &str) -> bool {
    path.ends_with("/v3/set-bucket-quota")
}

fn is_compat_get_bucket_quota_path(path: &str) -> bool {
    path.ends_with("/v3/get-bucket-quota")
}

fn bucket_from_params_or_query(params: &Params<'_, '_>, uri: &hyper::Uri) -> String {
    if let Some(bucket) = params.get("bucket") {
        return bucket.to_string();
    }

    if let Some(query) = uri.query() {
        for (key, value) in form_urlencoded::parse(query.as_bytes()) {
            if key == "bucket" {
                return value.into_owned();
            }
        }
    }

    String::new()
}

fn is_vector_storage_bucket(bucket: &str) -> bool {
    crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(bucket)
}

pub(super) fn quota_read_actions_for_bucket(bucket: &str) -> Vec<Action> {
    if is_vector_storage_bucket(bucket) {
        vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)]
    } else {
        vec![Action::S3Action(S3Action::GetBucketQuotaAction)]
    }
}

pub(super) fn validate_quota_bucket_name(bucket: &str) -> S3Result<()> {
    if bucket.is_empty() {
        return Err(s3_error!(InvalidRequest, "bucket name is required"));
    }
    crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict(bucket)
        .map_err(|_| s3_error!(InvalidArgument, "invalid bucket name"))
}

fn parse_set_bucket_quota_request(body: &[u8]) -> Result<SetBucketQuotaRequest, rustfs_s3_types::S3Error> {
    if body.is_empty() {
        return Ok(SetBucketQuotaRequest {
            quota: None,
            quota_type: default_quota_type(),
            reservation_protocol: None,
        });
    }

    let request: CompatibleBucketQuotaRequest =
        serde_json::from_slice(body).map_err(|e| s3_error!(InvalidRequest, "invalid JSON: {}", e))?;

    Ok(SetBucketQuotaRequest {
        quota: request
            .size
            .filter(|quota| *quota > 0)
            .or_else(|| request.quota.filter(|quota| *quota > 0)),
        quota_type: request.quota_type.unwrap_or_else(default_quota_type),
        reservation_protocol: request.reservation_protocol,
    })
}

fn compat_bucket_quota_response(quota: &BucketQuota) -> CompatibleBucketQuotaResponse {
    let size = quota.quota.unwrap_or(0);

    CompatibleBucketQuotaResponse {
        quota: size,
        size,
        rate: 0,
        requests: 0,
        quotatype: if size > 0 { "hard".to_string() } else { String::new() },
    }
}

fn map_quota_query_error(error: QuotaError, bucket: &str, operation: &str) -> S3Error {
    match error {
        QuotaError::ConfigNotFound { .. } => s3_error!(NoSuchBucket, "bucket not found: {}", bucket),
        QuotaError::UsageUnavailable { .. } => {
            s3_error!(ServiceUnavailable, "authoritative bucket usage is not available yet")
        }
        error => s3_error!(InternalError, "failed to {}: {}", operation, error),
    }
}

#[derive(Debug, Serialize)]
pub struct BucketQuotaResponse {
    pub bucket: String,
    pub quota: Option<u64>,
    /// Current usage size in bytes; `null` when no usage is available,
    /// never reported as zero.
    pub size: Option<u64>,
    pub quota_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reservation_protocol: Option<u32>,
}

#[derive(Debug, Serialize)]
struct BucketQuotaMutationResponse {
    #[serde(flatten)]
    quota: BucketQuotaResponse,
    metadata_reload: QuotaMetadataReloadReport,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum QuotaMetadataReloadStatus {
    Complete,
    Incomplete,
    Unknown,
}

/// Acknowledgements for this mutation's reload requests, not a quota revision
/// or current cluster-state guarantee. An unavailable report has a null list.
#[derive(Debug, Serialize)]
struct QuotaMetadataReloadReport {
    status: QuotaMetadataReloadStatus,
    unconfirmed_peers: Option<Vec<String>>,
}

impl QuotaMetadataReloadReport {
    fn from_peer_results(peers: Vec<NotificationPeerErr>) -> Self {
        let mut unconfirmed_peers: Vec<_> = peers
            .into_iter()
            .filter(|peer| peer.err.is_some())
            .map(|peer| peer.host)
            .collect();
        unconfirmed_peers.sort_unstable();
        Self {
            status: if unconfirmed_peers.is_empty() {
                QuotaMetadataReloadStatus::Complete
            } else {
                QuotaMetadataReloadStatus::Incomplete
            },
            unconfirmed_peers: Some(unconfirmed_peers),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct BucketQuotaStats {
    pub bucket: String,
    pub quota_limit: Option<u64>,
    /// `null` when no scanner usage is available; never reported as zero.
    pub current_usage: Option<u64>,
    pub remaining_quota: Option<u64>,
    pub usage_percentage: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct CheckQuotaRequest {
    pub operation_type: String,
    pub operation_size: u64,
}

#[derive(Debug, Serialize)]
pub struct CheckQuotaResponse {
    pub bucket: String,
    pub operation_type: String,
    pub operation_size: u64,
    pub allowed: bool,
    /// `null` when the bucket is admitted by the reservation ledger and no
    /// scanner usage is available; never reported as zero.
    pub current_usage: Option<u64>,
    pub quota_limit: Option<u64>,
    pub remaining_quota: Option<u64>,
}

/// One bucket of the reservation protocol migration report.
#[derive(Debug, Serialize)]
pub struct BucketQuotaProtocolMigrationEntry {
    pub bucket: String,
    /// `migrated`, `already_durable`, `no_quota`, `skipped` or `failed`.
    pub outcome: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reservation_protocol: Option<u32>,
    /// The skip reason or the failure message.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<String>,
}

#[derive(Debug, Default, Serialize)]
pub struct BucketQuotaProtocolMigrationReport {
    pub target_reservation_protocol: u32,
    pub migrated: usize,
    pub already_durable: usize,
    pub no_quota: usize,
    pub skipped: usize,
    pub failed: usize,
    pub buckets: Vec<BucketQuotaProtocolMigrationEntry>,
}

impl BucketQuotaProtocolMigrationReport {
    fn record(&mut self, bucket: String, outcome: &Result<QuotaProtocolMigration, QuotaError>) {
        let entry = match outcome {
            Ok(QuotaProtocolMigration::Migrated {
                reservation_protocol,
                updated_at,
            }) => {
                self.migrated += 1;
                BucketQuotaProtocolMigrationEntry {
                    bucket,
                    outcome: "migrated",
                    reservation_protocol: Some(*reservation_protocol),
                    reason: None,
                    updated_at: updated_at.format(&Rfc3339).ok(),
                }
            }
            Ok(QuotaProtocolMigration::AlreadyDurable { reservation_protocol }) => {
                self.already_durable += 1;
                BucketQuotaProtocolMigrationEntry {
                    bucket,
                    outcome: "already_durable",
                    reservation_protocol: Some(*reservation_protocol),
                    reason: None,
                    updated_at: None,
                }
            }
            Ok(QuotaProtocolMigration::NoQuota) => {
                self.no_quota += 1;
                BucketQuotaProtocolMigrationEntry {
                    bucket,
                    outcome: "no_quota",
                    reservation_protocol: None,
                    reason: None,
                    updated_at: None,
                }
            }
            Ok(QuotaProtocolMigration::Skipped { reason }) => {
                self.skipped += 1;
                BucketQuotaProtocolMigrationEntry {
                    bucket,
                    outcome: "skipped",
                    reservation_protocol: None,
                    reason: Some(reason.as_str().to_string()),
                    updated_at: None,
                }
            }
            Err(err) => {
                self.failed += 1;
                BucketQuotaProtocolMigrationEntry {
                    bucket,
                    outcome: "failed",
                    reservation_protocol: None,
                    reason: Some(err.to_string()),
                    updated_at: None,
                }
            }
        };
        self.buckets.push(entry);
    }
}

/// Quota management handlers
pub struct SetBucketQuotaHandler;
pub struct GetBucketQuotaHandler;
pub struct GetBucketQuotaV5Handler;
pub struct UpdateBucketQuotaV5Handler;
pub struct ClearBucketQuotaV5Handler;
pub struct GetBucketQuotaStatsV5Handler;
pub struct ClearBucketQuotaHandler;
pub struct GetBucketQuotaStatsHandler;
pub struct CheckBucketQuotaHandler;
pub struct MigrateBucketQuotaProtocolHandler;

fn bucket_metadata_from_context() -> Option<Arc<RwLock<BucketMetadataSys>>> {
    current_bucket_metadata_handle()
}

fn current_usage_from_context(bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move {
        let store = current_object_store_handle()?;

        crate::admin::storage_api::data_usage::load_data_usage_from_backend(store)
            .await
            .ok()?
            .buckets_usage
            .get(bucket)
            .map(|bucket_usage| bucket_usage.size)
    })
}

pub fn register_quota_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::PUT,
        format!("{}{}", ADMIN_PREFIX, "/v3/set-bucket-quota").as_str(),
        AdminOperation(&SetBucketQuotaHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/get-bucket-quota").as_str(),
        AdminOperation(&GetBucketQuotaHandler {}),
    )?;

    r.insert(
        Method::PUT,
        format!("{}{}", ADMIN_PREFIX, "/v3/quota/{bucket}").as_str(),
        AdminOperation(&SetBucketQuotaHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/quota/{bucket}").as_str(),
        AdminOperation(&GetBucketQuotaHandler {}),
    )?;

    r.insert(
        Method::DELETE,
        format!("{}{}", ADMIN_PREFIX, "/v3/quota/{bucket}").as_str(),
        AdminOperation(&ClearBucketQuotaHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/quota-stats/{bucket}").as_str(),
        AdminOperation(&GetBucketQuotaStatsHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/quota-check/{bucket}").as_str(),
        AdminOperation(&CheckBucketQuotaHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/quota-migration").as_str(),
        AdminOperation(&MigrateBucketQuotaProtocolHandler {}),
    )?;

    Ok(())
}

#[async_trait::async_trait]
impl Operation for SetBucketQuotaHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "set_bucket_quota",
            state = "requested",
            "admin quota state"
        );

        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let bucket = bucket_from_params_or_query(&params, req.uri());
        validate_quota_bucket_name(&bucket)?;

        validate_admin_request_with_bucket(
            req.headers(),
            &cred,
            owner,
            false,
            vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)],
            req.envelope(),
            &bucket,
        )
        .await?;

        let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(&bucket)
            .await
            .map_err(|e| s3_error!(InternalError, "failed to capture bucket incarnation: {}", e))?;

        let body = req
            .take_body()
            .store_all_limited(rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;

        let request = parse_set_bucket_quota_request(&body)?;

        if request.quota_type.to_uppercase() != rustfs_config::QUOTA_TYPE_HARD {
            return Err(s3_error!(InvalidArgument, "{}", rustfs_config::QUOTA_INVALID_TYPE_ERROR_MSG));
        }

        if is_vector_storage_bucket(&bucket)
            && request.quota.is_some()
            && request.reservation_protocol != Some(QUOTA_RESERVATION_PROTOCOL_V2)
        {
            return Err(s3_error!(InvalidArgument, "vector storage buckets require quota reservation protocol 2"));
        }

        let metadata_sys_lock = bucket_metadata_from_context()
            .ok_or_else(|| s3_error!(InternalError, "{}", rustfs_config::QUOTA_METADATA_SYSTEM_ERROR_MSG))?;
        let mut quota_checker = QuotaChecker::new(metadata_sys_lock);
        if request
            .reservation_protocol
            .is_some_and(|protocol| !matches!(protocol, QUOTA_RESERVATION_PROTOCOL_V1 | QUOTA_RESERVATION_PROTOCOL_V2))
        {
            return Err(s3_error!(InvalidArgument, "unsupported quota reservation protocol"));
        }
        let (updated_at, quota) = match request.quota {
            Some(limit) => {
                let fleet_proof = crate::admin::storage_api::acquire_or_probe_cross_pool_fence_fleet_proof()
                    .await
                    .ok_or_else(|| {
                        s3_error!(ServiceUnavailable, "durable quota capability is not confirmed across the cluster")
                    })?;
                let default_protocol = if rustfs_utils::get_env_bool("RUSTFS_QUOTA_V2", false) {
                    QUOTA_RESERVATION_PROTOCOL_V2
                } else {
                    QUOTA_RESERVATION_PROTOCOL_V1
                };
                quota_checker
                    .set_quota_limit_if_incarnation(
                        &bucket,
                        limit,
                        request.reservation_protocol,
                        default_protocol,
                        expected_incarnation_id,
                        &fleet_proof,
                    )
                    .await
            }
            None => {
                let quota = BucketQuota::new(None);
                quota_checker
                    .set_quota_config_if_incarnation(&bucket, quota.clone(), expected_incarnation_id)
                    .await
                    .map(|updated_at| (updated_at, quota))
            }
        }
        .map_err(ApiError::from)?;

        let metadata_reload =
            notify_quota_metadata_reload(app_context_from_envelope(req.envelope()), bucket.clone(), "set_bucket_quota").await;

        replicate_quota_config(&bucket, &quota, updated_at, "set_bucket_quota").await?;

        // Get real-time usage from data usage system
        let current_usage = current_usage_from_context(&bucket).await;

        let json = if is_compat_set_bucket_quota_path(req.uri().path()) {
            String::new()
        } else {
            let response = BucketQuotaMutationResponse {
                quota: BucketQuotaResponse {
                    bucket,
                    quota: quota.quota,
                    size: current_usage,
                    quota_type: rustfs_config::QUOTA_TYPE_HARD.to_string(),
                    reservation_protocol: quota.reservation_protocol,
                },
                metadata_reload,
            };

            serde_json::to_string(&response).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?
        };

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json)))
    }
}

async fn replicate_quota_config(
    bucket: &str,
    quota: &BucketQuota,
    updated_at: time::OffsetDateTime,
    action: &'static str,
) -> S3Result<()> {
    if !is_vector_storage_bucket(bucket)
        && let Err(err) = site_replication_bucket_meta_hook(SRBucketMeta {
            bucket: bucket.to_owned(),
            r#type: "quota-config".to_string(),
            quota: Some(
                serde_json::to_value(quota).map_err(|e| s3_error!(InternalError, "failed to encode quota payload: {}", e))?,
            ),
            updated_at: Some(updated_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
    {
        warn!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action,
            bucket = %bucket,
            state = "site_replication_hook_failed",
            error = ?err,
            "admin quota state"
        );
    }
    Ok(())
}

#[async_trait::async_trait]
impl Operation for GetBucketQuotaHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "get_bucket_quota",
            state = "requested",
            "admin quota state"
        );

        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let bucket = bucket_from_params_or_query(&params, req.uri());
        validate_quota_bucket_name(&bucket)?;
        validate_admin_request_with_bucket(
            req.headers(),
            &cred,
            owner,
            false,
            quota_read_actions_for_bucket(&bucket),
            req.envelope(),
            &bucket,
        )
        .await?;

        let metadata_sys_lock = bucket_metadata_from_context()
            .ok_or_else(|| s3_error!(InternalError, "bucket metadata system is not initialized"))?;

        let quota_checker = QuotaChecker::new(metadata_sys_lock.clone());

        if is_compat_get_bucket_quota_path(req.uri().path()) {
            if !quota_checker.bucket_exists(&bucket).await {
                return Err(s3_error!(NoSuchBucket, "bucket not found: {}", bucket));
            }
            let quota = quota_checker
                .get_quota_config(&bucket)
                .await
                .map_err(|e| s3_error!(InternalError, "failed to get quota: {}", e))?;
            let json = serde_json::to_string(&compat_bucket_quota_response(&quota))
                .map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;
            return Ok(AdminResponse::new(StatusCode::OK, Body::from(json)));
        }

        let (quota, mut current_usage) = quota_checker
            .get_quota_stats(&bucket)
            .await
            .map_err(|error| map_quota_query_error(error, &bucket, "get quota"))?;

        if current_usage.is_none() {
            current_usage = quota_checker.get_durable_accounted_usage(&bucket).await;
        }

        let response = BucketQuotaResponse {
            bucket,
            quota: quota.quota,
            size: current_usage,
            quota_type: rustfs_config::QUOTA_TYPE_HARD.to_string(),
            reservation_protocol: quota.reservation_protocol,
        };

        let json =
            serde_json::to_string(&response).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QuotaView {
    Full,
    Config,
    Stats,
}

impl QuotaView {
    fn parse(query: Option<&str>) -> S3Result<Self> {
        let Some(query) = query.filter(|query| !query.is_empty()) else {
            return Ok(Self::Full);
        };
        if !query.contains('&')
            && let Some((key, value)) = form_urlencoded::parse(query.as_bytes()).next()
            && key == "view"
        {
            match value.as_ref() {
                "FULL" => return Ok(Self::Full),
                "CONFIG" => return Ok(Self::Config),
                _ => {}
            }
        }
        Err(s3_error!(InvalidArgument, "expected a single FULL or CONFIG quota view"))
    }

    fn actions(self, bucket: &str) -> Vec<Action> {
        match self {
            Self::Full | Self::Stats => quota_read_actions_for_bucket(bucket),
            Self::Config => vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)],
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct BucketQuotaV5 {
    name: String,
    pub(super) etag: String,
    mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    reservation_protocol: Option<u32>,
    #[serde(flatten)]
    usage: QuotaUsageV5,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BucketQuotaStatsV5 {
    name: String,
    #[serde(flatten)]
    usage: QuotaUsageV5,
    #[serde(skip_serializing_if = "Option::is_none")]
    reserved_bytes: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct QuotaUsageV5 {
    #[serde(skip_serializing_if = "Option::is_none")]
    limit_bytes: Option<String>,
    usage_state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    used_bytes: Option<String>,
}

impl QuotaUsageV5 {
    fn from_snapshot(snapshot: &BucketQuotaSnapshot) -> S3Result<Self> {
        let limit = snapshot.config.get_quota_limit();
        if snapshot.config.has_unsupported_reservation_protocol() || limit == Some(0) {
            return Err(s3_error!(ServiceUnavailable, "unsupported bucket quota configuration"));
        }
        Ok(Self {
            limit_bytes: limit.map(|bytes| bytes.to_string()),
            usage_state: if snapshot.used_bytes.is_some() {
                "MEASURED"
            } else {
                "UNKNOWN"
            },
            used_bytes: snapshot.used_bytes.map(|bytes| bytes.to_string()),
        })
    }
}

impl BucketQuotaStatsV5 {
    fn from_snapshot(bucket: &str, snapshot: BucketQuotaSnapshot) -> S3Result<Self> {
        Ok(Self {
            name: format!("buckets/{bucket}/quotaStats"),
            usage: QuotaUsageV5::from_snapshot(&snapshot)?,
            reserved_bytes: snapshot.reserved_bytes.map(|bytes| bytes.to_string()),
        })
    }
}

impl BucketQuotaV5 {
    pub(super) fn from_snapshot(bucket: &str, snapshot: &BucketQuotaSnapshot) -> S3Result<Self> {
        let usage = QuotaUsageV5::from_snapshot(snapshot)?;
        let limit = snapshot.config.get_quota_limit();
        let name = format!("buckets/{bucket}/quota");
        // Only configuration changes invalidate the etag. The incarnation
        // prevents an old form from matching a replacement bucket.
        let mut hash = Sha256::new();
        hash.update(name.as_bytes());
        hash.update(snapshot.bucket_incarnation.as_bytes());
        hash.update(snapshot.quota_revision.unix_timestamp_nanos().to_be_bytes());
        hash.update(limit.unwrap_or_default().to_be_bytes());
        hash.update(snapshot.config.reservation_protocol.unwrap_or_default().to_be_bytes());
        Ok(Self {
            name,
            etag: format!("\"{}\"", faster_hex::hex_string(&hash.finalize())),
            mode: if limit.is_some() { "HARD" } else { "UNLIMITED" },
            reservation_protocol: snapshot.config.reservation_protocol,
            usage,
        })
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketQuotaV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let view = QuotaView::parse(req.uri().query())?;
        read_quota_v5(req, params, view).await
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketQuotaStatsV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument, "quotaStats takes no query parameters"));
        }
        read_quota_v5(req, params, QuotaView::Stats).await
    }
}

async fn read_quota_v5(req: AdminRequest, params: Params<'_, '_>, view: QuotaView) -> S3Result<AdminResponse> {
    let bucket = params
        .get("bucket")
        .ok_or_else(|| s3_error!(InvalidArgument, "bucket is required"))?;
    validate_quota_bucket_name(bucket)?;
    authorize_admin_envelope_with_context_and_scope(req.envelope(), view.actions(bucket), AdminResourceScope::bucket(bucket))
        .await?;
    let store =
        object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable, "object store unavailable"))?;
    let snapshot = match view {
        QuotaView::Stats => BucketQuotaSnapshot::read_stats(store, bucket).await,
        QuotaView::Full | QuotaView::Config => BucketQuotaSnapshot::read(store, bucket, view == QuotaView::Full).await,
    }
    .map_err(quota_read_error_v5)?;
    let json = match view {
        QuotaView::Stats => serde_json::to_vec(&BucketQuotaStatsV5::from_snapshot(bucket, snapshot)?),
        QuotaView::Full | QuotaView::Config => serde_json::to_vec(&BucketQuotaV5::from_snapshot(bucket, &snapshot)?),
    }
    .map_err(|_| s3_error!(InternalError, "failed to serialize bucket quota"))?;
    Ok(AdminResponse::new(StatusCode::OK, Body::from(json)))
}

pub(super) fn quota_read_error_v5(error: StorageError) -> S3Error {
    match error {
        StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket, "bucket not found"),
        _ => s3_error!(ServiceUnavailable, "bucket quota unavailable"),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateQuotaV5Request {
    name: String,
    etag: String,
    limit_bytes: String,
    #[serde(default, deserialize_with = "deserialize_quota_protocol")]
    reservation_protocol: Option<u32>,
}

fn deserialize_quota_protocol<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<u32>, D::Error> {
    u32::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ClearQuotaV5Request {
    etag: String,
    #[serde(default, deserialize_with = "deserialize_request_id")]
    request_id: Option<String>,
}

fn deserialize_request_id<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateQuotaQuery {
    update_mask: String,
    request_id: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct QuotaMutationV5 {
    #[serde(flatten)]
    quota: BucketQuotaV5,
    reload_state: &'static str,
}

fn quota_update_mask(query: Option<&str>) -> S3Result<(bool, Option<Uuid>)> {
    let query: UpdateQuotaQuery = super::pagination_v5::parse_query(query)?;
    let protocol = match query.update_mask.as_str() {
        "limitBytes" => false,
        "limitBytes,reservationProtocol" | "reservationProtocol,limitBytes" => true,
        _ => return Err(s3_error!(InvalidArgument, "invalid quota update mask")),
    };
    Ok((protocol, super::upload_v5::request_id(query.request_id.as_deref())?))
}

impl UpdateQuotaV5Request {
    fn parse_limit(&self, bucket: &str, protocol_selected: bool) -> S3Result<u64> {
        if self.name != format!("buckets/{bucket}/quota")
            || self.reservation_protocol.is_some() != protocol_selected
            || self
                .reservation_protocol
                .is_some_and(|protocol| !matches!(protocol, QUOTA_RESERVATION_PROTOCOL_V1 | QUOTA_RESERVATION_PROTOCOL_V2))
            || (is_vector_storage_bucket(bucket) && self.reservation_protocol != Some(QUOTA_RESERVATION_PROTOCOL_V2))
        {
            return Err(s3_error!(InvalidArgument, "invalid bucket quota update"));
        }
        positive_quota_limit(&self.limit_bytes)
    }
}

pub(super) fn positive_quota_limit(limit: &str) -> S3Result<u64> {
    limit
        .parse::<u64>()
        .ok()
        .filter(|_| !limit.starts_with('0') && limit.bytes().all(|byte| byte.is_ascii_digit()))
        .ok_or_else(|| s3_error!(InvalidArgument, "quota limit must be a positive decimal byte count"))
}

#[async_trait::async_trait]
impl Operation for UpdateBucketQuotaV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params
            .get("bucket")
            .ok_or_else(|| s3_error!(InvalidArgument, "bucket is required"))?;
        let caller = authorize_quota_write(&req, bucket).await?;
        let (protocol_selected, request_id) = quota_update_mask(req.uri().query())?;
        let body: UpdateQuotaV5Request = super::admin_v5::read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        let limit = body.parse_limit(bucket, protocol_selected)?;
        mutate_quota_v5(
            req,
            bucket,
            body.etag,
            Some((limit, body.reservation_protocol)),
            request_id.map(|id| (id, caller)),
        )
        .await
    }
}

#[async_trait::async_trait]
impl Operation for ClearBucketQuotaV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params
            .get("bucket")
            .ok_or_else(|| s3_error!(InvalidArgument, "bucket is required"))?;
        let caller = authorize_quota_write(&req, bucket).await?;
        let body: ClearQuotaV5Request = super::admin_v5::read_json_body(&mut req).await?;
        let request_id = super::upload_v5::request_id(body.request_id.as_deref())?;
        mutate_quota_v5(req, bucket, body.etag, None, request_id.map(|id| (id, caller))).await
    }
}

async fn authorize_quota_write(req: &AdminRequest, bucket: &str) -> S3Result<[u8; 32]> {
    validate_quota_bucket_name(bucket)?;
    let actor = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        QuotaView::Config.actions(bucket),
        AdminResourceScope::bucket(bucket),
    )
    .await?;
    Ok(super::operation_claims_v5::credential_digest(&actor))
}

fn quota_etag_mismatch() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("EtagMismatch".into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

async fn mutate_quota_v5(
    req: AdminRequest,
    bucket: &str,
    etag: String,
    update: Option<(u64, Option<u32>)>,
    request_id: Option<(Uuid, [u8; 32])>,
) -> S3Result<AdminResponse> {
    if !etag
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .is_some_and(|s| !s.is_empty() && !s.contains('"'))
    {
        return Err(s3_error!(InvalidArgument, "a quota etag is required"));
    }
    let store =
        object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable, "object store unavailable"))?;
    let Some((id, caller)) = request_id else {
        return commit_quota_v5(&req, store, bucket, &etag, update, None).await;
    };
    let key = receipt::Key::new(&caller, store.id, id, update.is_some())?;
    let bucket = bucket.to_owned();
    // Serialize attempts for one caller and request before taking the bucket
    // lifecycle and metadata locks. The original etag still fences other writers.
    crate::storage::storage_api::with_config_object_write_lock(store.clone(), key.attempt_path(), move |guard| async move {
        if authorize_quota_write(&req, &bucket).await? != caller {
            return Err(s3_error!(AccessDenied));
        }
        commit_quota_v5(&req, store, &bucket, &etag, update, Some((key, &guard))).await
    })
    .await
    .map_err(|_| s3_error!(ServiceUnavailable))?
}

async fn commit_quota_v5(
    req: &AdminRequest,
    store: Arc<crate::storage::storage_api::ECStore>,
    bucket: &str,
    etag: &str,
    update: Option<(u64, Option<u32>)>,
    attempt: Option<(receipt::Key, &crate::storage::storage_api::ecstore_object::WriteCommitGuard)>,
) -> S3Result<AdminResponse> {
    let mut snapshot = BucketQuotaSnapshot::read(store.clone(), bucket, false)
        .await
        .map_err(quota_read_error_v5)?;
    let current = BucketQuotaV5::from_snapshot(bucket, &snapshot)?.etag == etag;
    let mut claim = if let Some((key, guard)) = attempt {
        let claim = receipt::Claim::lookup(&store, key, bucket, snapshot.bucket_incarnation, etag, update).await?;
        if let Some(saved) = claim.saved() {
            return saved.respond(req, bucket, snapshot.bucket_incarnation).await;
        }
        if !current
            && claim.admitted()
            && snapshot
                .matches_receipt(&store, bucket, claim.marker())
                .await
                .map_err(quota_read_error_v5)?
        {
            // A crash after the metadata save cannot establish which peers
            // acknowledged it. Never send the original mutation a second time.
            let saved = receipt::Saved::new(&snapshot, QuotaMetadataReloadStatus::Unknown);
            claim.finish(&store, &saved, guard).await?;
            return saved.respond(req, bucket, snapshot.bucket_incarnation).await;
        }
        Some((claim, guard))
    } else {
        None
    };
    if !current {
        return Err(quota_etag_mismatch());
    }

    let (quota, action) = if let Some((limit, requested_protocol)) = update {
        let previous_protocol = snapshot.config.reservation_protocol;
        if previous_protocol == Some(QUOTA_RESERVATION_PROTOCOL_V2) && requested_protocol == Some(QUOTA_RESERVATION_PROTOCOL_V1) {
            return Err(s3_error!(InvalidArgument, "quota reservation protocol cannot be downgraded"));
        }
        let quota = match requested_protocol.or(previous_protocol) {
            Some(QUOTA_RESERVATION_PROTOCOL_V2) => BucketQuota::new_sharded(limit),
            None if rustfs_utils::get_env_bool("RUSTFS_QUOTA_V2", false) => BucketQuota::new_sharded(limit),
            _ => BucketQuota::new(Some(limit)),
        };
        (quota, "update_bucket_quota")
    } else {
        let mut quota = BucketQuota::new(None);
        quota.reservation_protocol = snapshot.config.reservation_protocol;
        (quota, "clear_bucket_quota")
    };

    let updated_at = match &mut claim {
        Some((claim, guard)) => {
            claim.admit(&store, guard).await?;
            snapshot
                .replace_with_receipt(&store, bucket, &quota, claim.marker(), guard)
                .await
        }
        None => snapshot.replace_if_current(&store, bucket, &quota).await,
    }
    .map_err(|error| match error {
        StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => quota_etag_mismatch(),
        _ => s3_error!(ServiceUnavailable, "bucket quota could not be confirmed"),
    })?;

    let reload = notify_quota_metadata_reload(app_context_from_envelope(req.envelope()), bucket.to_owned(), action).await;
    replicate_quota_config(bucket, &quota, updated_at, action).await?;
    snapshot.config = quota;
    snapshot.quota_revision = updated_at;
    if authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        QuotaView::Full.actions(bucket),
        AdminResourceScope::bucket(bucket),
    )
    .await
    .is_ok()
        && let Ok(observation) = BucketQuotaSnapshot::read(store.clone(), bucket, true).await
        && observation.bucket_incarnation == snapshot.bucket_incarnation
        && observation.quota_revision == updated_at
        && observation.config == snapshot.config
    {
        snapshot.used_bytes = observation.used_bytes;
    }

    if let Some((claim, guard)) = claim {
        claim
            .finish(&store, &receipt::Saved::new(&snapshot, reload.status), guard)
            .await?;
    }
    quota_response(bucket, &snapshot, reload.status)
}

fn quota_response(bucket: &str, snapshot: &BucketQuotaSnapshot, reload: QuotaMetadataReloadStatus) -> S3Result<AdminResponse> {
    let response = QuotaMutationV5 {
        quota: BucketQuotaV5::from_snapshot(bucket, snapshot)?,
        reload_state: match reload {
            QuotaMetadataReloadStatus::Complete => "COMPLETE",
            QuotaMetadataReloadStatus::Incomplete => "INCOMPLETE",
            QuotaMetadataReloadStatus::Unknown => "UNKNOWN",
        },
    };
    let json = serde_json::to_vec(&response).map_err(|_| s3_error!(InternalError, "failed to serialize bucket quota"))?;
    Ok(AdminResponse::new(StatusCode::OK, Body::from(json)))
}

#[async_trait::async_trait]
impl Operation for ClearBucketQuotaHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "clear_bucket_quota",
            state = "requested",
            "admin quota state"
        );

        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let bucket = params.get("bucket").unwrap_or("").to_string();
        validate_quota_bucket_name(&bucket)?;

        validate_admin_request_with_bucket(
            req.headers(),
            &cred,
            owner,
            false,
            vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)],
            req.envelope(),
            &bucket,
        )
        .await?;

        let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(&bucket)
            .await
            .map_err(|e| s3_error!(InternalError, "failed to capture bucket incarnation: {}", e))?;

        info!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "clear_bucket_quota",
            bucket = %bucket,
            state = "clearing",
            "admin quota state"
        );

        let metadata_sys_lock = bucket_metadata_from_context()
            .ok_or_else(|| s3_error!(InternalError, "bucket metadata system is not initialized"))?;

        let mut quota_checker = QuotaChecker::new(metadata_sys_lock.clone());

        // Clear quota (set to None)
        let quota = BucketQuota::new(None);
        let updated_at = quota_checker
            .set_quota_config_if_incarnation(&bucket, quota.clone(), expected_incarnation_id)
            .await
            .map_err(|e| s3_error!(InternalError, "failed to clear quota: {}", e))?;

        let metadata_reload =
            notify_quota_metadata_reload(app_context_from_envelope(req.envelope()), bucket.clone(), "clear_bucket_quota").await;

        replicate_quota_config(&bucket, &quota, updated_at, "clear_bucket_quota").await?;

        info!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "clear_bucket_quota",
            bucket = %bucket,
            state = "cleared",
            "admin quota state"
        );

        // Get real-time usage from data usage system
        let current_usage = current_usage_from_context(&bucket).await;

        let response = BucketQuotaMutationResponse {
            quota: BucketQuotaResponse {
                bucket,
                quota: None,
                size: current_usage,
                quota_type: rustfs_config::QUOTA_TYPE_HARD.to_string(),
                reservation_protocol: None,
            },
            metadata_reload,
        };

        let json =
            serde_json::to_string(&response).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json)))
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketQuotaStatsHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "get_bucket_quota_stats",
            state = "requested",
            "admin quota state"
        );

        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let bucket = params.get("bucket").unwrap_or("").to_string();
        validate_quota_bucket_name(&bucket)?;

        validate_admin_request_with_bucket(
            req.headers(),
            &cred,
            owner,
            false,
            quota_read_actions_for_bucket(&bucket),
            req.envelope(),
            &bucket,
        )
        .await?;

        let metadata_sys_lock = bucket_metadata_from_context()
            .ok_or_else(|| s3_error!(InternalError, "bucket metadata system is not initialized"))?;

        let quota_checker = QuotaChecker::new(metadata_sys_lock.clone());

        let (quota, mut current_usage) = quota_checker
            .get_quota_stats(&bucket)
            .await
            .map_err(|error| map_quota_query_error(error, &bucket, "get quota stats"))?;

        if current_usage.is_none() {
            current_usage = quota_checker.get_durable_accounted_usage(&bucket).await;
        }

        let usage_percentage = match (quota.quota, current_usage) {
            (Some(limit), Some(current_usage)) if limit > 0 => Some((current_usage as f64 / limit as f64) * 100.0),
            _ => None,
        };

        let remaining_quota = current_usage.and_then(|current_usage| quota.get_remaining_quota(current_usage));

        let response = BucketQuotaStats {
            bucket,
            quota_limit: quota.quota,
            current_usage,
            remaining_quota,
            usage_percentage,
        };

        let json =
            serde_json::to_string(&response).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json)))
    }
}

#[async_trait::async_trait]
impl Operation for CheckBucketQuotaHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "check_bucket_quota",
            state = "requested",
            "admin quota state"
        );

        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        let bucket = params.get("bucket").unwrap_or("").to_string();
        validate_quota_bucket_name(&bucket)?;

        validate_admin_request_with_bucket(
            req.headers(),
            &cred,
            owner,
            false,
            quota_read_actions_for_bucket(&bucket),
            req.envelope(),
            &bucket,
        )
        .await?;

        let body = req
            .take_body()
            .store_all_limited(rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;

        let request: CheckQuotaRequest = if body.is_empty() {
            return Err(s3_error!(InvalidRequest, "request body cannot be empty"));
        } else {
            serde_json::from_slice(&body).map_err(|e| s3_error!(InvalidRequest, "invalid JSON: {}", e))?
        };

        debug!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "check_bucket_quota",
            bucket = %bucket,
            operation = %request.operation_type,
            operation_size = request.operation_size,
            state = "checking",
            "admin quota state"
        );

        let metadata_sys_lock = bucket_metadata_from_context()
            .ok_or_else(|| s3_error!(InternalError, "bucket metadata system is not initialized"))?;

        let quota_checker = QuotaChecker::new(metadata_sys_lock.clone());

        let operation: QuotaOperation = match request.operation_type.to_uppercase().as_str() {
            "PUT" | "PUTOBJECT" => QuotaOperation::PutObject,
            "POST" | "POSTOBJECT" => QuotaOperation::PostObject,
            "COPY" | "COPYOBJECT" => QuotaOperation::CopyObject,
            "DELETE" | "DELETEOBJECT" => QuotaOperation::DeleteObject,
            _ => QuotaOperation::PutObject, // Default to PUT operation
        };

        let result = quota_checker
            .check_quota_with_usage_reporting(&bucket, operation, request.operation_size, true)
            .await
            .map_err(|error| map_quota_query_error(error, &bucket, "check quota"))?;

        let response = CheckQuotaResponse {
            bucket,
            operation_type: request.operation_type,
            operation_size: request.operation_size,
            allowed: result.allowed,
            current_usage: result.current_usage,
            quota_limit: result.quota_limit,
            remaining_quota: result.remaining,
        };

        let json =
            serde_json::to_string(&response).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json)))
    }
}

/// `POST /rustfs/admin/v3/quota-migration`: re-save every quota that predates
/// the reservation protocols under the sharded durable protocol and report
/// each bucket (rustfs/backlog#2904). The limit and type are unchanged; a
/// bucket that fails is reported, not retried, and never stops the sweep.
#[async_trait::async_trait]
impl Operation for MigrateBucketQuotaProtocolHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "migrate_bucket_quota_protocol",
            state = "requested",
            "admin quota state"
        );

        let Some(cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };

        let (cred, owner) =
            check_key_valid(get_session_token(req.uri(), req.headers()).unwrap_or_default(), cred.access_key()).await?;

        // Protocol migration iterates every bucket in the cluster, so it requires
        // unscoped `admin:SetBucketQuota` authority rather than a single bucket.
        validate_admin_request(
            req.headers(),
            &cred,
            owner,
            false,
            vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)],
            req.envelope(),
        )
        .await?;

        let store = current_object_store_handle().ok_or_else(|| s3_error!(InternalError, "object store is not initialized"))?;
        let metadata_sys_lock = bucket_metadata_from_context()
            .ok_or_else(|| s3_error!(InternalError, "{}", rustfs_config::QUOTA_METADATA_SYSTEM_ERROR_MSG))?;
        let buckets = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;

        let quota_checker = QuotaChecker::new(metadata_sys_lock);
        let mut report = BucketQuotaProtocolMigrationReport {
            target_reservation_protocol: QUOTA_RESERVATION_PROTOCOL_V2,
            ..Default::default()
        };
        for bucket in buckets {
            if is_vector_storage_bucket(&bucket.name) {
                continue;
            }
            let outcome = quota_checker.migrate_reservation_protocol(&bucket.name).await;
            record_reservation_protocol_migration(&bucket.name, "admin", &outcome);
            report.record(bucket.name, &outcome);
        }

        info!(
            event = EVENT_ADMIN_QUOTA_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            action = "migrate_bucket_quota_protocol",
            state = "completed",
            migrated = report.migrated,
            already_durable = report.already_durable,
            no_quota = report.no_quota,
            skipped = report.skipped,
            failed = report.failed,
            "admin quota state"
        );

        let json = serde_json::to_string(&report).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;

        Ok(AdminResponse::new(StatusCode::OK, Body::from(json)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_request_ids_must_be_canonical_when_present() {
        let id = Uuid::new_v4();
        assert_eq!(quota_update_mask(Some("updateMask=limitBytes")).unwrap(), (false, None));
        let query = format!("requestId={id}&updateMask=reservationProtocol%2ClimitBytes");
        assert_eq!(quota_update_mask(Some(&query)).unwrap(), (true, Some(id)));
        // The gateway signer rejects duplicate keys before the request reaches the handler.
        let repeated = format!("updateMask=limitBytes&requestId={id}&requestId={id}");
        assert!(quota_update_mask(Some(&repeated)).is_err());
        for body in [
            r#"{"etag":"q","requestId":null}"#,
            r#"{"etag":"q","requestId":1}"#,
            r#"{"etag":"q","requestId":"a","requestId":"b"}"#,
        ] {
            assert!(serde_json::from_str::<ClearQuotaV5Request>(body).is_err());
        }
        assert!(
            serde_json::from_str::<ClearQuotaV5Request>(r#"{"etag":"q"}"#)
                .unwrap()
                .request_id
                .is_none()
        );
    }

    proptest::proptest! {
        #[test]
        fn quota_request_id_has_the_same_rules_for_patch_and_clear(value in ".{0,128}") {
            let query = form_urlencoded::Serializer::new(String::new())
                .append_pair("requestId", &value)
                .append_pair("updateMask", "limitBytes")
                .finish();
            let clear: ClearQuotaV5Request = serde_json::from_value(serde_json::json!({"etag":"q", "requestId":value})).unwrap();
            let id = super::super::upload_v5::request_id(clear.request_id.as_deref());
            proptest::prop_assert_eq!(quota_update_mask(Some(&query)).ok().map(|(_, id)| id), id.ok());
        }

        #[test]
        fn quota_update_mask_rejects_extra_parameters(value in ".{0,64}") {
            for mask in ["limitBytes", "limitBytes,reservationProtocol"] {
                let query = form_urlencoded::Serializer::new(String::new())
                    .append_pair("updateMask", mask)
                    .append_pair("extra", &value)
                    .finish();
                proptest::prop_assert!(quota_update_mask(Some(&query)).is_err());
            }
        }

        #[test]
        fn quota_update_limits_preserve_positive_u64_values(limit in 1..=u64::MAX) {
            let mut request = UpdateQuotaV5Request {
                name: "buckets/photos/quota".to_string(),
                etag: "\"quota-etag\"".to_string(),
                limit_bytes: limit.to_string(),
                reservation_protocol: None,
            };
            proptest::prop_assert_eq!(request.parse_limit("photos", false).expect("positive quota limit"), limit);
            request.limit_bytes.insert(0, '0');
            proptest::prop_assert!(request.parse_limit("photos", false).is_err());
            request.limit_bytes = (u128::from(u64::MAX) + u128::from(limit)).to_string();
            proptest::prop_assert!(request.parse_limit("photos", false).is_err());
        }
    }

    #[test]
    fn vector_quota_update_requires_masked_protocol_two() {
        let bucket = "rustfs-v-0123456789abcdef0123456789abcdef";
        let mut request = UpdateQuotaV5Request {
            name: format!("buckets/{bucket}/quota"),
            etag: "\"vector-etag\"".to_string(),
            limit_bytes: "9007199254740993".to_string(),
            reservation_protocol: None,
        };
        assert!(request.parse_limit(bucket, false).is_err());
        request.reservation_protocol = Some(QUOTA_RESERVATION_PROTOCOL_V1);
        assert!(request.parse_limit(bucket, true).is_err());
        request.reservation_protocol = Some(QUOTA_RESERVATION_PROTOCOL_V2);
        assert!(request.parse_limit(bucket, false).is_err());
        assert_eq!(request.parse_limit(bucket, true).expect("explicit v2"), 9_007_199_254_740_993);
    }

    #[test]
    fn quota_v5_views_require_separate_permissions_and_a_single_value() {
        let reader = vec![Action::S3Action(S3Action::GetBucketQuotaAction)];
        let writer = vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)];
        let vector = "rustfs-v-0123456789abcdef0123456789abcdef0123456789abcdef";
        assert_eq!(QuotaView::Stats.actions("photos"), reader);
        assert_eq!(QuotaView::Stats.actions(vector), writer);
        for query in [None, Some("view=FULL"), Some("view=%46ULL")] {
            let full = QuotaView::parse(query).expect("full view");
            assert_eq!(full.actions("photos"), reader);
            assert_eq!(full.actions(vector), writer);
        }
        let config = QuotaView::parse(Some("view=CONFIG")).expect("configuration view");
        assert_eq!(config.actions("photos"), writer);
        assert_eq!(config.actions(vector), writer);
        for query in [
            "view",
            "view=",
            "view=full",
            "view=STATS",
            "view=CONFIG&view=FULL",
            "bucket=photos",
            "view=%2546ULL",
            "view=%ff",
        ] {
            assert!(QuotaView::parse(Some(query)).is_err(), "{query}");
        }
    }

    proptest::proptest! {
        #[test]
        fn quota_v5_query_never_accepts_extra_parameters(extra in ".{0,128}") {
            for view in ["FULL", "CONFIG"] {
                for query in [format!("view={view}&{extra}"), format!("{extra}&view={view}")] {
                    proptest::prop_assert!(QuotaView::parse(Some(&query)).is_err());
                }
            }
        }
    }

    #[test]
    fn quota_stats_v5_reports_reservations_independently_of_measurement() {
        for used_bytes in [None, Some(0), Some(9_007_199_254_740_993)] {
            let snapshot = BucketQuotaSnapshot {
                config: BucketQuota::new_sharded(u64::MAX),
                bucket_incarnation: uuid::Uuid::new_v4(),
                quota_revision: time::OffsetDateTime::UNIX_EPOCH,
                used_bytes,
                reserved_bytes: Some(9_007_199_254_740_993),
            };
            let stats = BucketQuotaStatsV5::from_snapshot("photos", snapshot).expect("quota stats");
            let value = serde_json::to_value(stats).expect("serialize stats");
            assert_eq!(value["name"], "buckets/photos/quotaStats");
            assert_eq!(value["limitBytes"], u64::MAX.to_string());
            assert_eq!(value["reservedBytes"], "9007199254740993");
            assert_eq!(value["usageState"], if used_bytes.is_some() { "MEASURED" } else { "UNKNOWN" });
            assert_eq!(
                value.get("usedBytes").and_then(serde_json::Value::as_str),
                used_bytes.map(|b| b.to_string()).as_deref()
            );
            assert!(value.get("sampleTime").is_none() && value.get("etag").is_none());
        }
    }

    #[test]
    fn golden_v5_bucket_quota_unmeasured() {
        let snapshot = BucketQuotaSnapshot {
            config: BucketQuota::new_sharded(1_610_612_736),
            bucket_incarnation: uuid::Uuid::from_u128(1),
            quota_revision: time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1),
            used_bytes: None,
            reserved_bytes: None,
        };
        let quota = BucketQuotaV5::from_snapshot("analytics-lake", &snapshot).expect("unmeasured quota");
        super::super::assert_v5_golden("bucket_quota_unmeasured.json", &quota);
    }

    #[test]
    fn quota_v5_preserves_exact_byte_counts_and_versions_only_the_configuration() {
        let incarnation = uuid::Uuid::new_v4();
        let revision = time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1);
        let read = |bucket_incarnation, quota_revision, config, used_bytes| {
            let snapshot = BucketQuotaSnapshot {
                config,
                bucket_incarnation,
                quota_revision,
                used_bytes,
                reserved_bytes: None,
            };
            BucketQuotaV5::from_snapshot("photos", &snapshot).map(|quota| serde_json::to_value(quota).expect("serialize quota"))
        };
        let quota = BucketQuota::new_sharded(u64::MAX);
        let unknown = read(incarnation, revision, quota.clone(), None).expect("unmeasured quota");
        let etag = unknown["etag"].as_str().expect("quoted etag");
        assert!(etag.starts_with('"') && etag.ends_with('"') && etag.len() > 2);
        assert_eq!(
            unknown,
            serde_json::json!({
                "name": "buckets/photos/quota",
                "etag": etag,
                "mode": "HARD",
                "limitBytes": "18446744073709551615",
                "reservationProtocol": 2,
                "usageState": "UNKNOWN",
            })
        );
        for (measured, expected) in [(0, "0"), (9_007_199_254_740_993, "9007199254740993")] {
            let full = read(incarnation, revision, quota.clone(), Some(measured)).expect("measured quota");
            assert_eq!(full["etag"], etag);
            assert_eq!(full["usedBytes"], expected);
            assert_eq!(full["usageState"], "MEASURED");
        }
        let replaced = read(uuid::Uuid::new_v4(), revision, quota.clone(), None).expect("new bucket");
        assert_ne!(replaced["etag"], etag);
        let rewritten = read(incarnation, revision + time::Duration::nanoseconds(1), quota, None).expect("new revision");
        assert_ne!(rewritten["etag"], etag);
        let clear = read(incarnation, revision, BucketQuota::default(), None).expect("unset quota");
        assert_eq!(clear["mode"], "UNLIMITED");
        assert!(clear.get("limitBytes").is_none() && clear.get("reservationProtocol").is_none());
        assert!(read(incarnation, revision, BucketQuota::new(Some(0)), None).is_err());
        let future_protocol = BucketQuota {
            reservation_protocol: Some(3),
            ..BucketQuota::default()
        };
        assert!(read(incarnation, revision, future_protocol, None).is_err());
    }

    #[tokio::test]
    async fn quota_metadata_reload_reports_acknowledgements() {
        for (peers, expected) in [
            (Vec::new(), serde_json::json!({"status": "complete", "unconfirmed_peers": []})),
            (
                vec![NotificationPeerErr {
                    host: "node-a:9000".to_string(),
                    err: None,
                }],
                serde_json::json!({"status": "complete", "unconfirmed_peers": []}),
            ),
            (
                vec![
                    NotificationPeerErr {
                        host: "node-c:9000".to_string(),
                        err: Some(StorageError::other("internal RPC error")),
                    },
                    NotificationPeerErr {
                        host: "node-a:9000".to_string(),
                        err: None,
                    },
                    NotificationPeerErr {
                        host: "node-b:9000".to_string(),
                        err: Some(StorageError::other("internal timeout details")),
                    },
                ],
                serde_json::json!({"status": "incomplete", "unconfirmed_peers": ["node-b:9000", "node-c:9000"]}),
            ),
            (
                vec![NotificationPeerErr {
                    host: "node-a:9000".to_string(),
                    err: Some(StorageError::other("unreachable")),
                }],
                serde_json::json!({"status": "incomplete", "unconfirmed_peers": ["node-a:9000"]}),
            ),
        ] {
            let report = run_quota_metadata_reload("bucket-a".to_string(), "set_bucket_quota", async move { Ok(peers) }).await;
            assert_eq!(serde_json::to_value(report).expect("serialize reload report"), expected);
        }
    }

    #[tokio::test]
    async fn quota_metadata_reload_unavailable_does_not_imply_completion() {
        let missing_service = notify_quota_metadata_reload(None, "bucket-a".to_string(), "set_bucket_quota").await;
        let invalid_report = run_quota_metadata_reload("bucket-a".to_string(), "clear_bucket_quota", async {
            Err(StorageError::other("incomplete topology report"))
        })
        .await;
        for report in [missing_service, invalid_report] {
            assert_eq!(
                serde_json::to_value(report).expect("serialize unavailable report"),
                serde_json::json!({"status": "unknown", "unconfirmed_peers": null})
            );
        }
    }

    #[tokio::test]
    async fn quota_metadata_reload_task_failure_is_unknown() {
        let report = run_quota_metadata_reload("bucket-a".to_string(), "set_bucket_quota", async {
            panic!("simulate a failed reload task");
        })
        .await;
        assert_eq!(
            serde_json::to_value(report).expect("serialize failed task report"),
            serde_json::json!({"status": "unknown", "unconfirmed_peers": null})
        );
    }

    #[tokio::test]
    async fn quota_metadata_reload_survives_request_cancellation() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let request = tokio::spawn(run_quota_metadata_reload("bucket-a".to_string(), "set_bucket_quota", async move {
            started_tx.send(()).expect("signal that reload has started");
            release_rx.await.expect("release reload after cancelling the request");
            finished_tx.send(()).expect("signal that detached reload completed");
            Ok(Vec::new())
        }));
        let deadline = std::time::Duration::from_secs(5);
        tokio::time::timeout(deadline, started_rx)
            .await
            .expect("reload should start within the deadline")
            .expect("reload should signal its start");
        request.abort();
        assert!(request.await.expect_err("request task should be cancelled").is_cancelled());
        release_tx
            .send(())
            .expect("reload must still own its receiver after request cancellation");
        tokio::time::timeout(deadline, finished_rx)
            .await
            .expect("detached reload should finish within the deadline")
            .expect("detached reload should complete");
    }

    #[test]
    fn quota_metadata_reload_is_only_in_mutation_responses() {
        let quota = BucketQuotaResponse {
            bucket: "bucket-a".to_string(),
            quota: Some(4096),
            size: None,
            quota_type: default_quota_type(),
            reservation_protocol: None,
        };
        let original = serde_json::to_value(&quota).expect("serialize GET response");
        assert!(original.get("metadata_reload").is_none());
        let mutation = BucketQuotaMutationResponse {
            quota,
            metadata_reload: QuotaMetadataReloadReport::from_peer_results(Vec::new()),
        };
        let mut value = serde_json::to_value(mutation).expect("serialize mutation response");
        let report = value
            .as_object_mut()
            .expect("mutation response should be an object")
            .remove("metadata_reload");
        assert_eq!(report, Some(serde_json::json!({"status": "complete", "unconfirmed_peers": []})));
        assert_eq!(value, original, "mutation must preserve existing response fields");
    }

    #[test]
    fn test_default_quota_type() {
        assert_eq!(default_quota_type(), "HARD");
    }

    #[test]
    fn parse_set_bucket_quota_request_accepts_compat_shape() {
        let request = parse_set_bucket_quota_request(br#"{"quota":1073741824,"size":1073741824,"quotatype":"hard"}"#)
            .expect("parse quota request");

        assert_eq!(request.quota, Some(1073741824));
        assert_eq!(request.quota_type, "hard");
        assert_eq!(request.reservation_protocol, None);
    }

    #[test]
    fn parse_set_bucket_quota_request_prefers_non_zero_quota_over_zero_size() {
        let request =
            parse_set_bucket_quota_request(br#"{"quota":1073741824,"size":0,"quotatype":"hard"}"#).expect("parse quota request");

        assert_eq!(request.quota, Some(1073741824));
        assert_eq!(request.quota_type, "hard");
    }

    #[test]
    fn parse_set_bucket_quota_request_accepts_sharded_protocol() {
        let request = parse_set_bucket_quota_request(br#"{"quota":1073741824,"reservation_protocol":2,"quota_type":"hard"}"#)
            .expect("parse sharded quota request");

        assert_eq!(request.quota, Some(1073741824));
        assert_eq!(request.reservation_protocol, Some(2));
    }

    #[test]
    fn compat_bucket_quota_response_uses_external_field_names() {
        let quota = BucketQuota::new(Some(1024));
        let json = serde_json::to_string(&compat_bucket_quota_response(&quota)).expect("serialize");

        assert!(json.contains("\"quota\":1024"));
        assert!(json.contains("\"size\":1024"));
        assert!(json.contains("\"quotatype\":\"hard\""));
    }

    #[test]
    fn unknown_authoritative_usage_is_retryable() {
        let error = map_quota_query_error(
            QuotaError::UsageUnavailable {
                bucket: "test-bucket".to_string(),
            },
            "test-bucket",
            "check quota",
        );

        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
    }

    /// rustfs/backlog#2904: unknown usage on a ledger-admitted bucket is
    /// reported as `null`, never as zero.
    #[test]
    fn quota_stats_report_unknown_usage_as_null() {
        let stats = BucketQuotaStats {
            bucket: "test-bucket".to_string(),
            quota_limit: Some(2048),
            current_usage: None,
            remaining_quota: None,
            usage_percentage: None,
        };
        let value = serde_json::to_value(&stats).expect("stats should serialize");
        assert!(value["current_usage"].is_null());
        assert!(value["remaining_quota"].is_null());

        let check = CheckQuotaResponse {
            bucket: "test-bucket".to_string(),
            operation_type: "PUT".to_string(),
            operation_size: 512,
            allowed: true,
            current_usage: None,
            quota_limit: Some(2048),
            remaining_quota: None,
        };
        let value = serde_json::to_value(&check).expect("check response should serialize");
        assert!(value["current_usage"].is_null());
        assert_eq!(value["allowed"], serde_json::Value::Bool(true));
    }

    #[test]
    fn quota_protocol_migration_report_counts_every_outcome() {
        use crate::admin::storage_api::bucket::quota::QuotaMigrationSkipReason;

        let mut report = BucketQuotaProtocolMigrationReport {
            target_reservation_protocol: QUOTA_RESERVATION_PROTOCOL_V2,
            ..Default::default()
        };
        report.record(
            "a".to_string(),
            &Ok(QuotaProtocolMigration::Migrated {
                reservation_protocol: QUOTA_RESERVATION_PROTOCOL_V2,
                updated_at: time::OffsetDateTime::UNIX_EPOCH,
            }),
        );
        report.record("b".to_string(), &Ok(QuotaProtocolMigration::AlreadyDurable { reservation_protocol: 1 }));
        report.record("c".to_string(), &Ok(QuotaProtocolMigration::NoQuota));
        report.record(
            "d".to_string(),
            &Ok(QuotaProtocolMigration::Skipped {
                reason: QuotaMigrationSkipReason::QuotaRevisionChanged,
            }),
        );
        report.record("e".to_string(), &Err(QuotaError::UsageUnavailable { bucket: "e".to_string() }));

        assert_eq!(
            (report.migrated, report.already_durable, report.no_quota, report.skipped, report.failed),
            (1, 1, 1, 1, 1)
        );
        let value = serde_json::to_value(&report).expect("report should serialize");
        assert_eq!(value["target_reservation_protocol"], 2);
        assert_eq!(value["buckets"][0]["outcome"], "migrated");
        assert_eq!(value["buckets"][0]["reservation_protocol"], 2);
        assert_eq!(value["buckets"][0]["updated_at"], "1970-01-01T00:00:00Z");
        assert_eq!(value["buckets"][1]["reservation_protocol"], 1);
        assert!(value["buckets"][2].get("reason").is_none());
        assert_eq!(value["buckets"][3]["reason"], "quota_revision_changed");
        assert_eq!(value["buckets"][4]["outcome"], "failed");
        assert!(
            value["buckets"][4]["reason"]
                .as_str()
                .is_some_and(|reason| reason.contains("e"))
        );
    }

    #[test]
    fn test_quota_operation_parsing() {
        let parse_operation = |operation: &str| match operation.to_uppercase().as_str() {
            "PUT" | "PUTOBJECT" => QuotaOperation::PutObject,
            "POST" | "POSTOBJECT" => QuotaOperation::PostObject,
            "COPY" | "COPYOBJECT" => QuotaOperation::CopyObject,
            "DELETE" | "DELETEOBJECT" => QuotaOperation::DeleteObject,
            _ => QuotaOperation::PutObject,
        };

        assert!(matches!(parse_operation("put"), QuotaOperation::PutObject));
        assert!(matches!(parse_operation("PUT"), QuotaOperation::PutObject));
        assert!(matches!(parse_operation("PutObject"), QuotaOperation::PutObject));
        assert!(matches!(parse_operation("post"), QuotaOperation::PostObject));
        assert!(matches!(parse_operation("POST"), QuotaOperation::PostObject));
        assert!(matches!(parse_operation("PostObject"), QuotaOperation::PostObject));
        assert!(matches!(parse_operation("copy"), QuotaOperation::CopyObject));
        assert!(matches!(parse_operation("DELETE"), QuotaOperation::DeleteObject));
        assert!(matches!(parse_operation("unknown"), QuotaOperation::PutObject));
    }

    #[tokio::test]
    async fn test_quota_response_serialization() {
        let response = BucketQuotaResponse {
            bucket: "test-bucket".to_string(),
            quota: Some(2147483648),
            size: Some(1073741824),
            quota_type: rustfs_config::QUOTA_TYPE_HARD.to_string(),
            reservation_protocol: None,
        };

        let json = serde_json::to_string(&response).unwrap();
        assert!(json.contains("test-bucket"));
        assert!(json.contains("2147483648"));
        assert!(json.contains("HARD"));
    }

    #[test]
    fn quota_response_reports_unknown_usage_as_null() {
        let response = BucketQuotaResponse {
            bucket: "test-bucket".to_string(),
            quota: Some(2147483648),
            size: None,
            quota_type: rustfs_config::QUOTA_TYPE_HARD.to_string(),
            reservation_protocol: None,
        };

        let json: serde_json::Value = serde_json::to_value(&response).unwrap();
        assert!(json["size"].is_null(), "unknown usage must not be reported as zero: {json}");
    }

    #[test]
    fn quota_responses_keep_known_zero_usage_numeric() {
        let quota = BucketQuotaResponse {
            bucket: "test-bucket".to_string(),
            quota: Some(2048),
            size: Some(0),
            quota_type: default_quota_type(),
            reservation_protocol: None,
        };
        let stats = BucketQuotaStats {
            bucket: "test-bucket".to_string(),
            quota_limit: Some(2048),
            current_usage: Some(0),
            remaining_quota: Some(2048),
            usage_percentage: Some(0.0),
        };

        let quota = serde_json::to_value(&quota).expect("quota response should serialize");
        let stats = serde_json::to_value(&stats).expect("quota statistics should serialize");
        assert_eq!(quota["size"], 0);
        assert_eq!(stats["current_usage"], 0);
        assert_eq!(stats["remaining_quota"], 2048);
        assert_eq!(stats["usage_percentage"], 0.0);
    }

    #[test]
    fn quota_bucket_validation_enforces_strict_s3_bucket_naming() {
        let empty_err = validate_quota_bucket_name("").expect_err("empty bucket must fail");
        assert_eq!(empty_err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);

        for invalid in [
            ".rustfs.sys",
            ".minio.sys",
            "../escape",
            "UPPERCASE",
            "bad_bucket",
            "ab",
            "192.168.1.1",
        ] {
            let err = validate_quota_bucket_name(invalid).expect_err("invalid bucket name must fail");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument, "invalid bucket `{invalid}`");
        }

        for valid in ["allowed-bucket", "data.2026", "abc"] {
            validate_quota_bucket_name(valid).unwrap_or_else(|err| panic!("valid bucket `{valid}` failed: {err}"));
        }
    }

    #[test]
    #[serial_test::serial]
    fn quota_write_and_read_handlers_enforce_bucket_scope_and_strict_names() {
        crate::app::gating_test_env::run_large_stack_test("quota-bucket-scope", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use crate::admin::storage_api::contract::bucket::MakeBucketOptions;
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;
            use std::sync::Arc;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let scoped_user = "quota-scoped-user";
            let secret = "quota-secret-1234";
            iam.create_user(
                scoped_user,
                &AddOrUpdateUserReq {
                    secret_key: secret.to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create quota user");
            iam.set_policy(
                "quota-allowed-only",
                Policy::parse_config(
                    br#"{
                        "Version": "2012-10-17",
                        "Statement": [
                            {"Effect": "Allow", "Action": ["admin:SetBucketQuota"], "Resource": ["arn:aws:s3:::allowed-bucket", "arn:aws:s3:::write-only"]},
                            {"Effect": "Allow", "Action": ["s3:GetBucketQuota"], "Resource": ["arn:aws:s3:::allowed-bucket", "arn:aws:s3:::read-only"]}
                        ]
                    }"#,
                )
                .expect("parse quota policy"),
            )
            .await
            .expect("save quota policy");
            iam.policy_db_set(scoped_user, UserType::Reg, false, "quota-allowed-only")
                .await
                .expect("attach quota policy");

            for bucket in ["read-only", "write-only"] {
                store
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("create scoped quota bucket");
            }
            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "quota-test-root".to_owned(),
                secret_key: "quota-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            let mut routes = matchit::Router::new();
            routes.insert("/quota/{bucket}", ()).expect("quota route");
            routes
                .insert("/rustfs/admin/v5/buckets/{bucket}/quota", ())
                .expect("v5 quota route");

            for (bucket, query, expected) in [
                ("read-only", "", None),
                ("read-only", "?view=CONFIG", Some(rustfs_s3_types::S3ErrorCode::AccessDenied)),
                ("write-only", "?view=CONFIG", None),
                ("write-only", "?view=FULL", Some(rustfs_s3_types::S3ErrorCode::AccessDenied)),
                ("forbidden-bucket", "", Some(rustfs_s3_types::S3ErrorCode::AccessDenied)),
                ("allowed-bucket", "", Some(rustfs_s3_types::S3ErrorCode::NoSuchBucket)),
                ("read-only", "?view=FULL&view=CONFIG", Some(rustfs_s3_types::S3ErrorCode::InvalidArgument)),
                (".rustfs.sys", "", Some(rustfs_s3_types::S3ErrorCode::InvalidArgument)),
            ] {
                let path = format!("/rustfs/admin/v5/buckets/{bucket}/quota");
                let req = TestRequest::new(Method::GET, format!("{path}{query}"))
                    .credentials(scoped_user, secret, None)
                    .build();
                let result = GetBucketQuotaV5Handler
                    .call(req, routes.at(&path).expect("match v5 quota").params)
                    .await;
                if let Some(expected) = expected {
                    assert_eq!(result.expect_err("request must fail").code(), &expected, "{path}{query}");
                } else {
                    let (status, _, mut body) = result.expect("authorized quota read").into_parts();
                    assert_eq!(status, StatusCode::OK);
                    let bytes = body.store_all_limited(4096).await.expect("read quota response");
                    let value: serde_json::Value = serde_json::from_slice(&bytes).expect("quota JSON");
                    assert_eq!(value["name"], format!("buckets/{bucket}/quota"));
                    assert_eq!(value["mode"], "UNLIMITED");
                    assert_eq!(value["usageState"], "UNKNOWN");
                    assert!(value.get("usedBytes").is_none());
                    assert!(value["etag"].is_string());
                }
            }

            // Write & read handlers must deny buckets outside the granted resource scope.
            let forbidden = routes.at("/quota/forbidden-bucket").expect("match forbidden");
            let set_err = SetBucketQuotaHandler
                .call(
                    TestRequest::new(Method::PUT, "/rustfs/admin/v3/quota/forbidden-bucket")
                        .credentials(scoped_user, secret, None)
                        .body(r#"{"quota":1024}"#)
                        .build(),
                    forbidden.params.clone(),
                )
                .await
                .expect_err("SetBucketQuotaHandler must deny forbidden-bucket");
            assert_eq!(set_err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);

            let compat_set_err = SetBucketQuotaHandler
                .call(
                    TestRequest::new(Method::PUT, "/rustfs/admin/v3/set-bucket-quota?bucket=forbidden-bucket")
                        .credentials(scoped_user, secret, None)
                        .body(r#"{"quota":1024}"#)
                        .build(),
                    Params::new(),
                )
                .await
                .expect_err("compat set-bucket-quota must deny forbidden-bucket");
            assert_eq!(compat_set_err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);

            let clear_err = ClearBucketQuotaHandler
                .call(
                    TestRequest::new(Method::DELETE, "/rustfs/admin/v3/quota/forbidden-bucket")
                        .credentials(scoped_user, secret, None)
                        .build(),
                    forbidden.params.clone(),
                )
                .await
                .expect_err("ClearBucketQuotaHandler must deny forbidden-bucket");
            assert_eq!(clear_err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);

            let get_err = GetBucketQuotaHandler
                .call(
                    TestRequest::new(Method::GET, "/rustfs/admin/v3/quota/forbidden-bucket")
                        .credentials(scoped_user, secret, None)
                        .build(),
                    forbidden.params.clone(),
                )
                .await
                .expect_err("GetBucketQuotaHandler must deny forbidden-bucket");
            assert_eq!(get_err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);

            // Bucket-scoped SetBucketQuota must not authorize cluster-wide quota migration.
            let migrate_err = MigrateBucketQuotaProtocolHandler
                .call(
                    TestRequest::new(Method::POST, "/rustfs/admin/v3/quota-migration")
                        .credentials(scoped_user, secret, None)
                        .build(),
                    Params::new(),
                )
                .await
                .expect_err("single-bucket SetBucketQuota must not authorize cluster-wide migration");
            assert_eq!(migrate_err.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);

            // The granted bucket clears the authorization gate (fails later on malformed JSON, not AccessDenied).
            let allowed = routes.at("/quota/allowed-bucket").expect("match allowed");
            let allowed_res = SetBucketQuotaHandler
                .call(
                    TestRequest::new(Method::PUT, "/rustfs/admin/v3/quota/allowed-bucket")
                        .credentials(scoped_user, secret, None)
                        .body("{invalid-json")
                        .build(),
                    allowed.params.clone(),
                )
                .await
                .expect_err("malformed body should fail after authorization");
            assert_ne!(allowed_res.code(), &rustfs_s3_types::S3ErrorCode::AccessDenied);

            // Reserved/invalid bucket names are rejected with InvalidArgument across all 5 bucket handlers.
            let invalid = routes.at("/quota/.rustfs.sys").expect("match invalid");
            for err in [
                SetBucketQuotaHandler
                    .call(
                        TestRequest::new(Method::PUT, "/rustfs/admin/v3/quota/.rustfs.sys")
                            .credentials("quota-test-root", "quota-root-secret", None)
                            .build(),
                        invalid.params.clone(),
                    )
                    .await
                    .expect_err("Set must reject .rustfs.sys"),
                GetBucketQuotaHandler
                    .call(
                        TestRequest::new(Method::GET, "/rustfs/admin/v3/quota/.rustfs.sys")
                            .credentials("quota-test-root", "quota-root-secret", None)
                            .build(),
                        invalid.params.clone(),
                    )
                    .await
                    .expect_err("Get must reject .rustfs.sys"),
                ClearBucketQuotaHandler
                    .call(
                        TestRequest::new(Method::DELETE, "/rustfs/admin/v3/quota/.rustfs.sys")
                            .credentials("quota-test-root", "quota-root-secret", None)
                            .build(),
                        invalid.params.clone(),
                    )
                    .await
                    .expect_err("Clear must reject .rustfs.sys"),
                GetBucketQuotaStatsHandler
                    .call(
                        TestRequest::new(Method::GET, "/rustfs/admin/v3/quota-stats/.rustfs.sys")
                            .credentials("quota-test-root", "quota-root-secret", None)
                            .build(),
                        invalid.params.clone(),
                    )
                    .await
                    .expect_err("Stats must reject .rustfs.sys"),
                CheckBucketQuotaHandler
                    .call(
                        TestRequest::new(Method::POST, "/rustfs/admin/v3/quota-check/.rustfs.sys")
                            .credentials("quota-test-root", "quota-root-secret", None)
                            .build(),
                        invalid.params.clone(),
                    )
                    .await
                    .expect_err("Check must reject .rustfs.sys"),
            ] {
                assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
            }

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    #[test]
    fn vector_storage_bucket_quota_read_actions_require_admin_authority() {
        let canonical = "rustfs-v-0123456789abcdef0123456789abcdef0123456789abcdef";
        assert!(is_vector_storage_bucket(canonical));
        assert_eq!(
            quota_read_actions_for_bucket(canonical),
            vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)]
        );

        for general in ["ordinary-bucket", "rustfs-v-legacy-general"] {
            assert!(!is_vector_storage_bucket(general));
            assert_eq!(
                quota_read_actions_for_bucket(general),
                vec![Action::S3Action(S3Action::GetBucketQuotaAction)]
            );
        }
    }
}
