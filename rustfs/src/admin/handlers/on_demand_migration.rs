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

//! Per-bucket On-Demand Migration admin handlers (ODM-07, rustfs/backlog#2154).
//!
//! A bucket can name an external S3-compatible source whose objects are
//! pulled on first access. This module is the management plane only:
//! `PUT`/`GET`/`DELETE /v3/on-demand-migration/{bucket}` configure, read and
//! clear the source, `?dry-run=true` validates and probes without saving, and
//! `GET .../status` reports the switch state, this node's runtime snapshot
//! of the bucket (breaker, counters, last source error) and a summary of the
//! backfill job. `POST .../backfill?op=start|cancel` and `GET .../backfill`
//! drive the background backfill job (ODM-12, rustfs/backlog#2159) through
//! the process-wide `BackfillRunner`; the checkpoint document is the wire
//! shape.
//!
//! Credentials in the request body are never echoed: every response carries
//! the `redacted()` config, probe failures name only the error class, and no
//! log line carries the config.

use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_scope};
use crate::admin::handlers::owned_admin_json_response;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    AppContext, app_context_from_envelope, current_deployment_id, current_endpoints_handle,
    current_notification_system_for_context, object_store_from_envelope,
};
use crate::admin::storage_api::bucket::metadata::BUCKET_ON_DEMAND_MIGRATION_CONFIG;
use crate::admin::storage_api::bucket::metadata_sys::{self, BucketSettingsSnapshot};
use crate::admin::storage_api::contract::bucket::{BucketOperations as _, BucketOptions};
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::s3::{S3Error, S3ErrorCode, S3Result, error as admin_s3_error};
use crate::admin::utils::{extract_query_params, read_compatible_admin_body};
use crate::error::ApiError;
use crate::module_switches::{ENV_ON_DEMAND_MIGRATION_ENABLED, on_demand_migration_enabled_from_env};
use crate::on_demand_migration::backfill::{
    BackfillCheckpoint, BackfillError, BackfillRequest, BackfillState, SkipExisting, global_backfill_runner,
};
use crate::on_demand_migration::remote_client::{
    PathStyle as RemotePathStyle, RemoteCredentials, RemoteS3ClientError, RemoteS3RetryPolicy,
};
use crate::on_demand_migration::source_client::{
    SourceClient, SourceClientSpec, SourceError, SourceProbe, SourceProvider, SourceTimeouts,
};
use crate::on_demand_migration::{
    OdmBucketSnapshot, OnDemandMigrationConfig, OnDemandMigrationConfigError, OnDemandMigrationSys, PathStyle, ValidationContext,
    source_backend_spec,
};
use crate::server::ADMIN_PREFIX;
use futures::future::BoxFuture;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_credentials::Credentials;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::Body;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tracing::{info, warn};
use uuid::Uuid;

mod changes_v5;

pub(super) use changes_v5::{
    ResetBucketMigrationV5Handler, StartBucketBackfillV5Handler, UpdateBucketMigrationV5Handler, get, list_ids, visible,
};

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_ON_DEMAND_MIGRATION: &str = "bucket_on_demand_migration";
const EVENT_ADMIN_ON_DEMAND_MIGRATION_CONFIG: &str = "admin_bucket_on_demand_migration_config";

const ROUTE_PATH: &str = "/v3/on-demand-migration/{bucket}";
const STATUS_ROUTE_PATH: &str = "/v3/on-demand-migration/{bucket}/status";
const BACKFILL_ROUTE_PATH: &str = "/v3/on-demand-migration/{bucket}/backfill";
const DRY_RUN_QUERY: &str = "dry-run";
/// `POST .../backfill?op=` selector.
const BACKFILL_OP_QUERY: &str = "op";
const BACKFILL_OP_START: &str = "start";
const BACKFILL_OP_CANCEL: &str = "cancel";

/// Error code returned when the module switch is off and a write is attempted.
pub(crate) const ERR_CODE_MODULE_DISABLED: &str = "OnDemandMigrationDisabled";
/// Error code returned when the source bucket did not answer the probe.
pub(crate) const ERR_CODE_SOURCE_UNREACHABLE: &str = "OnDemandMigrationSourceUnreachable";
/// Error code returned when the configured provider was excluded at build time.
pub(crate) const ERR_CODE_BACKEND_NOT_COMPILED: &str = "OnDemandMigrationBackendNotCompiled";
/// Error code returned by `GET` when the bucket has no configuration.
pub(crate) const ERR_CODE_NO_SUCH_CONFIGURATION: &str = "NoSuchConfiguration";
/// Error code (409) returned by `start` while a backfill job holds the lease.
pub(crate) const ERR_CODE_BACKFILL_RUNNING: &str = "OnDemandMigrationBackfillRunning";
/// Error code (404) returned when the bucket never had a backfill job.
pub(crate) const ERR_CODE_NO_SUCH_BACKFILL_JOB: &str = "NoSuchBackfillJob";

/// The switch is `RUSTFS_ON_DEMAND_MIGRATION_ENABLED`, owned by ODM-05 in
/// `module_switches.rs`. The admin plane resolves it from the environment on
/// every call rather than from the published cell, so an admin request answers
/// the switch the process was started with even before startup published it.
fn module_enabled() -> bool {
    on_demand_migration_enabled_from_env()
}

/// What the source answered during `PUT` validation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct ProbeSummary {
    /// `HeadBucket` succeeded.
    pub reachable: bool,
    /// A one-key `ListObjectsV2` succeeded.
    pub listable: bool,
    /// The first key the listing returned, if the source bucket is not empty.
    pub sample_key: Option<String>,
}

impl From<SourceProbe> for ProbeSummary {
    fn from(probe: SourceProbe) -> Self {
        Self {
            reachable: true,
            listable: true,
            sample_key: probe.sample_object.map(|object| object.key),
        }
    }
}

#[derive(Debug, Serialize)]
pub(crate) struct SetBucketOnDemandMigrationResponse {
    pub bucket: String,
    pub dry_run: bool,
    pub config: OnDemandMigrationConfig,
    /// `null` for a dry run: nothing was saved.
    pub updated_at: Option<String>,
    pub probe: ProbeSummary,
}

#[derive(Debug, Serialize)]
pub(crate) struct GetBucketOnDemandMigrationResponse {
    pub bucket: String,
    pub config: OnDemandMigrationConfig,
    pub updated_at: String,
}

/// `GET .../status` body. Field order and `null` handling are pinned by the
/// `rustfs-madmin` fixture. Runtime fields are `null` while the bucket has no
/// live state on this node; `provider` and `endpoint_host` then fall back to
/// the saved config so a disabled module still shows what is configured.
#[derive(Debug, Serialize)]
pub(crate) struct BucketOnDemandMigrationStatus {
    pub configured: bool,
    pub enabled: bool,
    pub module_enabled: bool,
    pub provider: Option<String>,
    pub endpoint_host: Option<String>,
    pub breaker: Option<BreakerStatus>,
    pub counters: Option<RuntimeCounters>,
    pub last_source_error: Option<LastSourceErrorStatus>,
    pub inflight_pulls: u64,
    pub queue_depth: u64,
    /// `source_hit / (source_hit + local GETs)`. The API request metrics
    /// count per operation, not per bucket, and the runtime only sees
    /// misses, so there is no per-bucket GET total to divide by: this stays
    /// `null` rather than reporting a made-up 0.
    pub served_by_source_ratio: Option<f64>,
    /// RFC 3339 save time of the config; `null` when not configured.
    pub updated_at: Option<String>,
    /// Latest backfill job of the bucket, absent when none was ever started.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backfill: Option<BackfillSummary>,
}

#[derive(Debug, Serialize)]
pub(crate) struct BreakerStatus {
    pub state: &'static str,
    /// The runtime snapshot does not carry the breaker's open instant yet
    /// (it is a monotonic clock reading inside ecstore), so this is `null`.
    pub opened_at: Option<String>,
}

/// Lifetime counters of the bucket's runtime on this node, keyed by the
/// fixed label values of the Prometheus series with the same names.
#[derive(Debug, Serialize)]
pub(crate) struct RuntimeCounters {
    pub requests_total: BTreeMap<String, BTreeMap<String, u64>>,
    pub pulled_bytes_total: u64,
    pub pulled_objects_total: BTreeMap<String, u64>,
    pub pull_failures_total: BTreeMap<String, u64>,
    pub source_latency: SourceLatencyStatus,
}

#[derive(Debug, Serialize)]
pub(crate) struct SourceLatencyStatus {
    pub buckets: Vec<LatencyBucketStatus>,
    pub count: u64,
    pub sum_ms: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct LatencyBucketStatus {
    pub le_ms: u64,
    pub count: u64,
}

#[derive(Debug, Serialize)]
pub(crate) struct LastSourceErrorStatus {
    pub class: String,
    pub at: String,
}

/// Host of the configured source endpoint, matching the runtime's
/// `endpoint_host` so the status reads the same with or without live state.
fn config_endpoint_host(config: &OnDemandMigrationConfig) -> Option<String> {
    url::Url::parse(&config.source.effective_endpoint())
        .ok()
        .and_then(|url| url.host_str().map(str::to_ascii_lowercase))
}

fn bucket_status(
    config: Option<(&OnDemandMigrationConfig, OffsetDateTime)>,
    runtime: Option<OdmBucketSnapshot>,
    module_enabled: bool,
) -> S3Result<BucketOnDemandMigrationStatus> {
    let updated_at = config.map(|(_, updated_at)| format_updated_at(updated_at)).transpose()?;
    let mut status = BucketOnDemandMigrationStatus {
        configured: config.is_some(),
        enabled: config.is_some_and(|(config, _)| config.enabled),
        module_enabled,
        provider: config.map(|(config, _)| config.source.provider.as_str().to_string()),
        endpoint_host: config.and_then(|(config, _)| config_endpoint_host(config)),
        breaker: None,
        counters: None,
        last_source_error: None,
        inflight_pulls: 0,
        queue_depth: 0,
        served_by_source_ratio: None,
        updated_at,
        backfill: None,
    };
    let Some(runtime) = runtime else {
        return Ok(status);
    };
    let stats = runtime.stats;
    status.provider = Some(runtime.provider);
    status.endpoint_host = Some(runtime.endpoint_host);
    status.breaker = Some(BreakerStatus {
        state: stats.breaker_state.as_str(),
        opened_at: None,
    });
    status.counters = Some(RuntimeCounters {
        requests_total: stats.requests_total,
        pulled_bytes_total: stats.pulled_bytes_total,
        pulled_objects_total: stats.pulled_objects_total,
        pull_failures_total: stats.pull_failures_total,
        source_latency: SourceLatencyStatus {
            buckets: stats
                .source_latency
                .buckets
                .into_iter()
                .map(|bucket| LatencyBucketStatus {
                    le_ms: bucket.le_ms,
                    count: bucket.count,
                })
                .collect(),
            count: stats.source_latency.count,
            sum_ms: stats.source_latency.sum_ms,
        },
    });
    status.last_source_error = stats
        .last_source_error
        .map(|error| {
            Ok::<_, S3Error>(LastSourceErrorStatus {
                class: error.class,
                at: format_updated_at(error.at)?,
            })
        })
        .transpose()?;
    status.inflight_pulls = stats.inflight_pulls;
    status.queue_depth = stats.queue_depth;
    Ok(status)
}

/// Counters of the bucket's backfill job for the status endpoint.
#[derive(Debug, Serialize)]
pub(crate) struct BackfillSummary {
    pub job_id: String,
    pub state: BackfillState,
    pub listed: u64,
    pub enqueued: u64,
    pub pulled: u64,
    pub skipped_existing: u64,
    pub failed: u64,
    pub bytes: u64,
    pub updated_at: String,
}

impl BackfillSummary {
    fn from_checkpoint(checkpoint: &BackfillCheckpoint) -> S3Result<Self> {
        Ok(Self {
            job_id: checkpoint.job_id.to_string(),
            state: checkpoint.state,
            listed: checkpoint.listed,
            enqueued: checkpoint.enqueued,
            pulled: checkpoint.pulled,
            skipped_existing: checkpoint.skipped_existing,
            failed: checkpoint.failed,
            bytes: checkpoint.bytes,
            updated_at: format_updated_at(checkpoint.updated_at)?,
        })
    }
}

/// Body of `POST .../backfill?op=start`; every field is optional.
#[derive(Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct BackfillStartRequest {
    #[serde(default)]
    pub prefix: Option<String>,
    /// `always` (default) or `etag_or_size`.
    #[serde(default)]
    pub skip_existing: Option<String>,
    #[serde(default)]
    pub dry_run: bool,
}

/// `POST`/`GET .../backfill` response: the checkpoint document as stored.
#[derive(Debug, Serialize)]
pub(crate) struct BackfillJobResponse {
    pub bucket: String,
    pub job: BackfillCheckpoint,
}

pub struct SetBucketOnDemandMigrationHandler;
pub struct GetBucketOnDemandMigrationHandler;
pub struct DeleteBucketOnDemandMigrationHandler;
pub struct GetBucketOnDemandMigrationStatusHandler;
pub struct ControlBucketOnDemandMigrationBackfillHandler;
pub struct GetBucketOnDemandMigrationBackfillHandler;

pub fn register_on_demand_migration_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::PUT,
        format!("{ADMIN_PREFIX}{ROUTE_PATH}").as_str(),
        AdminOperation(&SetBucketOnDemandMigrationHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}{ROUTE_PATH}").as_str(),
        AdminOperation(&GetBucketOnDemandMigrationHandler {}),
    )?;
    r.insert(
        Method::DELETE,
        format!("{ADMIN_PREFIX}{ROUTE_PATH}").as_str(),
        AdminOperation(&DeleteBucketOnDemandMigrationHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}{STATUS_ROUTE_PATH}").as_str(),
        AdminOperation(&GetBucketOnDemandMigrationStatusHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}{BACKFILL_ROUTE_PATH}").as_str(),
        AdminOperation(&ControlBucketOnDemandMigrationBackfillHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}{BACKFILL_ROUTE_PATH}").as_str(),
        AdminOperation(&GetBucketOnDemandMigrationBackfillHandler {}),
    )?;
    Ok(())
}

fn custom_error(code: &'static str, status: StatusCode, message: String) -> S3Error {
    let mut err = S3Error::with_message(S3ErrorCode::Custom(code.into()), message);
    err.set_status_code(status);
    err
}

fn bucket_from_params(params: &Params<'_, '_>) -> S3Result<String> {
    let bucket = params.get("bucket").unwrap_or("").to_string();
    if bucket.is_empty() {
        return Err(admin_s3_error(S3ErrorCode::InvalidRequest, "bucket name is required"));
    }
    Ok(bucket)
}

fn authorize_migration<'a>(req: &'a AdminRequest, action: AdminAction, bucket: &'a str) -> BoxFuture<'a, S3Result<Credentials>> {
    authorize_admin_envelope_with_scope(req.envelope(), vec![Action::AdminAction(action)], AdminResourceScope::bucket(bucket))
}

/// Authorize with `action` scoped to `bucket` and confirm the bucket exists (404 otherwise).
fn authorize_for_bucket<'a>(req: &'a AdminRequest, action: AdminAction, bucket: &'a str) -> BoxFuture<'a, S3Result<Credentials>> {
    Box::pin(async move {
        let cred = authorize_migration(req, action, bucket).await?;

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(admin_s3_error(S3ErrorCode::InternalError, "object store is not initialized"));
        };
        store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .map_err(ApiError::from)?;

        Ok(cred)
    })
}

/// Same mapping as the object zip download: a denied entitlement is
/// `AccessDenied`, anything else is an internal failure whose detail stays in
/// the log.
fn license_gate(app: Option<&AppContext>) -> S3Result<()> {
    crate::license::license_check_for(app).map_err(|err| match err.kind() {
        std::io::ErrorKind::PermissionDenied => admin_s3_error(S3ErrorCode::AccessDenied, format!("{err}")),
        _ => {
            tracing::error!(
                event = EVENT_ADMIN_ON_DEMAND_MIGRATION_CONFIG,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                error = %err,
                "license check failed"
            );
            admin_s3_error(S3ErrorCode::InternalError, "License validation failed")
        }
    })
}

fn parse_config(body: &[u8]) -> S3Result<OnDemandMigrationConfig> {
    if body.is_empty() {
        return Err(admin_s3_error(
            S3ErrorCode::InvalidRequest,
            "request body is required: an on-demand migration config JSON",
        ));
    }
    OnDemandMigrationConfig::from_json(body).map_err(|err| match err {
        OnDemandMigrationConfigError::Malformed(reason) => {
            admin_s3_error(S3ErrorCode::InvalidArgument, format!("invalid on-demand migration config: {reason}"))
        }
        other => admin_s3_error(S3ErrorCode::InvalidArgument, format!("{other}")),
    })
}

fn is_dry_run(req: &AdminRequest) -> bool {
    extract_query_params(req.uri())
        .get(DRY_RUN_QUERY)
        .is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// What `POST .../backfill` was asked to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BackfillOp {
    Start,
    Cancel,
}

fn backfill_op(req: &AdminRequest) -> S3Result<BackfillOp> {
    match extract_query_params(req.uri()).get(BACKFILL_OP_QUERY).map(String::as_str) {
        Some(BACKFILL_OP_START) => Ok(BackfillOp::Start),
        Some(BACKFILL_OP_CANCEL) => Ok(BackfillOp::Cancel),
        _ => Err(admin_s3_error(
            S3ErrorCode::InvalidArgument,
            format!("query parameter {BACKFILL_OP_QUERY} must be {BACKFILL_OP_START} or {BACKFILL_OP_CANCEL}"),
        )),
    }
}

/// An empty body means "defaults"; unknown fields and unknown
/// `skip_existing` labels are input errors.
fn parse_backfill_request(body: &[u8]) -> S3Result<BackfillRequest> {
    let request: BackfillStartRequest = if body.iter().all(u8::is_ascii_whitespace) {
        BackfillStartRequest::default()
    } else {
        serde_json::from_slice(body)
            .map_err(|err| admin_s3_error(S3ErrorCode::InvalidArgument, format!("invalid backfill request: {err}")))?
    };
    let skip_existing = match request.skip_existing.as_deref() {
        None => SkipExisting::default(),
        Some(label) => SkipExisting::parse(label).ok_or_else(|| {
            admin_s3_error(
                S3ErrorCode::InvalidArgument,
                format!("skip_existing must be always or etag_or_size, got {label}"),
            )
        })?,
    };
    let prefix = request.prefix.filter(|prefix| !prefix.is_empty());
    Ok(BackfillRequest {
        prefix,
        skip_existing,
        dry_run: request.dry_run,
    })
}

/// Runner errors onto HTTP: a held lease is a 409, a missing job a 404, a
/// missing or disabled config the same codes the config routes use.
fn backfill_error(bucket: &str, err: BackfillError) -> S3Error {
    match err {
        BackfillError::AlreadyRunning { job_id, owner, .. } => custom_error(
            ERR_CODE_BACKFILL_RUNNING,
            StatusCode::CONFLICT,
            format!("a backfill job is already running for bucket {bucket} (job {job_id}, owner {owner})"),
        ),
        BackfillError::LeaseBusy(_) | BackfillError::Conflict(_) => custom_error(
            ERR_CODE_BACKFILL_RUNNING,
            StatusCode::CONFLICT,
            format!("the backfill job of bucket {bucket} is being started or updated elsewhere; retry"),
        ),
        BackfillError::NotFound(_) => custom_error(
            ERR_CODE_NO_SUCH_BACKFILL_JOB,
            StatusCode::NOT_FOUND,
            format!("no backfill job recorded for bucket {bucket}"),
        ),
        BackfillError::NotConfigured(_) => custom_error(
            ERR_CODE_NO_SUCH_CONFIGURATION,
            StatusCode::NOT_FOUND,
            format!("on-demand migration is not configured for bucket {bucket}"),
        ),
        BackfillError::Unavailable(_) => custom_error(
            ERR_CODE_MODULE_DISABLED,
            StatusCode::BAD_REQUEST,
            format!("bucket {bucket} has no enabled on-demand migration source on this node"),
        ),
        BackfillError::RunnerNotInstalled => admin_s3_error(S3ErrorCode::InternalError, "backfill runner is not installed"),
        BackfillError::Malformed(_) | BackfillError::UnsupportedFormatVersion { .. } => {
            admin_s3_error(S3ErrorCode::InternalError, format!("backfill checkpoint unreadable: {err}"))
        }
        BackfillError::Storage(_) => admin_s3_error(S3ErrorCode::InternalError, format!("backfill checkpoint failed: {err}")),
    }
}

/// Every endpoint of this deployment, as `scheme://host:port`, so a source
/// naming one of them with the same bucket is rejected as a self-reference.
/// Single-node local-disk layouts carry no host and contribute nothing; the
/// outbound endpoint policy still refuses loopback sources for them.
fn local_endpoints() -> Vec<String> {
    let mut endpoints: Vec<String> = current_endpoints_handle()
        .map(|pools| {
            pools
                .as_ref()
                .iter()
                .flat_map(|pool| pool.endpoints.as_ref().iter())
                .map(|endpoint| endpoint.grid_host())
                .filter(|host| !host.is_empty())
                .collect()
        })
        .unwrap_or_default();
    endpoints.sort();
    endpoints.dedup();
    endpoints
}

/// `(endpoint URL, target bucket)` of every replication target of `bucket`;
/// a bucket that never had targets configured has none.
fn replication_target_endpoints(bucket: &str) -> BoxFuture<'_, S3Result<Vec<(String, String)>>> {
    Box::pin(async move {
        let targets = match metadata_sys::list_bucket_targets(bucket).await {
            Ok(targets) => targets,
            Err(StorageError::ConfigNotFound) => return Ok(Vec::new()),
            Err(err) => {
                return Err(admin_s3_error(
                    S3ErrorCode::InternalError,
                    format!("failed to read replication targets: {err}"),
                ));
            }
        };
        Ok(targets
            .targets
            .iter()
            .filter_map(|target| target.url().ok().map(|url| (url.to_string(), target.target_bucket.clone())))
            .collect())
    })
}

fn validate_config<'a>(bucket: &'a str, config: &'a OnDemandMigrationConfig) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        crate::on_demand_migration::ensure_host_installed();
        let deployment_id = current_deployment_id().unwrap_or_default();
        let local_endpoints = local_endpoints();
        let replication_targets = replication_target_endpoints(bucket).await?;
        config
            .validate(ValidationContext {
                local_bucket: bucket,
                local_deployment_id: &deployment_id,
                local_endpoints: &local_endpoints,
                replication_target_endpoints: &replication_targets,
            })
            .map_err(|err| admin_s3_error(S3ErrorCode::InvalidArgument, format!("{err}")))
    })
}

fn source_provider(config: &OnDemandMigrationConfig) -> SourceProvider {
    use crate::on_demand_migration::Provider;
    match config.source.provider {
        Provider::S3 => SourceProvider::S3,
        Provider::Aws => SourceProvider::Aws,
        Provider::Minio => SourceProvider::Minio,
        Provider::Rustfs => SourceProvider::Rustfs,
        Provider::R2 => SourceProvider::R2,
        Provider::Gcs => SourceProvider::Gcs,
        Provider::Azure => SourceProvider::Azure,
        Provider::GcsNative => SourceProvider::GcsNative,
    }
}

/// Map the persisted config onto the client builder's spec. `first_byte_ms`
/// bounds the read timeout: the probe only issues HEAD and a one-key list.
pub(crate) fn source_client_spec(config: &OnDemandMigrationConfig) -> SourceClientSpec {
    let source = &config.source;
    let timeout = &config.policy.source_timeout;
    SourceClientSpec {
        endpoint: source.effective_endpoint(),
        region: source.effective_region().to_string(),
        bucket: source.bucket.clone(),
        source_prefix: config.filter.source_prefix.clone(),
        provider: source_provider(config),
        path_style: match source.path_style {
            PathStyle::Auto => RemotePathStyle::Auto,
            PathStyle::Path => RemotePathStyle::Path,
            PathStyle::Virtual => RemotePathStyle::VirtualHost,
        },
        credentials: source.credentials.as_ref().map(|credentials| RemoteCredentials {
            access_key: credentials.access_key.clone(),
            secret_key: credentials.secret_key.clone(),
            session_token: credentials.session_token.clone(),
            expiration: None,
            account_id: String::new(),
        }),
        skip_tls_verify: source.tls.skip_verify,
        ca_cert_pem: source.tls.ca_cert_pem.clone(),
        timeouts: SourceTimeouts {
            connect: Duration::from_millis(timeout.connect_ms),
            read: Duration::from_millis(timeout.first_byte_ms),
        },
        // The probe reports the source's own answer; an SDK retry would hide
        // a flapping source behind a success and triple the probe's cost.
        retry: RemoteS3RetryPolicy::Disabled,
        bandwidth_limit: config.policy.bandwidth_limit_bytes_per_sec.and_then(NonZeroU64::new),
        // One mapping serves the probe and the runtime, so an admin probe
        // always exercises the backend the runtime will build.
        backend: source_backend_spec(source),
    }
}

/// Distinguishes excluded backends from invalid endpoint, CA or credentials.
/// Anonymous S3 sources are not wired yet
/// (ODM-05 adds the credential-less path), so `MissingCredentials` is a 400
/// naming the field instead of an opaque internal error.
fn client_build_error(err: RemoteS3ClientError) -> S3Error {
    match err {
        RemoteS3ClientError::BackendNotCompiled(provider) => custom_error(
            ERR_CODE_BACKEND_NOT_COMPILED,
            StatusCode::NOT_IMPLEMENTED,
            format!("the {provider} backend is not included in this build; rebuild with the gcs feature"),
        ),
        RemoteS3ClientError::MissingCredentials => admin_s3_error(
            S3ErrorCode::InvalidArgument,
            "source.credentials is required: anonymous sources are not supported yet",
        ),
        other => admin_s3_error(S3ErrorCode::InvalidArgument, format!("source client cannot be built: {other}")),
    }
}

/// Only the error class crosses the boundary: SDK messages can carry the
/// signed request, including the endpoint host and query.
pub(crate) fn probe_error(err: &SourceError) -> S3Error {
    custom_error(
        ERR_CODE_SOURCE_UNREACHABLE,
        StatusCode::BAD_REQUEST,
        format!("source bucket probe failed: {}", err.class_label()),
    )
}

fn probe_source<'a>(bucket: &'a str, config: &'a OnDemandMigrationConfig) -> BoxFuture<'a, S3Result<ProbeSummary>> {
    Box::pin(async move {
        crate::on_demand_migration::ensure_host_installed();
        let spec = source_client_spec(config);
        let client = SourceClient::new(&spec).await.map_err(client_build_error)?;
        match client.probe().await {
            Ok(probe) => Ok(ProbeSummary::from(probe)),
            Err(err) => {
                warn!(
                    event = EVENT_ADMIN_ON_DEMAND_MIGRATION_CONFIG,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                    bucket = %bucket,
                    probe_error_class = err.class_label(),
                    "on-demand migration source probe failed"
                );
                Err(probe_error(&err))
            }
        }
    })
}

fn format_updated_at(updated_at: OffsetDateTime) -> S3Result<String> {
    updated_at
        .format(&Rfc3339)
        .map_err(|err| admin_s3_error(S3ErrorCode::InternalError, format!("failed to format timestamp: {err}")))
}

/// Ask every peer to reload the bucket metadata so the new source takes
/// effect cluster-wide before the periodic refresh. A peer that does not
/// answer is a warning: the refresh loop converges it.
pub(crate) fn reload_peers<'a>(context: Option<&'a AppContext>, bucket: &'a str) -> BoxFuture<'a, Result<(), String>> {
    Box::pin(async move {
        let Some(notification_sys) = current_notification_system_for_context(context) else {
            return Ok(());
        };
        notification_sys
            .load_bucket_metadata(bucket)
            .await
            .map_err(|err| err.to_string())
    })
}

fn notify_peers_reload(context: Option<Arc<AppContext>>, bucket: String, operation: &'static str) {
    tokio::spawn(async move {
        if let Err(error) = reload_peers(context.as_deref(), &bucket).await {
            warn!(
                event = EVENT_ADMIN_ON_DEMAND_MIGRATION_CONFIG,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                bucket = %bucket,
                error = %error,
                "failed to notify peers after {operation}"
            );
        }
    });
}

#[async_trait::async_trait]
impl Operation for SetBucketOnDemandMigrationHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = bucket_from_params(&params)?;
        let cred = authorize_for_bucket(&req, AdminAction::SetBucketOnDemandMigrationAction, &bucket).await?;

        if !module_enabled() {
            return Err(custom_error(
                ERR_CODE_MODULE_DISABLED,
                StatusCode::BAD_REQUEST,
                format!("on-demand migration is disabled: set {ENV_ON_DEMAND_MIGRATION_ENABLED}=true"),
            ));
        }
        license_gate(app_context_from_envelope(req.envelope()).as_deref())?;

        let dry_run = is_dry_run(&req);
        let path = req.uri().path().to_string();
        let context = app_context_from_envelope(req.envelope());

        // Taken before the (possibly slow) probe: a bucket recreated meanwhile
        // must not receive this config.
        let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(&bucket)
            .await
            .map_err(|err| admin_s3_error(S3ErrorCode::InternalError, format!("failed to capture bucket incarnation: {err}")))?;

        let body = read_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, &path, &cred.secret_key).await?;
        let config = parse_config(&body)?;
        validate_config(&bucket, &config).await?;
        let probe = probe_source(&bucket, &config).await?;

        let updated_at = if dry_run {
            None
        } else {
            let json = config
                .to_json()
                .map_err(|err| admin_s3_error(S3ErrorCode::InternalError, format!("failed to encode config: {err}")))?;
            let updated_at =
                metadata_sys::update_if_incarnation(&bucket, BUCKET_ON_DEMAND_MIGRATION_CONFIG, json, expected_incarnation_id)
                    .await
                    .map_err(|err| {
                        admin_s3_error(S3ErrorCode::InternalError, format!("failed to save on-demand migration config: {err}"))
                    })?;
            info!(
                event = EVENT_ADMIN_ON_DEMAND_MIGRATION_CONFIG,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                bucket = %bucket,
                enabled = config.enabled,
                "on-demand migration config set"
            );
            notify_peers_reload(context, bucket.clone(), "set on-demand migration config");
            Some(format_updated_at(updated_at)?)
        };

        let response = SetBucketOnDemandMigrationResponse {
            bucket,
            dry_run,
            config: config.redacted(),
            updated_at,
            probe,
        };
        owned_admin_json_response(&path, &cred.secret_key, StatusCode::OK, &response)
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketOnDemandMigrationHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = bucket_from_params(&params)?;
        let cred = authorize_for_bucket(&req, AdminAction::GetBucketOnDemandMigrationAction, &bucket).await?;

        let Some((config, updated_at)) = crate::on_demand_migration::config::get_config(&bucket).await.map_err(|err| {
            admin_s3_error(S3ErrorCode::InternalError, format!("failed to read on-demand migration config: {err}"))
        })?
        else {
            return Err(custom_error(
                ERR_CODE_NO_SUCH_CONFIGURATION,
                StatusCode::NOT_FOUND,
                format!("on-demand migration is not configured for bucket {bucket}"),
            ));
        };

        let response = GetBucketOnDemandMigrationResponse {
            bucket,
            config: config.redacted(),
            updated_at: format_updated_at(updated_at)?,
        };
        owned_admin_json_response(req.uri().path(), &cred.secret_key, StatusCode::OK, &response)
    }
}

#[async_trait::async_trait]
impl Operation for DeleteBucketOnDemandMigrationHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = bucket_from_params(&params)?;
        authorize_for_bucket(&req, AdminAction::SetBucketOnDemandMigrationAction, &bucket).await?;

        let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(&bucket)
            .await
            .map_err(|err| admin_s3_error(S3ErrorCode::InternalError, format!("failed to capture bucket incarnation: {err}")))?;

        // Idempotent: clearing an absent config still rewrites the metadata
        // (fresh timestamp) and answers 204. Pulled objects stay in place.
        metadata_sys::delete_if_incarnation(&bucket, BUCKET_ON_DEMAND_MIGRATION_CONFIG, expected_incarnation_id)
            .await
            .map_err(|err| {
                admin_s3_error(S3ErrorCode::InternalError, format!("failed to clear on-demand migration config: {err}"))
            })?;

        info!(
            event = EVENT_ADMIN_ON_DEMAND_MIGRATION_CONFIG,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
            bucket = %bucket,
            "on-demand migration config cleared"
        );
        notify_peers_reload(app_context_from_envelope(req.envelope()), bucket, "clear on-demand migration config");

        Ok(AdminResponse::new(StatusCode::NO_CONTENT, Body::empty()))
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketOnDemandMigrationStatusHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = bucket_from_params(&params)?;
        let cred = authorize_for_bucket(&req, AdminAction::GetBucketOnDemandMigrationAction, &bucket).await?;

        let config = crate::on_demand_migration::config::get_config(&bucket).await.map_err(|err| {
            admin_s3_error(S3ErrorCode::InternalError, format!("failed to read on-demand migration config: {err}"))
        })?;
        let runtime = OnDemandMigrationSys::get().bucket_snapshot(&bucket);

        let backfill = match global_backfill_runner() {
            Some(runner) if config.is_some() || runner.is_running_locally(&bucket) => runner
                .status(&bucket)
                .await
                .map_err(|err| backfill_error(&bucket, err))?
                .map(|checkpoint| BackfillSummary::from_checkpoint(&checkpoint))
                .transpose()?,
            _ => None,
        };

        let mut status = bucket_status(
            config.as_ref().map(|(config, updated_at)| (config, *updated_at)),
            runtime,
            module_enabled(),
        )?;
        status.backfill = backfill;
        owned_admin_json_response(req.uri().path(), &cred.secret_key, StatusCode::OK, &status)
    }
}

#[async_trait::async_trait]
impl Operation for ControlBucketOnDemandMigrationBackfillHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = bucket_from_params(&params)?;
        let cred = authorize_for_bucket(&req, AdminAction::SetBucketOnDemandMigrationAction, &bucket).await?;
        let op = backfill_op(&req)?;
        let path = req.uri().path().to_string();
        let runner = global_backfill_runner().ok_or_else(|| backfill_error(&bucket, BackfillError::RunnerNotInstalled))?;

        let job = match op {
            BackfillOp::Start => {
                if !module_enabled() {
                    return Err(custom_error(
                        ERR_CODE_MODULE_DISABLED,
                        StatusCode::BAD_REQUEST,
                        format!("on-demand migration is disabled: set {ENV_ON_DEMAND_MIGRATION_ENABLED}=true"),
                    ));
                }
                license_gate(app_context_from_envelope(req.envelope()).as_deref())?;
                let body =
                    read_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, &path, &cred.secret_key).await?;
                let request = parse_backfill_request(&body)?;
                let job = runner
                    .start(&bucket, request)
                    .await
                    .map_err(|err| backfill_error(&bucket, err))?;
                info!(
                    event = EVENT_ADMIN_ON_DEMAND_MIGRATION_CONFIG,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                    bucket = %bucket,
                    job_id = %job.job_id,
                    dry_run = job.dry_run,
                    skip_existing = job.skip_existing.as_str(),
                    "on-demand migration backfill started"
                );
                job
            }
            BackfillOp::Cancel => {
                let job = runner.cancel(&bucket).await.map_err(|err| backfill_error(&bucket, err))?;
                info!(
                    event = EVENT_ADMIN_ON_DEMAND_MIGRATION_CONFIG,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
                    bucket = %bucket,
                    job_id = %job.job_id,
                    state = job.state.as_str(),
                    "on-demand migration backfill cancel requested"
                );
                job
            }
        };
        let response = BackfillJobResponse { bucket, job };
        owned_admin_json_response(&path, &cred.secret_key, StatusCode::OK, &response)
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketOnDemandMigrationBackfillHandler {
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = bucket_from_params(&params)?;
        let cred = authorize_for_bucket(&req, AdminAction::GetBucketOnDemandMigrationAction, &bucket).await?;
        let runner = global_backfill_runner().ok_or_else(|| backfill_error(&bucket, BackfillError::RunnerNotInstalled))?;
        let job = runner
            .status(&bucket)
            .await
            .map_err(|err| backfill_error(&bucket, err))?
            .ok_or_else(|| backfill_error(&bucket, BackfillError::NotFound(bucket.clone())))?;
        let response = BackfillJobResponse { bucket, job };
        owned_admin_json_response(req.uri().path(), &cred.secret_key, StatusCode::OK, &response)
    }
}

#[derive(Clone, Copy)]
pub(super) enum BucketMigrationRead {
    Config,
    Status,
    Backfill,
}

pub(super) struct CancelBucketBackfillV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CancelBucketBackfillRequest {
    run_id: Uuid,
    #[serde(default, deserialize_with = "super::bucket_settings_v5::present_value")]
    request_id: Option<String>,
}

#[async_trait::async_trait]
impl Operation for CancelBucketBackfillV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        use super::mutation_receipt_v5::{Admission, Request};
        use crate::on_demand_migration::host::OdmStorageError;
        use rustfs_s3_types::s3_error;

        let bucket = bucket_from_params(&params)?;
        let credential = authorize_migration(&req, AdminAction::SetBucketOnDemandMigrationAction, &bucket).await?;
        let CancelBucketBackfillRequest { run_id, request_id } = super::admin_v5::read_json_body(&mut req).await?;
        if run_id.is_nil() {
            return Err(s3_error!(InvalidArgument, "runId must identify a backfill run"));
        }
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let snapshot = BucketSettingsSnapshot::read(store.clone(), &bucket)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        let target = (&bucket, row.bucket_incarnation_id, run_id);
        let receipt = Request::for_owner(&req, "CancelBucketBackfill", request_id.as_deref(), &target, || {
            Ok(super::operation_claims_v5::credential_digest(&credential))
        })?;
        if let Some(job) = receipt.lookup(&store).await? {
            return bucket_backfill_response(&bucket, row.bucket_incarnation_id, job);
        }
        let stale = || {
            custom_error(
                "BackfillRunChanged",
                StatusCode::CONFLICT,
                "The current backfill run has changed".to_string(),
            )
        };
        let (_, updated_at) = row.on_demand_migration_config().ok_or_else(stale)?;
        let runner = global_backfill_runner().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let permit = match receipt.begin(&store).await? {
            Admission::Fresh(permit) => permit,
            Admission::Replay(job) => return bucket_backfill_response(&bucket, row.bucket_incarnation_id, job),
        };
        let job = runner
            .cancel_run(&bucket, row.bucket_incarnation_id, run_id, updated_at)
            .await
            .map_err(|err| match err {
                BackfillError::Conflict(_)
                | BackfillError::LeaseBusy(_)
                | BackfillError::NotFound(_)
                | BackfillError::Storage(OdmStorageError::BucketNotFound(_) | OdmStorageError::PreconditionFailed) => stale(),
                _ => s3_error!(ServiceUnavailable),
            })?;
        let result = public_migration_backfill(&job)?;
        permit.finish(&result).await?;
        bucket_backfill_response(&bucket, row.bucket_incarnation_id, result)
    }
}

fn bucket_backfill_response(bucket: &str, incarnation_id: Uuid, job: serde_json::Value) -> S3Result<AdminResponse> {
    crate::admin::utils::owned_json_response(
        StatusCode::OK,
        &serde_json::json!({
            "name": format!("buckets/{bucket}/backfill"),
            "bucketIncarnationId": incarnation_id,
            "job": job,
        }),
    )
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum MigrationStatusView {
    #[default]
    Basic,
    Management,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MigrationStatusQuery {
    #[serde(default)]
    view: MigrationStatusView,
}

fn public_migration_config(config: &OnDemandMigrationConfig) -> S3Result<serde_json::Value> {
    let mut config = config.redacted();
    config.source.credentials = None;
    config.source.gcs = None;
    if let Some(azure) = config.source.azure.as_mut() {
        azure.account_key = None;
        azure.sas_token = None;
    }
    serde_json::to_value(config).map_err(|_| rustfs_s3_types::s3_error!(InternalError))
}

fn public_migration_backfill(job: &BackfillCheckpoint) -> S3Result<serde_json::Value> {
    Ok(serde_json::json!({
        "runId": job.job_id,
        "state": job.state,
        "prefix": job.prefix,
        "dryRun": job.dry_run,
        "listed": job.listed.to_string(),
        "enqueued": job.enqueued.to_string(),
        "pulled": job.pulled.to_string(),
        "skippedExisting": job.skipped_existing.to_string(),
        "failed": job.failed.to_string(),
        "bytes": job.bytes.to_string(),
        "startedAt": format_updated_at(job.started_at)?,
        "updatedAt": format_updated_at(job.updated_at)?,
        "lastError": job.last_error.as_ref().map(|error| -> S3Result<_> {
            Ok(serde_json::json!({"class": error.class, "at": format_updated_at(error.at)?}))
        }).transpose()?,
    }))
}

fn public_migration_counters(counters: RuntimeCounters) -> serde_json::Value {
    fn counts(values: BTreeMap<String, u64>) -> BTreeMap<String, String> {
        values.into_iter().map(|(key, count)| (key, count.to_string())).collect()
    }

    let latency = counters.source_latency;
    serde_json::json!({
        "requestsTotal": counters.requests_total.into_iter().map(|(key, values)| (key, counts(values))).collect::<BTreeMap<_, _>>(),
        "pulledBytesTotal": counters.pulled_bytes_total.to_string(),
        "pulledObjectsTotal": counts(counters.pulled_objects_total),
        "pullFailuresTotal": counts(counters.pull_failures_total),
        "sourceLatency": {
            "buckets": latency.buckets.into_iter().map(|bucket| serde_json::json!({
                "leMs": bucket.le_ms.to_string(),
                "count": bucket.count.to_string(),
            })).collect::<Vec<_>>(),
            "count": latency.count.to_string(),
            "sumMs": latency.sum_ms.to_string(),
        },
    })
}

#[async_trait::async_trait]
impl Operation for BucketMigrationRead {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        use crate::admin::utils::owned_json_response;
        use rustfs_s3_types::s3_error;
        use serde_json::json;

        let query = req.uri().query();
        let view = if matches!(self, Self::Status) {
            super::pagination_v5::parse_query::<MigrationStatusQuery>(query)?.view
        } else {
            if query.is_some_and(|query| !query.is_empty()) {
                return Err(s3_error!(InvalidArgument));
            }
            MigrationStatusView::Basic
        };
        let bucket = bucket_from_params(&params)?;
        authorize_migration(&req, AdminAction::GetBucketOnDemandMigrationAction, &bucket).await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let snapshot = BucketSettingsSnapshot::read(store, &bucket)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable, "bucket migration metadata unavailable"))?;
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        let config = row
            .on_demand_migration_config()
            .map(|(bytes, updated_at)| {
                OnDemandMigrationConfig::from_json(bytes)
                    .map(|config| (config, updated_at))
                    .map_err(|_| s3_error!(ServiceUnavailable, "bucket migration configuration unreadable"))
            })
            .transpose()?;
        let config_ref = config.as_ref().map(|(config, updated_at)| (config, *updated_at));
        let configuration = || changes_v5::current_configuration(row, config_ref.map(|(config, _)| config));
        if matches!(self, Self::Config) {
            return owned_json_response(StatusCode::OK, &configuration()?);
        }

        let backfill = if let (Some(runner), Some((_, updated_at))) = (global_backfill_runner(), config_ref) {
            runner
                .status(&bucket)
                .await
                .map_err(|err| backfill_error(&bucket, err))?
                .filter(|job| job.config_updated_at == updated_at)
        } else {
            None
        };
        let status_etag = changes_v5::status_etag(row, backfill.as_ref(), module_enabled());
        let backfill = backfill.as_ref().map(public_migration_backfill).transpose()?;
        if matches!(self, Self::Backfill) {
            let job = backfill.ok_or_else(|| s3_error!(NoSuchResource, "no backfill for the current migration configuration"))?;
            return bucket_backfill_response(&bucket, row.bucket_incarnation_id, job);
        }

        let runtime = config_ref.and_then(|(config, _)| {
            OnDemandMigrationSys::get()
                .state(&bucket)
                .and_then(|state| state.filter_incarnation(row.bucket_incarnation_id))
                .filter(|state| state.config() == config)
                .map(|state| state.snapshot())
        });
        let status = bucket_status(config_ref, runtime, module_enabled())?;
        let mut response = json!({
            "name": format!("buckets/{bucket}/migrationStatus"),
            "etag":status_etag,
            "bucketIncarnationId": row.bucket_incarnation_id,
            "configured": status.configured,
            "enabled": status.enabled,
            "moduleEnabled": status.module_enabled,
            "provider": status.provider,
            "endpointHost": status.endpoint_host,
            "breaker": status.breaker.map(|breaker| json!({"state": breaker.state, "openedAt": breaker.opened_at})),
            "counters": status.counters.map(public_migration_counters),
            "lastSourceError": status.last_source_error,
            "inflightPulls": status.inflight_pulls.to_string(),
            "queueDepth": status.queue_depth.to_string(),
            "updatedAt": status.updated_at,
            "backfill": backfill,
        });
        if matches!(view, MigrationStatusView::Management) {
            response["migration"] = configuration()?;
        }
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Uri;

    /// `matchit::Params` cannot be built by hand; route a sample path the way
    /// the admin router does.
    pub(super) fn bucket_router() -> matchit::Router<()> {
        let mut router = matchit::Router::new();
        router.insert("/{bucket}", ()).expect("bucket route");
        router
    }

    /// Wire fixtures shared with the `rustfs-madmin` client tests: both sides
    /// must reproduce these bytes exactly.
    const SET_REQUEST_FIXTURE: &str = include_str!("../../../../crates/madmin/fixtures/on_demand_migration/set_request.json");
    const SET_RESPONSE_FIXTURE: &str = include_str!("../../../../crates/madmin/fixtures/on_demand_migration/set_response.json");
    const GET_RESPONSE_FIXTURE: &str = include_str!("../../../../crates/madmin/fixtures/on_demand_migration/get_response.json");
    const STATUS_FIXTURE: &str = include_str!("../../../../crates/madmin/fixtures/on_demand_migration/status.json");
    const STATUS_WITH_BACKFILL_FIXTURE: &str =
        include_str!("../../../../crates/madmin/fixtures/on_demand_migration/status_with_backfill.json");
    const BACKFILL_JOB_FIXTURE: &str = include_str!("../../../../crates/madmin/fixtures/on_demand_migration/backfill_job.json");

    #[test]
    fn v5_migration_reads_omit_credentials_and_checkpoint_resume_data() {
        let config = OnDemandMigrationConfig::from_json(SET_REQUEST_FIXTURE.as_bytes()).unwrap();
        assert!(config.source.credentials.is_some());
        let public = public_migration_config(&config).unwrap();
        assert!(public["source"]["credentials"].is_null());
        assert_eq!(public["source"]["bucket"], config.source.bucket.as_str());

        let mut fixture: serde_json::Value = serde_json::from_str(BACKFILL_JOB_FIXTURE).unwrap();
        fixture["job"]["continuation_token"] = serde_json::json!("private-resume-token");
        fixture["job"]["last_key"] = serde_json::json!("private-source-key");
        fixture["job"]["bytes"] = serde_json::json!(u64::MAX);
        let checkpoint = BackfillCheckpoint::from_json(&serde_json::to_vec(&fixture["job"]).unwrap()).unwrap();
        let public = public_migration_backfill(&checkpoint).unwrap();
        assert_eq!(public["bytes"], u64::MAX.to_string());
        assert_eq!(public["runId"], checkpoint.job_id.to_string());
        assert!(public.get("continuationToken").is_none());
        assert!(public.get("lastKey").is_none());
        assert!(!public.to_string().contains("private-"));
    }

    const FIXTURE_UPDATED_AT: &str = "2026-09-02T10:00:00Z";

    fn fixture_config() -> OnDemandMigrationConfig {
        OnDemandMigrationConfig::from_json(SET_REQUEST_FIXTURE.trim().as_bytes()).expect("fixture config parses")
    }

    #[test]
    fn parse_config_rejects_empty_body_unknown_fields_and_malformed_json() {
        assert_eq!(parse_config(b"").unwrap_err().code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(parse_config(b"{").unwrap_err().code(), &S3ErrorCode::InvalidArgument);

        let unknown =
            br#"{"source":{"provider":"s3","endpoint":"https://s.example","region":"us-east-1","bucket":"b"},"bogus":1}"#;
        let err = parse_config(unknown).unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert!(
            err.message().unwrap_or_default().contains("bogus"),
            "message must name the offending field"
        );

        assert!(parse_config(SET_REQUEST_FIXTURE.trim().as_bytes()).is_ok());
    }

    #[test]
    fn set_request_fixture_is_the_plaintext_wire_shape() {
        let config = fixture_config();
        assert_eq!(
            config.source.credentials.as_ref().map(|c| c.secret_key.as_str()),
            Some("sourceSecretKey123")
        );
        // A client sends the exact bytes the server re-serializes: the fixture is canonical.
        let reserialized = String::from_utf8(config.to_json().expect("serialize")).expect("utf-8");
        assert_eq!(reserialized, SET_REQUEST_FIXTURE.trim());
    }

    #[test]
    fn set_response_matches_madmin_golden_fixture() {
        let response = SetBucketOnDemandMigrationResponse {
            bucket: "photos".to_string(),
            dry_run: false,
            config: fixture_config().redacted(),
            updated_at: Some(FIXTURE_UPDATED_AT.to_string()),
            probe: ProbeSummary {
                reachable: true,
                listable: true,
                sample_key: Some("photos/2024/01.jpg".to_string()),
            },
        };
        let json = serde_json::to_string(&response).expect("serialize");
        assert_eq!(json, SET_RESPONSE_FIXTURE.trim());
        assert!(!json.contains("sourceSecretKey123"), "responses must never echo the secret key");
        assert!(json.contains(r#""secret_key":"REDACTED""#));
    }

    #[test]
    fn get_response_matches_madmin_golden_fixture() {
        let response = GetBucketOnDemandMigrationResponse {
            bucket: "photos".to_string(),
            config: fixture_config().redacted(),
            updated_at: FIXTURE_UPDATED_AT.to_string(),
        };
        assert_eq!(serde_json::to_string(&response).expect("serialize"), GET_RESPONSE_FIXTURE.trim());
    }

    /// The runtime snapshot the ecstore golden test (`snapshot_matches_golden_json`)
    /// produces, as this node would hand it to the status route.
    fn fixture_runtime_snapshot() -> OdmBucketSnapshot {
        let fixture: serde_json::Value = serde_json::from_str(STATUS_FIXTURE.trim()).expect("status fixture parses");
        let counters = &fixture["counters"];
        let snapshot = serde_json::json!({
            "bucket": "photos",
            "provider": fixture["provider"],
            "endpoint_host": fixture["endpoint_host"],
            "applied_at": FIXTURE_UPDATED_AT,
            "client_error": null,
            "negative_cache_entries": 0,
            "inflight_keys": 1,
            "max_concurrent_pulls": 8,
            "stats": {
                "requests_total": counters["requests_total"],
                "pulled_bytes_total": counters["pulled_bytes_total"],
                "pulled_objects_total": counters["pulled_objects_total"],
                "pull_failures_total": counters["pull_failures_total"],
                "inflight_pulls": fixture["inflight_pulls"],
                "queue_depth": fixture["queue_depth"],
                "source_latency": counters["source_latency"],
                "last_source_error": fixture["last_source_error"],
                "breaker_state": fixture["breaker"]["state"],
            }
        });
        serde_json::from_value(snapshot).expect("runtime snapshot decodes")
    }

    #[test]
    fn status_matches_madmin_golden_fixture() {
        let config = fixture_config();
        let updated_at = OffsetDateTime::from_unix_timestamp(1_788_343_200).expect("timestamp");
        let status = bucket_status(Some((&config, updated_at)), Some(fixture_runtime_snapshot()), true).expect("status");
        let json = serde_json::to_string(&status).expect("serialize");
        assert_eq!(json, STATUS_FIXTURE.trim());
        assert!(json.contains(r#""served_by_source_ratio":null"#), "the ratio field is present as null");
        assert!(status.backfill.is_none(), "a bucket without a job carries no summary");
    }

    #[test]
    fn status_without_runtime_state_describes_the_config_and_nulls_the_runtime() {
        let config = fixture_config();
        let updated_at = OffsetDateTime::from_unix_timestamp(1_788_343_200).expect("timestamp");
        let status = bucket_status(Some((&config, updated_at)), None, false).expect("status");
        assert_eq!(
            serde_json::to_value(&status).expect("serialize"),
            serde_json::json!({
                "configured": true,
                "enabled": true,
                "module_enabled": false,
                "provider": "minio",
                "endpoint_host": "source.example.com",
                "breaker": null,
                "counters": null,
                "last_source_error": null,
                "inflight_pulls": 0,
                "queue_depth": 0,
                "served_by_source_ratio": null,
                "updated_at": FIXTURE_UPDATED_AT,
            })
        );

        let status = bucket_status(None, None, true).expect("status");
        assert_eq!(
            serde_json::to_value(&status).expect("serialize"),
            serde_json::json!({
                "configured": false,
                "enabled": false,
                "module_enabled": true,
                "provider": null,
                "endpoint_host": null,
                "breaker": null,
                "counters": null,
                "last_source_error": null,
                "inflight_pulls": 0,
                "queue_depth": 0,
                "served_by_source_ratio": null,
                "updated_at": null,
            })
        );
    }

    #[test]
    fn config_endpoint_host_matches_the_runtime_host_rule() {
        let mut config = fixture_config();
        assert_eq!(config_endpoint_host(&config).as_deref(), Some("source.example.com"));
        config.source.endpoint = Some("https://Bucket.S3.Example:9000/base".to_string());
        assert_eq!(config_endpoint_host(&config).as_deref(), Some("bucket.s3.example"));
    }

    pub(super) fn fixture_job() -> BackfillCheckpoint {
        let value: serde_json::Value = serde_json::from_str(BACKFILL_JOB_FIXTURE.trim()).expect("fixture parses");
        BackfillCheckpoint::from_json(value["job"].to_string().as_bytes()).expect("fixture job decodes")
    }

    #[test]
    fn backfill_job_response_matches_madmin_golden_fixture() {
        let response = BackfillJobResponse {
            bucket: "photos".to_string(),
            job: fixture_job(),
        };
        assert_eq!(serde_json::to_string(&response).expect("serialize"), BACKFILL_JOB_FIXTURE.trim());
    }

    #[test]
    fn status_with_backfill_summary_matches_madmin_golden_fixture() {
        let config = fixture_config();
        let updated_at = OffsetDateTime::from_unix_timestamp(1_788_343_200).expect("timestamp");
        let mut status = bucket_status(Some((&config, updated_at)), Some(fixture_runtime_snapshot()), true).expect("status");
        status.backfill = Some(BackfillSummary::from_checkpoint(&fixture_job()).expect("summary"));
        assert_eq!(serde_json::to_string(&status).expect("serialize"), STATUS_WITH_BACKFILL_FIXTURE.trim());
    }

    #[test]
    fn backfill_request_defaults_validates_skip_existing_and_rejects_unknown_fields() {
        assert_eq!(parse_backfill_request(b"").expect("empty body"), BackfillRequest::default());
        assert_eq!(parse_backfill_request(b"  \n").expect("blank body"), BackfillRequest::default());
        assert_eq!(parse_backfill_request(b"{}").expect("empty object"), BackfillRequest::default());
        let full = parse_backfill_request(br#"{"prefix":"photos/","skip_existing":"etag_or_size","dry_run":true}"#)
            .expect("full request");
        assert_eq!(
            full,
            BackfillRequest {
                prefix: Some("photos/".to_string()),
                skip_existing: SkipExisting::EtagOrSize,
                dry_run: true,
            }
        );
        assert_eq!(
            parse_backfill_request(br#"{"prefix":""}"#).expect("empty prefix").prefix,
            None,
            "an empty prefix means no prefix"
        );
        let err = parse_backfill_request(br#"{"skip_existing":"never"}"#).unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert!(err.message().unwrap_or_default().contains("etag_or_size"));
        let err = parse_backfill_request(br#"{"bogus":1}"#).unwrap_err();
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert!(err.message().unwrap_or_default().contains("bogus"));
    }

    #[test]
    fn backfill_op_requires_start_or_cancel() {
        let request = |uri: &'static str| {
            crate::admin::operation::test_support::TestRequest::new(Method::POST, Uri::from_static(uri))
                .headers(http::HeaderMap::new())
                .extensions(http::Extensions::new())
                .body(Body::empty())
                .build()
        };
        assert_eq!(
            backfill_op(&request("/rustfs/admin/v3/on-demand-migration/b/backfill?op=start")).expect("start"),
            BackfillOp::Start
        );
        assert_eq!(
            backfill_op(&request("/rustfs/admin/v3/on-demand-migration/b/backfill?op=cancel")).expect("cancel"),
            BackfillOp::Cancel
        );
        for uri in [
            "/rustfs/admin/v3/on-demand-migration/b/backfill",
            "/rustfs/admin/v3/on-demand-migration/b/backfill?op=pause",
            "/rustfs/admin/v3/on-demand-migration/b/backfill?op=START",
        ] {
            assert_eq!(backfill_op(&request(uri)).unwrap_err().code(), &S3ErrorCode::InvalidArgument, "{uri}");
        }
    }

    #[test]
    fn backfill_errors_map_to_conflict_not_found_and_config_codes() {
        let running = backfill_error(
            "b",
            BackfillError::AlreadyRunning {
                bucket: "b".to_string(),
                job_id: fixture_job().job_id,
                owner: "node-a:9000".to_string(),
            },
        );
        assert_eq!(running.status_code(), Some(StatusCode::CONFLICT));
        assert_eq!(running.code(), &S3ErrorCode::Custom(ERR_CODE_BACKFILL_RUNNING.into()));
        assert!(running.message().unwrap_or_default().contains("node-a:9000"));

        let busy = backfill_error("b", BackfillError::LeaseBusy("b".to_string()));
        assert_eq!(busy.status_code(), Some(StatusCode::CONFLICT));

        let missing = backfill_error("b", BackfillError::NotFound("b".to_string()));
        assert_eq!(missing.status_code(), Some(StatusCode::NOT_FOUND));
        assert_eq!(missing.code(), &S3ErrorCode::Custom(ERR_CODE_NO_SUCH_BACKFILL_JOB.into()));

        let unconfigured = backfill_error("b", BackfillError::NotConfigured("b".to_string()));
        assert_eq!(unconfigured.code(), &S3ErrorCode::Custom(ERR_CODE_NO_SUCH_CONFIGURATION.into()));

        let unavailable = backfill_error("b", BackfillError::Unavailable("b".to_string()));
        assert_eq!(unavailable.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(unavailable.code(), &S3ErrorCode::Custom(ERR_CODE_MODULE_DISABLED.into()));

        let broken = backfill_error("b", BackfillError::UnsupportedFormatVersion { found: 9, supported: 1 });
        assert_eq!(broken.code(), &S3ErrorCode::InternalError);
    }

    #[test]
    fn updated_at_uses_rfc3339_utc() {
        let ts = OffsetDateTime::from_unix_timestamp(1_788_343_200).expect("timestamp");
        assert_eq!(format_updated_at(ts).expect("format"), FIXTURE_UPDATED_AT);
    }

    #[test]
    fn source_client_spec_maps_provider_path_style_credentials_and_timeouts() {
        let config = fixture_config();
        let spec = source_client_spec(&config);

        assert_eq!(spec.endpoint, "https://source.example.com:9000");
        assert_eq!(spec.region, "us-east-1");
        assert_eq!(spec.bucket, "legacy-photos");
        assert_eq!(spec.source_prefix.as_deref(), Some("photos/"));
        assert_eq!(spec.provider, SourceProvider::Minio);
        assert_eq!(spec.path_style, RemotePathStyle::Auto);
        let credentials = spec.credentials.as_ref().expect("credentials mapped");
        assert_eq!(credentials.access_key, "AKIASOURCE");
        assert_eq!(credentials.secret_key, "sourceSecretKey123");
        assert_eq!(credentials.session_token, None);
        assert_eq!(spec.timeouts.connect, Duration::from_millis(5000));
        assert_eq!(spec.timeouts.read, Duration::from_millis(15_000));
        assert_eq!(spec.bandwidth_limit, None);

        let mut virtual_host = config.clone();
        virtual_host.source.path_style = PathStyle::Virtual;
        virtual_host.policy.bandwidth_limit_bytes_per_sec = Some(1 << 20);
        let spec = source_client_spec(&virtual_host);
        assert_eq!(spec.path_style, RemotePathStyle::VirtualHost);
        assert_eq!(spec.bandwidth_limit, NonZeroU64::new(1 << 20));

        let mut anonymous = config;
        anonymous.source.credentials = None;
        assert!(source_client_spec(&anonymous).credentials.is_none());
    }

    #[test]
    fn probe_error_names_only_the_error_class() {
        let err = probe_error(&SourceError::Connect(
            "dispatch failure: GET https://AKIASOURCE:sourceSecretKey123@source.example.com:9000/legacy-photos".to_string(),
        ));
        assert_eq!(err.code(), &S3ErrorCode::Custom(ERR_CODE_SOURCE_UNREACHABLE.into()));
        assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
        let message = err.message().unwrap_or_default();
        assert_eq!(message, "source bucket probe failed: connect");
        assert!(!message.contains("sourceSecretKey123"));
        assert!(!message.contains("source.example.com"));

        let denied = probe_error(&SourceError::AccessDenied);
        assert_eq!(denied.message(), Some("source bucket probe failed: access_denied"));
    }

    #[test]
    fn missing_credentials_is_a_400_naming_the_field() {
        let err = client_build_error(RemoteS3ClientError::MissingCredentials);
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert!(err.message().unwrap_or_default().contains("source.credentials"));
    }

    #[test]
    fn backend_not_compiled_is_distinct_from_invalid_credentials() {
        let err = client_build_error(RemoteS3ClientError::BackendNotCompiled("gcs_native"));
        assert_eq!(err.code(), &S3ErrorCode::Custom(ERR_CODE_BACKEND_NOT_COMPILED.into()));
        assert_eq!(err.status_code(), Some(StatusCode::NOT_IMPLEMENTED));
        assert!(err.message().unwrap_or_default().contains("gcs feature"));
    }

    #[test]
    fn module_switch_defaults_on_and_reads_the_env() {
        temp_env::with_var(ENV_ON_DEMAND_MIGRATION_ENABLED, None::<&str>, || assert!(module_enabled()));
        temp_env::with_var(ENV_ON_DEMAND_MIGRATION_ENABLED, Some("true"), || assert!(module_enabled()));
        temp_env::with_var(ENV_ON_DEMAND_MIGRATION_ENABLED, Some("false"), || assert!(!module_enabled()));
    }

    #[test]
    fn dry_run_query_requires_a_literal_true() {
        let request = |uri: &'static str| {
            crate::admin::operation::test_support::TestRequest::new(Method::PUT, Uri::from_static(uri))
                .headers(http::HeaderMap::new())
                .extensions(http::Extensions::new())
                .body(Body::empty())
                .build()
        };
        assert!(is_dry_run(&request("/rustfs/admin/v3/on-demand-migration/b?dry-run=true")));
        assert!(is_dry_run(&request("/rustfs/admin/v3/on-demand-migration/b?dry-run=TRUE")));
        assert!(!is_dry_run(&request("/rustfs/admin/v3/on-demand-migration/b?dry-run=1")));
        assert!(!is_dry_run(&request("/rustfs/admin/v3/on-demand-migration/b")));
    }

    #[cfg(not(feature = "license"))]
    #[test]
    fn license_gate_always_passes_without_the_license_feature() {
        assert!(license_gate(None).is_ok());
    }

    /// Strict builds refuse writes until a license is installed; the mapping
    /// is the one the object zip download uses.
    #[cfg(feature = "license")]
    #[test]
    #[serial_test::serial]
    fn license_gate_rejects_writes_without_a_license() {
        let err = license_gate(None).expect_err("strict build without a license must refuse");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[tokio::test]
    async fn handlers_reject_requests_without_credentials_before_touching_storage() {
        let request = |method: Method, uri: &'static str| {
            crate::admin::operation::test_support::TestRequest::new(method, Uri::from_static(uri))
                .headers(http::HeaderMap::new())
                .extensions(http::Extensions::new())
                .body(Body::empty())
                .build()
        };
        let router = bucket_router();
        let params = router.at("/photos").expect("route matches").params;
        let handlers: [(&dyn Operation, Method, &'static str); 7] = [
            (
                &UpdateBucketMigrationV5Handler,
                Method::PATCH,
                "/rustfs/admin/v5/buckets/photos/migration?updateMask=enabled",
            ),
            (
                &ResetBucketMigrationV5Handler,
                Method::POST,
                "/rustfs/admin/v5/buckets/photos/migration:reset",
            ),
            (
                &StartBucketBackfillV5Handler,
                Method::POST,
                "/rustfs/admin/v5/buckets/photos/backfill:start",
            ),
            (
                &SetBucketOnDemandMigrationHandler {},
                Method::PUT,
                "/rustfs/admin/v3/on-demand-migration/photos",
            ),
            (
                &GetBucketOnDemandMigrationHandler {},
                Method::GET,
                "/rustfs/admin/v3/on-demand-migration/photos",
            ),
            (
                &DeleteBucketOnDemandMigrationHandler {},
                Method::DELETE,
                "/rustfs/admin/v3/on-demand-migration/photos",
            ),
            (
                &GetBucketOnDemandMigrationStatusHandler {},
                Method::GET,
                "/rustfs/admin/v3/on-demand-migration/photos/status",
            ),
        ];
        for (handler, method, uri) in handlers {
            let err = handler
                .call(request(method, uri), params.clone())
                .await
                .expect_err("a request without credentials must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            assert_eq!(err.message(), Some("get cred failed"));
        }
    }

    #[tokio::test]
    async fn handlers_reject_an_empty_bucket_path_param() {
        let request =
            crate::admin::operation::test_support::TestRequest::new(Method::GET, "/rustfs/admin/v3/on-demand-migration/")
                .headers(http::HeaderMap::new())
                .extensions(http::Extensions::new())
                .body(Body::empty())
                .build();
        let err = GetBucketOnDemandMigrationHandler {}
            .call(request, Params::new())
            .await
            .expect_err("an empty bucket must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("bucket name is required"));
    }
}

/// Store-backed coverage: one `TestECStoreEnv` per test binary is the rule
/// (ambient globals), so every scenario runs from a single test body.
#[cfg(all(test, not(feature = "license")))]
mod store_tests {
    use super::*;
    use crate::admin::runtime_sources::{NotificationSystemInterface, publish_test_app_context};
    use crate::admin::storage_api::NotificationSys;
    use crate::admin::storage_api::runtime_sources::ECStore;
    use http::{Extensions, HeaderMap, Uri};
    use http_body_util::BodyExt as _;
    use rustfs_iam::store::{Store as _, UserType};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use serde_json::Value;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const ROOT_ACCESS_KEY: &str = "ODMADMINROOT";
    const ROOT_SECRET_KEY: &str = "odmAdminRootSecret123";
    const READER_ACCESS_KEY: &str = "odmreader";
    const READER_SECRET_KEY: &str = "odmReaderSecret123";
    const SCOPED_READER_ACCESS_KEY: &str = "odmscopedreader";
    const SCOPED_READER_SECRET_KEY: &str = "odmScopedReaderSecret123";
    const DENY_READER_ACCESS_KEY: &str = "odmdenyreader";
    const DENY_READER_SECRET_KEY: &str = "odmDenyReaderSecret123";
    const BUCKET: &str = "photos";
    const SOURCE_BUCKET: &str = "legacy-photos";

    fn admin_request(method: Method, uri: String, body: Vec<u8>, access_key: &str, secret_key: &str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(method, Uri::try_from(uri).expect("valid uri"))
            .headers(HeaderMap::new())
            .extensions(Extensions::new())
            .body(Body::from(body))
            .credentials(access_key, secret_key, None)
            .build()
    }

    fn root_request(method: Method, uri: String, body: Vec<u8>) -> AdminRequest {
        admin_request(method, uri, body, ROOT_ACCESS_KEY, ROOT_SECRET_KEY)
    }

    fn bucket_router() -> matchit::Router<()> {
        super::tests::bucket_router()
    }

    fn bucket_params(router: &matchit::Router<()>) -> Params<'_, 'static> {
        router.at(concat!("/", "photos")).expect("route matches").params
    }

    fn config_uri(query: &str) -> String {
        format!("/rustfs/admin/v3/on-demand-migration/{BUCKET}{query}")
    }

    fn config_json(endpoint: &str) -> Vec<u8> {
        serde_json::json!({
            "source": {
                "provider": "minio",
                "endpoint": endpoint,
                "region": "us-east-1",
                "bucket": SOURCE_BUCKET,
                "credentials": {"access_key": "AKIASOURCE", "secret_key": "sourceSecretKey123"}
            },
            "policy": {"source_timeout": {"connect_ms": 500, "first_byte_ms": 2000, "idle_ms": 2000}}
        })
        .to_string()
        .into_bytes()
    }

    async fn response_json(response: AdminResponse) -> (StatusCode, Value) {
        let (status, _, body) = response.into_parts();
        let bytes = body.collect().await.expect("collect body").to_bytes();
        let value = serde_json::from_slice(&bytes).expect("json body");
        (status, value)
    }

    async fn get_config() -> Result<(StatusCode, Value), S3Error> {
        let router = bucket_router();
        let response = GetBucketOnDemandMigrationHandler {}
            .call(root_request(Method::GET, config_uri(""), Vec::new()), bucket_params(&router))
            .await?;
        Ok(response_json(response).await)
    }

    fn assert_status_switches(status: &Value, configured: bool, enabled: bool, module_enabled: bool) {
        assert_eq!(status["configured"], Value::Bool(configured), "{status}");
        assert_eq!(status["enabled"], Value::Bool(enabled), "{status}");
        assert_eq!(status["module_enabled"], Value::Bool(module_enabled), "{status}");
    }

    async fn status() -> Value {
        let router = bucket_router();
        let response = GetBucketOnDemandMigrationStatusHandler {}
            .call(root_request(Method::GET, config_uri("/status"), Vec::new()), bucket_params(&router))
            .await
            .expect("status is readable");
        response_json(response).await.1
    }

    /// A minimal S3 source: `HEAD /{bucket}` answers 200 and a one-key
    /// `ListObjectsV2` returns `sample_key`; everything else is 404.
    async fn spawn_fake_source(sample_key: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind fake source");
        let addr = listener.local_addr().expect("local addr");
        tokio::spawn(async move {
            for _ in 0..32 {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let mut buffer = Vec::with_capacity(4096);
                let mut chunk = [0u8; 4096];
                loop {
                    if buffer.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                    match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => buffer.extend_from_slice(&chunk[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&buffer);
                let request_line = head.lines().next().unwrap_or_default().to_string();
                let mut parts = request_line.split_whitespace();
                let method = parts.next().unwrap_or_default();
                let target = parts.next().unwrap_or_default();
                let (path, query) = target.split_once('?').unwrap_or((target, ""));
                let bucket_path = format!("/{SOURCE_BUCKET}");
                let is_bucket = path.trim_end_matches('/') == bucket_path;
                let response = if method == "HEAD" && is_bucket {
                    "HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string()
                } else if method == "GET" && is_bucket && query.contains("list-type=2") {
                    let body = format!(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>{SOURCE_BUCKET}</Name><KeyCount>1</KeyCount><MaxKeys>1</MaxKeys><IsTruncated>false</IsTruncated><Contents><Key>{sample_key}</Key><Size>1</Size></Contents></ListBucketResult>"
                    );
                    format!(
                        "HTTP/1.1 200 OK\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    )
                } else {
                    eprintln!("fake source: unmatched request line {request_line:?}");
                    "HTTP/1.1 404 Not Found\r\ncontent-length: 0\r\nconnection: close\r\n\r\n".to_string()
                };
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        format!("http://{addr}")
    }

    /// A loopback port nothing listens on: the probe must fail with `connect`.
    async fn closed_endpoint() -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind probe port");
        let addr = listener.local_addr().expect("local addr");
        drop(listener);
        format!("http://{addr}")
    }

    struct TestNotificationSystemInterface(Arc<NotificationSys>);

    impl NotificationSystemInterface for TestNotificationSystemInterface {
        fn handle(&self) -> Option<Arc<NotificationSys>> {
            Some(self.0.clone())
        }
    }

    async fn seed_reader(iam: &rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>) {
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:GetBucketOnDemandMigration"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("reader policy parses");
        iam.set_policy("odm-reader", policy).await.expect("store reader policy");
        iam.create_user(
            READER_ACCESS_KEY,
            &AddOrUpdateUserReq {
                secret_key: READER_SECRET_KEY.to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create reader");
        iam.policy_db_set(READER_ACCESS_KEY, UserType::Reg, false, "odm-reader")
            .await
            .expect("attach reader policy");

        let scoped_doc = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Action":["admin:GetBucketOnDemandMigration","admin:SetBucketOnDemandMigration"],"Resource":["arn:aws:s3:::{BUCKET}"]}}]}}"#
        );
        let deny_doc = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:GetBucketOnDemandMigration","admin:SetBucketOnDemandMigration"],"Resource":["*"]},{"Effect":"Deny","Action":["admin:GetBucketOnDemandMigration","admin:SetBucketOnDemandMigration"],"Resource":["arn:aws:s3:::victim-bucket"]}]}"#;
        for (user, secret, doc) in [
            (SCOPED_READER_ACCESS_KEY, SCOPED_READER_SECRET_KEY, scoped_doc.as_str()),
            (DENY_READER_ACCESS_KEY, DENY_READER_SECRET_KEY, deny_doc),
        ] {
            let policy = Policy::parse_config(doc.as_bytes()).expect("scoped reader policy parses");
            iam.set_policy(user, policy).await.expect("store scoped reader policy");
            iam.create_user(
                user,
                &AddOrUpdateUserReq {
                    secret_key: secret.to_string(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create scoped reader");
            iam.policy_db_set(user, UserType::Reg, false, user)
                .await
                .expect("attach scoped reader policy");
        }
    }

    async fn build_env(temp: &std::path::Path) -> Arc<ECStore> {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some(ROOT_ACCESS_KEY.to_string()),
            Some(ROOT_SECRET_KEY.to_string()),
        );
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp)
            .disk_count(1)
            .build()
            .await;
        env.make_bucket(BUCKET, false).await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");
        seed_reader(&iam).await;

        // One unreachable peer: `reload_peers` must report it, proving the
        // notification fan-out ran after a successful write.
        let mut notification_system = NotificationSys::new(Default::default()).await;
        notification_system.peer_clients.push(None);
        let context =
            AppContext::with_default_interfaces(Arc::clone(&env.ecstore), iam, Arc::new(rustfs_kms::KmsServiceManager::new()))
                .with_test_notification_system_interface(Arc::new(TestNotificationSystemInterface(Arc::new(
                    notification_system,
                ))));
        publish_test_app_context(Arc::new(context));
        Arc::clone(&env.ecstore)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn admin_api_covers_switch_validation_probe_persistence_and_authorization() {
        let temp = tempfile::tempdir().expect("odm admin test root");
        let _store = build_env(temp.path()).await;
        let router = bucket_router();

        // Module switch off: reads work, writes are refused with the dedicated code.
        temp_env::async_with_vars([(ENV_ON_DEMAND_MIGRATION_ENABLED, Some("false"))], async {
            let err = SetBucketOnDemandMigrationHandler {}
                .call(
                    root_request(Method::PUT, config_uri(""), config_json("https://source.example.com")),
                    bucket_params(&router),
                )
                .await
                .expect_err("PUT must be refused while the module is disabled");
            assert_eq!(err.code(), &S3ErrorCode::Custom(ERR_CODE_MODULE_DISABLED.into()));
            assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));

            let err = get_config().await.expect_err("nothing is configured yet");
            assert_eq!(err.code(), &S3ErrorCode::Custom(ERR_CODE_NO_SUCH_CONFIGURATION.into()));
            assert_eq!(err.status_code(), Some(StatusCode::NOT_FOUND));
            let body = status().await;
            assert_status_switches(&body, false, false, false);
            assert_eq!(body["provider"], Value::Null);
            assert_eq!(body["counters"], Value::Null);
            assert_eq!(body["updated_at"], Value::Null);
        })
        .await;

        temp_env::async_with_vars(
            [
                (ENV_ON_DEMAND_MIGRATION_ENABLED, Some("true")),
                ("RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET", Some("true")),
            ],
            async {
                // Unknown bucket: 404 before any body is read.
                let missing = router.at("/no-such-bucket").expect("route matches").params;
                let err = SetBucketOnDemandMigrationHandler {}
                    .call(
                        root_request(
                            Method::PUT,
                            "/rustfs/admin/v3/on-demand-migration/no-such-bucket".to_string(),
                            config_json("https://source.example.com"),
                        ),
                        missing,
                    )
                    .await
                    .expect_err("unknown bucket must be rejected");
                assert_eq!(err.code(), &S3ErrorCode::NoSuchBucket);

                // Validation failure (empty region) does not persist anything.
                let mut invalid: Value = serde_json::from_slice(&config_json("https://source.example.com")).expect("json");
                invalid["source"]["region"] = Value::String(String::new());
                let err = SetBucketOnDemandMigrationHandler {}
                    .call(
                        root_request(Method::PUT, config_uri(""), invalid.to_string().into_bytes()),
                        bucket_params(&router),
                    )
                    .await
                    .expect_err("invalid config must be rejected");
                assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
                assert!(err.message().unwrap_or_default().contains("region"));
                assert!(get_config().await.is_err(), "a rejected PUT must not persist");

                // Probe failure: 400 with the dedicated code, no secret in the message, nothing persisted.
                let closed = closed_endpoint().await;
                let err = SetBucketOnDemandMigrationHandler {}
                    .call(root_request(Method::PUT, config_uri(""), config_json(&closed)), bucket_params(&router))
                    .await
                    .expect_err("unreachable source must be rejected");
                assert_eq!(err.code(), &S3ErrorCode::Custom(ERR_CODE_SOURCE_UNREACHABLE.into()));
                assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
                let rendered = format!("{err:?}");
                assert!(!rendered.contains("sourceSecretKey123"), "probe errors must not carry the secret");
                assert!(get_config().await.is_err(), "a failed probe must not persist");

                // Dry run: probe succeeds, response is redacted, still nothing persisted.
                let source = spawn_fake_source("photos/2024/01.jpg").await;
                let response = SetBucketOnDemandMigrationHandler {}
                    .call(
                        root_request(Method::PUT, config_uri("?dry-run=true"), config_json(&source)),
                        bucket_params(&router),
                    )
                    .await
                    .expect("dry run succeeds against the fake source");
                let (status_code, body) = response_json(response).await;
                assert_eq!(status_code, StatusCode::OK);
                assert_eq!(body["dry_run"], Value::Bool(true));
                assert_eq!(body["updated_at"], Value::Null);
                assert_eq!(
                    body["probe"],
                    serde_json::json!({"reachable": true, "listable": true, "sample_key": "photos/2024/01.jpg"})
                );
                assert_eq!(body["config"]["source"]["credentials"]["secret_key"], Value::String("REDACTED".into()));
                assert!(get_config().await.is_err(), "a dry run must not persist");

                // Real PUT persists; GET returns the redacted config and the same timestamp.
                let response = SetBucketOnDemandMigrationHandler {}
                    .call(root_request(Method::PUT, config_uri(""), config_json(&source)), bucket_params(&router))
                    .await
                    .expect("PUT succeeds against the fake source");
                let (status_code, body) = response_json(response).await;
                assert_eq!(status_code, StatusCode::OK);
                assert_eq!(body["dry_run"], Value::Bool(false));
                let first_updated_at = body["updated_at"].as_str().expect("updated_at is set").to_string();

                let (status_code, body) = get_config().await.expect("config is readable after PUT");
                assert_eq!(status_code, StatusCode::OK);
                assert_eq!(body["bucket"], Value::String(BUCKET.into()));
                assert_eq!(body["config"]["source"]["credentials"]["secret_key"], Value::String("REDACTED".into()));
                assert_eq!(body["config"]["source"]["credentials"]["access_key"], Value::String("AKIASOURCE".into()));
                assert_eq!(body["updated_at"], Value::String(first_updated_at.clone()));
                let body = status().await;
                assert_status_switches(&body, true, true, true);
                assert_eq!(body["provider"], Value::String("minio".into()));
                assert_eq!(body["endpoint_host"], Value::String("127.0.0.1".into()));
                assert_eq!(body["updated_at"], Value::String(first_updated_at.clone()));
                assert_eq!(body["served_by_source_ratio"], Value::Null, "no per-bucket GET total exists");
                assert_eq!(body["inflight_pulls"], Value::from(0));
                assert_eq!(body["queue_depth"], Value::from(0));

                // A malformed replacement cannot overwrite the saved source.
                let before = metadata_sys::get(BUCKET).await.expect("saved metadata");
                for invalid in [b"not-json".to_vec(), br#"{"source":{"provider":"s3"},"bogus":1}"#.to_vec()] {
                    let err = SetBucketOnDemandMigrationHandler {}
                        .call(root_request(Method::PUT, config_uri(""), invalid), bucket_params(&router))
                        .await
                        .expect_err("malformed replacement must be rejected");
                    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
                    let after = metadata_sys::get(BUCKET).await.expect("saved metadata remains readable");
                    assert_eq!(after.on_demand_migration_config_json, before.on_demand_migration_config_json);
                    assert_eq!(after.on_demand_migration_config_updated_at, before.on_demand_migration_config_updated_at);
                }

                // The peer fan-out ran: the single unreachable peer is reported.
                let context = crate::admin::runtime_sources::current_app_context();
                let err = reload_peers(context.as_deref(), BUCKET)
                    .await
                    .expect_err("an unreachable peer must surface from the reload");
                assert!(err.contains("load_bucket_metadata"), "unexpected reload error: {err}");

                // A second PUT moves the timestamp forward.
                tokio::time::sleep(Duration::from_millis(1100)).await;
                let response = SetBucketOnDemandMigrationHandler {}
                    .call(root_request(Method::PUT, config_uri(""), config_json(&source)), bucket_params(&router))
                    .await
                    .expect("second PUT succeeds");
                let (_, body) = response_json(response).await;
                let second_updated_at = body["updated_at"].as_str().expect("updated_at is set").to_string();
                assert!(second_updated_at > first_updated_at, "{second_updated_at} must follow {first_updated_at}");

                // Read-only principal: GET and status answer, PUT and DELETE are 403.
                let reader_get = GetBucketOnDemandMigrationHandler {}
                    .call(
                        admin_request(Method::GET, config_uri(""), Vec::new(), READER_ACCESS_KEY, READER_SECRET_KEY),
                        bucket_params(&router),
                    )
                    .await
                    .expect("reader may GET");
                assert_eq!(reader_get.into_parts().0, StatusCode::OK);
                let reader_status = GetBucketOnDemandMigrationStatusHandler {}
                    .call(
                        admin_request(Method::GET, config_uri("/status"), Vec::new(), READER_ACCESS_KEY, READER_SECRET_KEY),
                        bucket_params(&router),
                    )
                    .await
                    .expect("reader may read status");
                assert_eq!(reader_status.into_parts().0, StatusCode::OK);
                let err = SetBucketOnDemandMigrationHandler {}
                    .call(
                        admin_request(Method::PUT, config_uri(""), config_json(&source), READER_ACCESS_KEY, READER_SECRET_KEY),
                        bucket_params(&router),
                    )
                    .await
                    .expect_err("reader must not PUT");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
                let err = DeleteBucketOnDemandMigrationHandler {}
                    .call(
                        admin_request(Method::DELETE, config_uri(""), Vec::new(), READER_ACCESS_KEY, READER_SECRET_KEY),
                        bucket_params(&router),
                    )
                    .await
                    .expect_err("reader must not DELETE");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
                assert!(get_config().await.is_ok(), "denied writes must not change the config");

                // A bucket-scoped Allow reaches the configured bucket but not a
                // victim bucket; a broad Allow plus a Deny on the victim ARN also
                // returns AccessDenied before reading bucket metadata.
                let scoped_get = GetBucketOnDemandMigrationHandler {}
                    .call(
                        admin_request(
                            Method::GET,
                            config_uri(""),
                            Vec::new(),
                            SCOPED_READER_ACCESS_KEY,
                            SCOPED_READER_SECRET_KEY,
                        ),
                        bucket_params(&router),
                    )
                    .await
                    .expect("bucket-scoped reader may GET its bucket");
                assert_eq!(scoped_get.into_parts().0, StatusCode::OK);
                let victim_params = router.at("/victim-bucket").expect("victim route matches").params;
                let err = GetBucketOnDemandMigrationHandler {}
                    .call(
                        admin_request(
                            Method::GET,
                            "/rustfs/admin/v3/on-demand-migration/victim-bucket".to_string(),
                            Vec::new(),
                            SCOPED_READER_ACCESS_KEY,
                            SCOPED_READER_SECRET_KEY,
                        ),
                        victim_params,
                    )
                    .await
                    .expect_err("bucket-scoped reader must not read a victim bucket");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

                let deny_get = GetBucketOnDemandMigrationHandler {}
                    .call(
                        admin_request(Method::GET, config_uri(""), Vec::new(), DENY_READER_ACCESS_KEY, DENY_READER_SECRET_KEY),
                        bucket_params(&router),
                    )
                    .await
                    .expect("broad allow still reaches the non-denied bucket");
                assert_eq!(deny_get.into_parts().0, StatusCode::OK);
                let victim_params = router.at("/victim-bucket").expect("victim route matches").params;
                let err = GetBucketOnDemandMigrationHandler {}
                    .call(
                        admin_request(
                            Method::GET,
                            "/rustfs/admin/v3/on-demand-migration/victim-bucket".to_string(),
                            Vec::new(),
                            DENY_READER_ACCESS_KEY,
                            DENY_READER_SECRET_KEY,
                        ),
                        victim_params,
                    )
                    .await
                    .expect_err("Deny on the victim bucket ARN must override the broad Allow");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

                for (caller, secret) in [
                    (SCOPED_READER_ACCESS_KEY, SCOPED_READER_SECRET_KEY),
                    (DENY_READER_ACCESS_KEY, DENY_READER_SECRET_KEY),
                ] {
                    let response = BucketMigrationRead::Config
                        .call(
                            admin_request(
                                Method::GET,
                                format!("/rustfs/admin/v5/buckets/{BUCKET}/migration"),
                                Vec::new(),
                                caller,
                                secret,
                            ),
                            bucket_params(&router),
                        )
                        .await
                        .expect("v5 must honor a grant on the selected bucket");
                    assert_eq!(response.into_parts().0, StatusCode::OK);
                    let cases: [(&dyn Operation, Method, &str); 7] = [
                        (&BucketMigrationRead::Config, Method::GET, "migration"),
                        (&BucketMigrationRead::Status, Method::GET, "migrationStatus"),
                        (&BucketMigrationRead::Backfill, Method::GET, "backfill"),
                        (&UpdateBucketMigrationV5Handler, Method::PATCH, "migration?updateMask=enabled"),
                        (&ResetBucketMigrationV5Handler, Method::POST, "migration:reset"),
                        (&StartBucketBackfillV5Handler, Method::POST, "backfill:start"),
                        (&CancelBucketBackfillV5Handler, Method::POST, "backfill:cancel"),
                    ];
                    for (handler, method, suffix) in cases {
                        let path = format!("/rustfs/admin/v5/buckets/victim-bucket/{suffix}");
                        let err = handler
                            .call(
                                admin_request(method, path, Vec::new(), caller, secret),
                                router.at("/victim-bucket").expect("victim route matches").params,
                            )
                            .await
                            .expect_err("v5 must check the selected bucket before reading metadata or the body");
                        assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{suffix}");
                    }

                    let victim_params = router.at("/victim-bucket").expect("victim route matches").params;
                    let err = DeleteBucketOnDemandMigrationHandler {}
                        .call(
                            admin_request(
                                Method::DELETE,
                                "/rustfs/admin/v3/on-demand-migration/victim-bucket".to_string(),
                                Vec::new(),
                                caller,
                                secret,
                            ),
                            victim_params,
                        )
                        .await
                        .expect_err("scoped or denied SetBucketOnDemandMigration must not mutate victim-bucket");
                    assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
                }

                // DELETE clears, answers 204, and is idempotent.
                let response = DeleteBucketOnDemandMigrationHandler {}
                    .call(root_request(Method::DELETE, config_uri(""), Vec::new()), bucket_params(&router))
                    .await
                    .expect("DELETE succeeds");
                assert_eq!(response.into_parts().0, StatusCode::NO_CONTENT);
                let err = get_config().await.expect_err("config is gone after DELETE");
                assert_eq!(err.code(), &S3ErrorCode::Custom(ERR_CODE_NO_SUCH_CONFIGURATION.into()));
                let metadata = metadata_sys::get(BUCKET).await.expect("bucket metadata");
                assert!(metadata.on_demand_migration_config_json.is_empty());
                assert!(metadata.on_demand_migration_config_updated_at > OffsetDateTime::UNIX_EPOCH);
                let body = status().await;
                assert_status_switches(&body, false, false, true);
                assert_eq!(body["provider"], Value::Null);
                assert_eq!(body["breaker"], Value::Null);
                assert_eq!(body["updated_at"], Value::Null);

                let response = DeleteBucketOnDemandMigrationHandler {}
                    .call(root_request(Method::DELETE, config_uri(""), Vec::new()), bucket_params(&router))
                    .await
                    .expect("a second DELETE is idempotent");
                assert_eq!(response.into_parts().0, StatusCode::NO_CONTENT);
            },
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn unconfigured_bucket_status_skips_stale_backfill_checkpoint() {
        use futures::future::BoxFuture;
        use rustfs_on_demand_migration::backfill::{
            BackfillContext, BackfillContextFactory, BackfillRunner, LocalBackfillObject, install_global_backfill_runner,
        };
        use rustfs_on_demand_migration::{
            BackfillLeaseGuard, BackfillStorage, FencedCheckpointAccess, OdmStorageError, RawCheckpointBytes, StoredConfigBytes,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio_util::sync::CancellationToken;

        struct StaleCheckpointStorage {
            reads: Arc<AtomicUsize>,
            checkpoint_bytes: Vec<u8>,
        }

        impl BackfillStorage for StaleCheckpointStorage {
            fn local_object<'a>(
                &'a self,
                _bucket: &'a str,
                _key: &'a str,
            ) -> BoxFuture<'a, Result<Option<LocalBackfillObject>, OdmStorageError>> {
                Box::pin(async { Ok(None) })
            }

            fn config_bytes<'a>(&'a self, _bucket: &'a str) -> BoxFuture<'a, Result<Option<StoredConfigBytes>, OdmStorageError>> {
                Box::pin(async { Ok(None) })
            }

            fn read_checkpoint_raw<'a>(
                &'a self,
                bucket: &'a str,
            ) -> BoxFuture<'a, Result<Option<RawCheckpointBytes>, OdmStorageError>> {
                let bucket = bucket.to_string();
                let reads = Arc::clone(&self.reads);
                let bytes = self.checkpoint_bytes.clone();
                Box::pin(async move {
                    if bucket == BUCKET {
                        reads.fetch_add(1, Ordering::SeqCst);
                        return Ok(Some((bytes, Some("stale-etag".to_string()))));
                    }
                    Ok(None)
                })
            }

            fn acquire_lease_lock<'a>(
                &'a self,
                bucket: &'a str,
                _timeout: Option<Duration>,
            ) -> BoxFuture<'a, Result<BackfillLeaseGuard, BackfillError>> {
                let bucket = bucket.to_string();
                Box::pin(async move { Err(BackfillError::LeaseBusy(bucket)) })
            }

            fn bucket_incarnation_id_from_disk<'a>(
                &'a self,
                _bucket: &'a str,
            ) -> BoxFuture<'a, Result<uuid::Uuid, OdmStorageError>> {
                Box::pin(async { Ok(uuid::Uuid::new_v4()) })
            }

            fn acquire_bucket_incarnation_fence<'a>(
                &'a self,
                _bucket: &'a str,
                _incarnation_id: uuid::Uuid,
                _config_revision: Option<OffsetDateTime>,
            ) -> BoxFuture<'a, Result<Box<dyn FencedCheckpointAccess>, OdmStorageError>> {
                Box::pin(async { Err(OdmStorageError::other("unused in status test")) })
            }

            fn background_cancel_token(&self) -> Option<CancellationToken> {
                None
            }

            fn local_node_name(&self) -> BoxFuture<'static, String> {
                Box::pin(async { "node-test".to_string() })
            }
        }

        struct EmptyContextFactory;

        impl BackfillContextFactory for EmptyContextFactory {
            fn context(&self, _bucket: &str) -> Option<Arc<dyn BackfillContext>> {
                None
            }

            fn buckets(&self) -> Vec<String> {
                Vec::new()
            }
        }

        let temp = tempfile::tempdir().expect("odm stale status test root");
        let _store = build_env(temp.path()).await;

        let now_rfc3339 = OffsetDateTime::now_utc()
            .format(&time::format_description::well_known::Rfc3339)
            .expect("format rfc3339");
        let stale_checkpoint_bytes = serde_json::to_vec(&serde_json::json!({
            "format_version": 1,
            "job_id": uuid::Uuid::new_v4(),
            "state": "completed",
            "config_updated_at": now_rfc3339,
            "started_at": now_rfc3339,
            "updated_at": now_rfc3339,
        }))
        .expect("serialize stale checkpoint");
        let reads = Arc::new(AtomicUsize::new(0));
        let storage = Arc::new(StaleCheckpointStorage {
            reads: Arc::clone(&reads),
            checkpoint_bytes: stale_checkpoint_bytes,
        });
        let runner = BackfillRunner::new(storage, "node-test", Arc::new(EmptyContextFactory));
        assert!(
            install_global_backfill_runner(runner),
            "test expects fresh process without preinstalled global backfill runner"
        );

        let body = status().await;
        assert_eq!(body["configured"], Value::Bool(false));
        assert_eq!(
            body["backfill"],
            Value::Null,
            "unconfigured bucket status must not expose a stale checkpoint from a prior incarnation"
        );
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "unconfigured bucket status must skip reading backfill checkpoints from disk"
        );
    }
}
