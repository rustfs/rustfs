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

use crate::bucket::endpoint_upload_slots::{EndpointUploadSlots, UploadMeter, UploadSlot};
use crate::bucket::metadata::BucketMetadata;
use crate::bucket::metadata_sys::get_bucket_targets_config;
use crate::bucket::metadata_sys::get_object_lock_config;
use crate::bucket::metadata_sys::get_replication_config;
use crate::bucket::object_lock::ObjectLockApi;
use crate::bucket::remote_s3_client::{
    PathStyle, REPLICATION_TARGET_RETRY_POLICY, RemoteCredentials, RemoteS3EndpointSpec, RemoteS3RetryPolicy,
    UploadResponseDeadline, build_remote_s3_client,
};
use crate::bucket::replication::{
    ObjectLockIntegrity, REPLICA_REPAIR_DEPLOYMENT_HEADER, REPLICA_REPAIR_GUARDED_DIGEST_HEADER,
    SiteReplicaRepairEndpointResolver, SiteReplicaRepairTransport, object_lock_put_integrity, replication_etags_match,
};
use crate::bucket::replication::{ReplicationStatusType, ReplicationTargetConfigBridge, WORKER_MAX_LIMIT};
use crate::bucket::target::ARN;
use crate::bucket::target::BucketTargetType;
use crate::bucket::target::{self, BucketTarget, BucketTargets, Credentials, ReplicaRepairEndpoint};
use crate::bucket::versioning_sys::BucketVersioningSys;
use crate::error::Error as StorageError;
use crate::runtime::sources as runtime_sources;
use aws_sdk_s3::config::interceptors::BeforeDeserializationInterceptorContextRef;
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_s3::error::ProvideErrorMetadata;
use aws_sdk_s3::error::SdkError;
use aws_sdk_s3::operation::complete_multipart_upload::CompleteMultipartUploadOutput;
use aws_sdk_s3::operation::delete_object_tagging::{DeleteObjectTaggingError, DeleteObjectTaggingOutput};
use aws_sdk_s3::operation::get_object::{GetObjectError, GetObjectOutput};
use aws_sdk_s3::operation::get_object_tagging::{GetObjectTaggingError, GetObjectTaggingOutput};
use aws_sdk_s3::operation::head_bucket::HeadBucketError;
use aws_sdk_s3::operation::head_object::HeadObjectError;
use aws_sdk_s3::operation::put_object_legal_hold::{PutObjectLegalHoldError, PutObjectLegalHoldOutput};
use aws_sdk_s3::operation::put_object_retention::{PutObjectRetentionError, PutObjectRetentionOutput};
use aws_sdk_s3::operation::put_object_tagging::{PutObjectTaggingError, PutObjectTaggingOutput};
use aws_sdk_s3::operation::upload_part::UploadPartOutput;
use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::BucketVersioningStatus;
use aws_sdk_s3::types::Tagging as SdkTagging;
use aws_sdk_s3::types::{
    ChecksumAlgorithm, ChecksumMode, CompletedMultipartUpload, CompletedPart, ObjectLockLegalHoldStatus, ObjectLockRetentionMode,
    ServerSideEncryption,
};
use aws_sdk_s3::types::{ObjectLockEnabled, ObjectLockLegalHold, ObjectLockRetention};
use aws_sdk_s3::{Client as S3Client, operation::head_object::HeadObjectOutput};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use futures::future::BoxFuture;
use futures::{StreamExt, stream};
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use reqwest::Client as HttpClient;
use rustfs_utils::http::{
    AMZ_BUCKET_REPLICATION_STATUS, AMZ_OBJECT_LOCK_BYPASS_GOVERNANCE, AMZ_OBJECT_LOCK_LEGAL_HOLD, AMZ_OBJECT_LOCK_MODE,
    AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE, AMZ_OBJECT_TAGGING, AMZ_OBJECT_TAGGING_LOWER, AMZ_STORAGE_CLASS,
    AMZ_TAGGING_DIRECTIVE_LOWER, AMZ_WEBSITE_REDIRECT_LOCATION, is_amz_header, is_minio_header, is_rustfs_header,
    is_standard_header, is_storageclass_header,
};
use rustfs_utils::http::{
    SUFFIX_FORCE_DELETE, SUFFIX_SOURCE_DELETEMARKER, SUFFIX_SOURCE_ETAG, SUFFIX_SOURCE_MTIME, SUFFIX_SOURCE_PROXY_REQUEST,
    SUFFIX_SOURCE_REPLICATION_CHECK, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, SUFFIX_SOURCE_REPLICATION_REQUEST,
    SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, SUFFIX_SOURCE_REPLICATION_TAGGING_TIMESTAMP, SUFFIX_SOURCE_VERSION_ID,
    insert_header,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::ops::ControlFlow;
use std::str::FromStr as _;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::time::{Duration, Instant, SystemTime};
use time::{
    OffsetDateTime, UtcOffset,
    format_description::{FormatItem, well_known::Rfc3339},
    macros::format_description,
};
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tracing::error;
use tracing::warn;
use url::Url;
use uuid::Uuid;

pub type ListObjectVersionsSdkError = Box<SdkError<aws_sdk_s3::operation::list_object_versions::ListObjectVersionsError>>;
pub type PutObjectRetentionSdkError = Box<SdkError<PutObjectRetentionError>>;
pub type PutObjectLegalHoldSdkError = Box<SdkError<PutObjectLegalHoldError>>;

const MAX_CONCURRENT_TARGET_HEALTH_CHECKS: usize = 16;
const ENV_REPLICATION_MAX_UPLOADS_PER_ENDPOINT: &str = "RUSTFS_REPLICATION_MAX_UPLOADS_PER_ENDPOINT";

/// The most uploads to one endpoint at once, below which their number follows
/// the link, from `RUSTFS_REPLICATION_MAX_UPLOADS_PER_ENDPOINT`. `None` for 0,
/// which leaves uploads bounded only by the replication workers.
fn replication_upload_ceiling() -> Option<usize> {
    let ceiling = rustfs_utils::get_env_usize(ENV_REPLICATION_MAX_UPLOADS_PER_ENDPOINT, WORKER_MAX_LIMIT);
    (ceiling > 0).then_some(ceiling)
}
const REDACTED_CREDENTIAL: &str = "<redacted>";

fn remote_credentials(credentials: &Credentials, account_id: &str) -> RemoteCredentials {
    RemoteCredentials {
        access_key: credentials.access_key.clone(),
        secret_key: credentials.secret_key.clone(),
        session_token: credentials.effective_session_token().map(str::to_string),
        expiration: credentials
            .effective_expiration()
            .and_then(|timestamp| SystemTime::try_from(timestamp).ok()),
        account_id: account_id.to_string(),
    }
}

fn target_path_style(path: &str) -> PathStyle {
    match path.trim().to_ascii_lowercase().as_str() {
        // Explicit DNS/virtual-hosted-style requested by user.
        "dns" | "off" | "false" => PathStyle::VirtualHost,
        // Explicit path-style or legacy boolean-like values.
        "path" | "on" | "true" => PathStyle::Path,
        // `auto` and empty are defaulted to path-style for custom S3-compatible endpoints.
        "auto" | "" => PathStyle::Auto,
        // Unknown values: prefer compatibility with S3-compatible services.
        _ => PathStyle::Path,
    }
}

impl From<&BucketTarget> for RemoteS3EndpointSpec {
    fn from(target: &BucketTarget) -> Self {
        // Same scheme rule as `BucketTarget::url()`: an explicit prefix on a
        // legacy stored endpoint wins over `secure`.
        let (explicit_secure, host_port) = target::split_endpoint_scheme(&target.endpoint);
        let endpoint = host_port.to_string();
        let secure = explicit_secure.unwrap_or(target.secure);
        RemoteS3EndpointSpec {
            endpoint,
            secure,
            // Default the SDK signing region without changing the stored target or its ARN.
            region: if target.region.is_empty() {
                rustfs_config::RUSTFS_REGION.to_owned()
            } else {
                target.region.clone()
            },
            path_style: target_path_style(&target.path),
            credentials: target
                .credentials
                .as_ref()
                .map(|credentials| remote_credentials(credentials, &target.reset_id)),
            skip_tls_verify: target.skip_tls_verify,
            ca_cert_pem: (!target.ca_cert_pem.trim().is_empty()).then(|| target.ca_cert_pem.clone()),
            connect_timeout: None,
            read_timeout: None,
            operation_timeout: Some(TargetRequestTimeouts::from_env().request),
            // Replication has no retry budget of its own on the request path,
            // so it keeps the SDK's standard three attempts; stating it here
            // pins the behaviour to this line instead of an SDK default.
            retry: REPLICATION_TARGET_RETRY_POLICY,
            user_agent_suffix: "",
        }
    }
}

pub type HeadObjectSdkError = Box<SdkError<HeadObjectError>>;

/// Captures the `x-amz-tagging` response header of a replication HEAD, which
/// the SDK drops while deserializing `HeadObjectOutput`.
#[derive(Clone, Debug, Default)]
struct HeadObjectTaggingCapture(Arc<std::sync::Mutex<Option<String>>>);

impl HeadObjectTaggingCapture {
    fn take(&self) -> Option<String> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner).take()
    }
}

impl Intercept for HeadObjectTaggingCapture {
    fn name(&self) -> &'static str {
        "HeadObjectTaggingCapture"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        // Overwrite on every attempt so a retried HEAD reports the tags of the
        // response that was actually deserialized.
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) =
            context.response().headers().get(AMZ_OBJECT_TAGGING_LOWER).map(str::to_string);
        Ok(())
    }
}

/// Captures the native versioning capability omitted from the SDK's typed response.
#[derive(Clone, Debug, Default)]
struct NativeReplicaVersionCapture(Arc<std::sync::atomic::AtomicBool>);

impl Intercept for NativeReplicaVersionCapture {
    fn name(&self) -> &'static str {
        "NativeReplicaVersionCapture"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        let response = context.response();
        self.0.store(
            response.status().as_u16() == 200
                && response.headers().get(rustfs_utils::http::REPLICA_VERSION_ADOPTION_HEADER)
                    == Some(rustfs_utils::http::REPLICA_VERSION_ADOPTION_VALUE),
            std::sync::atomic::Ordering::Relaxed,
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
struct ReplicaRepairProbe(Arc<std::sync::Mutex<(u16, Option<Uuid>)>>);

impl ReplicaRepairProbe {
    fn result(&self) -> (u16, Option<Uuid>) {
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Intercept for ReplicaRepairProbe {
    fn name(&self) -> &'static str {
        "ReplicaRepairProbe"
    }

    fn read_before_deserialization(
        &self,
        context: &BeforeDeserializationInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        _cfg: &mut ConfigBag,
    ) -> Result<(), aws_sdk_s3::error::BoxError> {
        let response = context.response();
        let deployment = response
            .headers()
            .get(REPLICA_REPAIR_DEPLOYMENT_HEADER)
            .and_then(|value| Uuid::parse_str(value).ok())
            .filter(|id| !id.is_nil());
        *self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner) = (response.status().as_u16(), deployment);
        Ok(())
    }
}

/// Whether an edited bucket target still addresses the same remote service
/// (endpoint, bucket, path style, TLS and identity), so a verdict learned
/// about that service stays valid across the edit.
fn same_replication_service(edited: &BucketTarget, previous: &BucketTarget) -> bool {
    edited.endpoint == previous.endpoint
        && edited.target_bucket == previous.target_bucket
        && edited.secure == previous.secure
        && edited.path == previous.path
        && edited.region == previous.region
        && edited.skip_tls_verify == previous.skip_tls_verify
        && edited.ca_cert_pem == previous.ca_cert_pem
        && edited.credentials == previous.credentials
}

/// More versions than a site deletes with one recursive request.
const MAX_LATE_PREFIX_DELETE_VERSIONS: usize = 16_384;
const LATE_PREFIX_DELETE_CONCURRENCY: usize = 16;
const LATE_PREFIX_DELETE_PAGE_SIZE: i32 = 1000;
/// A folder comes before the keys in it, and most keys have few versions. A short page keeps the time between the
/// look at a null version and its delete short.
const NULL_VERSION_PAGE_SIZE: i32 = 100;
/// Page size and page budget for [`TargetClient::replica_candidates`].
const FIND_VERSION_BY_ETAG_PAGE_SIZE: i32 = 1000;
const FIND_VERSION_BY_ETAG_MAX_PAGES: usize = 8;
/// Candidate cap for [`TargetClient::replica_candidates`]: more than this
/// many matching versions of one key is ambiguity by any measure.
const FIND_VERSION_BY_ETAG_MAX_MATCHES: usize = 16;
// S3 targets that allocate their own version IDs need a durable identifier
// that is part of the remote write itself, including when its reply is lost.
const REPLICA_SOURCE_VERSION_META: &str = "rustfs-replication-source-version";
const REPLICA_SOURCE_VERSION_HEADER: &str = "x-amz-meta-rustfs-replication-source-version";
const S3_USER_METADATA_LIMIT: usize = 2 * 1024;
const REPLICA_ORIGIN_MAX_HEADS: usize = 32;
const REPLICA_VERSION_DIGEST_LEN: usize = 64;

fn insert_replica_source_version(headers: &mut HeaderMap, version: Uuid) -> bool {
    let marker = version.hyphenated().to_string();
    let size: usize = headers
        .iter()
        .filter(|(name, _)| name.as_str().starts_with("x-amz-meta-"))
        .map(|(name, value)| name.as_str().len() + value.as_bytes().len())
        .sum();
    if !headers.contains_key(REPLICA_SOURCE_VERSION_HEADER)
        && size + REPLICA_SOURCE_VERSION_HEADER.len() + marker.len() <= S3_USER_METADATA_LIMIT
        && let Ok(value) = HeaderValue::from_str(&marker)
    {
        headers.insert(REPLICA_SOURCE_VERSION_HEADER, value);
        return true;
    }
    false
}

pub(super) const REPLICA_ORIGIN_INDETERMINATE: &str = "target replica origin could not be confirmed";

#[derive(Debug, thiserror::Error)]
pub(super) enum ReplicaOriginIndeterminate {
    #[error("an unmarked target version could be a replica without a recorded source version")]
    UnmarkedVersion,
    #[error("replica source-version lookup did not cover the target history")]
    IncompleteHistory,
    #[error("more than one target version carries this replication source version")]
    DuplicateMarker,
    #[error("the marked target version does not match the source data")]
    UnexpectedContent,
}

// A copied object's metadata can already contain a different source's version.
// Bind new writes to an independent, persisted per-target id. Release-branch
// records used the source version itself, and remain readable on upgrade.
fn replica_write_marker(version: Uuid, history: Option<&str>) -> Option<(Uuid, Option<&str>)> {
    if let Some(record) = history.and_then(|value| value.strip_prefix("2:")) {
        let (id, baseline) = record.split_once(':')?;
        let marker = Uuid::parse_str(id).ok().filter(|id| !id.is_nil())?;
        return Some((marker, Some(baseline)));
    }
    Some((version, history))
}

fn head_could_hold_replica(head: &HeadObjectOutput, identity: Option<ReplicaIdentity<'_>>) -> bool {
    match identity {
        Some(ReplicaIdentity::Etag(source)) => head
            .e_tag()
            .is_none_or(|etag| replication_etags_match(Some(source), Some(etag))),
        Some(ReplicaIdentity::Encrypted { shape, .. }) => head.content_length().is_none_or(|size| size == shape.size),
        None => true,
    }
}

fn version_digest(version: &str) -> String {
    hex_simd::encode_to_string(Sha256::digest(version.as_bytes()), hex_simd::AsciiCase::Lower)
}

fn replica_history_contains(history: &[u8], version: &str) -> bool {
    let digest = version_digest(version);
    history
        .as_chunks::<REPLICA_VERSION_DIGEST_LEN>()
        .0
        .iter()
        .any(|entry| entry == digest.as_bytes())
}

fn replica_origin_lookup_incomplete() -> HeadObjectSdkError {
    Box::new(SdkError::construction_failure(ReplicaOriginIndeterminate::IncompleteHistory))
}

pub type GetObjectSdkError = Box<SdkError<GetObjectError>>;
pub type GetObjectTaggingSdkError = Box<SdkError<GetObjectTaggingError>>;
pub type PutObjectTaggingSdkError = Box<SdkError<PutObjectTaggingError>>;

#[derive(Debug, Clone, Copy)]
pub(crate) enum ReplicaTagRepairError {
    Unsupported,
    Conflict,
    Refused,
}
pub type DeleteObjectTaggingSdkError = Box<SdkError<DeleteObjectTaggingError>>;

pub static GLOBAL_BUCKET_TARGET_SYS: OnceLock<BucketTargetSys> = OnceLock::new();

fn replication_target_versioning_enabled(versioning: Option<&BucketVersioningStatus>) -> bool {
    matches!(versioning, Some(BucketVersioningStatus::Enabled))
}

/// Whether the replication source bucket has Object Lock enabled.
async fn source_object_lock_enabled(bucket: &str) -> Result<bool, BucketTargetError> {
    match get_object_lock_config(bucket).await {
        Ok((config, _)) => Ok(config.enabled()),
        Err(StorageError::ConfigNotFound) => Ok(false),
        Err(err) => Err(BucketTargetError::Io(std::io::Error::other(err))),
    }
}

/// S3 services answer a GetObjectLockConfiguration request for a bucket
/// created without Object Lock with an error instead of an empty document.
fn object_lock_configuration_absent(err: &S3ClientError) -> bool {
    matches!(
        err.code.as_deref(),
        Some("ObjectLockConfigurationNotFoundError" | "ObjectLockConfigurationNotFound")
    )
}

#[derive(Debug, Clone)]
pub struct ArnTarget {
    pub client: Option<Arc<TargetClient>>,
    pub last_refresh: OffsetDateTime,
    versions: Arc<VersionCapabilities>,
}

impl Default for ArnTarget {
    fn default() -> Self {
        Self {
            client: None,
            last_refresh: OffsetDateTime::UNIX_EPOCH,
            versions: Default::default(),
        }
    }
}

#[cfg(test)]
impl ArnTarget {
    pub fn with_client(client: Arc<TargetClient>) -> Self {
        Self {
            versions: client.capabilities.versions.clone(),
            client: Some(client),
            last_refresh: OffsetDateTime::now_utc(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct ArnErrs {
    pub count: i64,
    pub update_in_progress: bool,
}

/// A single latency sample tagged with the instant it was recorded.
///
/// Only `dur` participates in (de)serialization; `at` is not `Serialize`
/// (`Instant` isn't) and is reconstructed as `Instant::now()` on deserialize.
/// A reloaded window therefore simply restarts aging, which is acceptable for
/// the in-memory endpoint health stats this type backs (see backlog#806-16).
#[derive(Debug, Clone, Serialize, Deserialize)]
struct LatencySample {
    dur: Duration,
    #[serde(skip, default = "instant_now")]
    at: Instant,
}

fn instant_now() -> Instant {
    Instant::now()
}

/// A rolling one-minute latency window.
///
/// backlog#806-16: the previous implementation stored bare `Vec<Duration>`
/// samples plus a single, never-updated `start_time`, and its `retain`
/// predicate ignored the element entirely — it evaluated the constant
/// `now.duration_since(self.start_time) < 60s`. Once the window had existed
/// for 60s, that predicate became `false` for every element, so each `add`
/// dropped ALL samples and the "last minute" average degenerated to the most
/// recent single sample. Each sample now carries its own timestamp and is
/// retained by its individual age.
///
/// This type is only used for in-memory endpoint health (`EpHealth`) and
/// admin-API display; it is not persisted or wire-serialized across versions
/// (the on-the-wire latency shape is `crate::bucket::target::LatencyStat`,
/// which carries only `curr`/`avg`/`max`). The `Serialize`/`Deserialize`
/// derives are retained solely so the enclosing `LatencyStat` keeps deriving
/// them; only the `Duration` part of each sample is serialized.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LastMinuteLatency {
    times: Vec<LatencySample>,
}

impl LastMinuteLatency {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, duration: Duration) {
        self.add_at(Instant::now(), duration);
    }

    /// Records a sample at an explicit instant, dropping samples older than one
    /// minute relative to `now`. Split out from `add` so the aging logic can be
    /// exercised with a synthetic clock in tests.
    fn add_at(&mut self, now: Instant, duration: Duration) {
        self.times
            .retain(|sample| now.duration_since(sample.at) < Duration::from_secs(60));
        self.times.push(LatencySample { dur: duration, at: now });
    }

    pub fn get_total(&self) -> LatencyAverage {
        if self.times.is_empty() {
            return LatencyAverage {
                avg: Duration::from_secs(0),
            };
        }
        let total: Duration = self.times.iter().map(|sample| sample.dur).sum();
        LatencyAverage {
            avg: total / self.times.len() as u32,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LatencyAverage {
    pub avg: Duration,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct LatencyStat {
    pub lastmin: LastMinuteLatency,
    pub curr: Duration,
    pub avg: Duration,
    pub peak: Duration,
    pub n: i64,
}

impl LatencyStat {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, duration: Duration) {
        self.lastmin.add(duration);
        self.n += 1;
        if duration > self.peak {
            self.peak = duration;
        }
        self.curr = self.lastmin.get_total().avg;
        self.avg = Duration::from_nanos(
            (self.avg.as_nanos() as i64 * (self.n - 1) + self.curr.as_nanos() as i64) as u64 / self.n as u64,
        );
    }
}

#[derive(Debug, Clone)]
pub struct EpHealth {
    pub endpoint: String,
    pub scheme: String,
    pub online: bool,
    pub last_online: Option<OffsetDateTime>,
    pub last_hc_at: Option<OffsetDateTime>,
    pub offline_duration: Duration,
    pub offline_count: u64,
    pub latency: LatencyStat,
}

impl Default for EpHealth {
    fn default() -> Self {
        Self {
            endpoint: String::new(),
            scheme: String::new(),
            online: true,
            last_online: None,
            last_hc_at: None,
            offline_duration: Duration::from_secs(0),
            offline_count: 0,
            latency: LatencyStat::new(),
        }
    }
}

fn endpoint_health_key(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    }
}

fn target_health(target: &TargetClient) -> EpHealth {
    let url = target.to_url();
    EpHealth {
        endpoint: endpoint_health_key(&url),
        scheme: url.scheme().to_string(),
        online: true,
        ..Default::default()
    }
}

fn update_endpoint_health(health: &mut EpHealth, online: bool, latency: Duration, now: OffsetDateTime) {
    let prev_online = health.online;
    health.online = online;
    health.last_hc_at = Some(now);
    health.latency.update(latency);

    if online {
        health.last_online = Some(now);
        return;
    }

    if prev_online {
        health.offline_count += 1;
    }
    health.offline_duration += latency;
}

#[cfg(test)]
#[derive(Clone, Debug)]
struct TargetClientBuildProbe {
    arn: String,
    started: Arc<tokio::sync::Semaphore>,
    release: Arc<tokio::sync::Semaphore>,
}

/// SSE-C passthrough capability verdicts (see the enum's own docs in
/// `rustfs-replication`) are cached on the selected client: entries follow the
/// `arn_remotes_map` lifecycle (rebuilding or removing a target resets its
/// capability to `Unknown`) and additionally expire after
/// [`SSEC_PASSTHROUGH_CAPABILITY_TTL`], after which the next attempt
/// re-audits. Re-exported so existing `bucket_target_sys` consumers keep
/// their import path while the verdict vocabulary lives with the
/// replication decision logic.
pub use crate::bucket::replication::SsecPassthroughCapability;
/// Version-identity verdicts (see the enum's own docs in
/// `rustfs-replication`) are cached on the selected client and follow the same
/// `arn_remotes_map` lifecycle. They carry no TTL: the verdict is refreshed
/// by every replication write's response, so it can only go stale on a
/// target that receives no writes — and a stale `MintsOwn` costs one extra
/// content-identity lookup before a PUT, never a lost replica.
pub use crate::bucket::replication::VersionIdentityCapability;

/// How long an audited SSE-C passthrough verdict stays authoritative.
///
/// Trade-off: without a TTL a verdict is sticky for the process lifetime —
/// an `Unsupported` target that gets upgraded (or re-probed only via
/// replication-check) would keep failing SSE-C replication forever, and the
/// fail-open twin: a `Supported` verdict would outlive a backend swapped
/// behind the same endpoint/ARN. With the TTL, a bad target costs at most
/// one wasted PUT+HEAD audit per TTL window, and a changed backend is
/// re-discovered within the same window.
pub const SSEC_PASSTHROUGH_CAPABILITY_TTL: Duration = Duration::from_secs(10 * 60);

/// A recorded SSE-C passthrough verdict plus when it was recorded, so reads
/// can report staleness against [`SSEC_PASSTHROUGH_CAPABILITY_TTL`].
#[derive(Debug, Clone, Copy)]
struct SsecPassthroughRecord {
    capability: SsecPassthroughCapability,
    recorded_at: Instant,
}

/// The outer key is the bucket owning the configuration, never a field from the target payload.
type BucketArnMap<V> = HashMap<String, HashMap<String, V>>;

/// How long a target bucket's default-retention probe answer is reused. A
/// default retention can be added or removed at any time, so both answers
/// expire; a newly added one costs failed writes for at most this window.
const TARGET_DEFAULT_RETENTION_PROBE_TTL: Duration = Duration::from_secs(10 * 60);

/// Whether the target bucket applied a default retention as last probed;
/// `None` when the probe could not be answered.
#[derive(Debug, Clone, Copy)]
struct TargetDefaultRetentionRecord {
    default_retention: Option<bool>,
    recorded_at: Instant,
}

#[derive(Debug, Default)]
pub(crate) struct TargetCapabilities {
    versions: Arc<VersionCapabilities>,
    pub(crate) destination_fingerprint: OnceLock<[u8; 32]>,
    ssec_passthrough: std::sync::RwLock<Option<SsecPassthroughRecord>>,
    default_retention: std::sync::RwLock<Option<TargetDefaultRetentionRecord>>,
    /// Set once the target refused a write for lacking an integrity header.
    /// No later probe answer clears it: such a target enforces the rule even
    /// when the probe cannot see why (for example a probe denied by policy).
    integrity_rejected: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl TargetCapabilities {
    /// A target already known to apply no default retention, so tests that
    /// are not about the probe see no GetObjectLockConfiguration request.
    pub(crate) fn without_default_retention() -> Self {
        let capabilities = Self::default();
        *capabilities.default_retention.write().unwrap_or_else(|err| err.into_inner()) = Some(TargetDefaultRetentionRecord {
            default_retention: Some(false),
            recorded_at: Instant::now(),
        });
        capabilities
    }
}

#[derive(Debug, Default)]
struct VersionCapabilities {
    version_identity: std::sync::RwLock<VersionIdentityCapability>,
    put_version_id_query_rejected: std::sync::atomic::AtomicBool,
}

#[derive(Debug, Default)]
pub struct BucketTargetSys {
    arn_remotes_map: Arc<RwLock<BucketArnMap<ArnTarget>>>,
    pub targets_map: Arc<RwLock<HashMap<String, Vec<BucketTarget>>>>,
    /// Buckets whose persisted `bucket-targets.json` exists but cannot be
    /// decoded (rustfs/backlog#2282). Written under the bucket's update mutex
    /// alongside `targets_map`, and read before it so an unreadable
    /// configuration surfaces as a typed error instead of an empty target set.
    unreadable_targets: Arc<RwLock<HashSet<String>>>,
    pub h_mutex: Arc<RwLock<HashMap<String, EpHealth>>>,
    target_h_mutex: Arc<RwLock<BucketArnMap<EpHealth>>>,
    pub hc_client: Arc<HttpClient>,
    arn_errs_map: Arc<RwLock<BucketArnMap<ArnErrs>>>,
    target_update_mutexes: Arc<Mutex<HashMap<String, Weak<Mutex<()>>>>>,
    /// Upload slots per remote endpoint URL, shared by every client of that
    /// endpoint so rebuilt clients and other buckets draw from the same cap.
    endpoint_upload_slots: Arc<Mutex<HashMap<String, Weak<EndpointUploadSlots>>>>,
    #[cfg(test)]
    target_client_build_probe: Arc<Mutex<Option<TargetClientBuildProbe>>>,
    heartbeat_started: OnceLock<()>,
}

/// Build the bucket-target health-check HTTP client without panicking when
/// the host has no system CA bundle (issue #6734).
///
/// `BucketTargetSys::get()` initializes lazily on the startup path (bucket
/// metadata install calls it on the main thread), and `reqwest::Client::new()`
/// panics when the TLS backend cannot load any system trust root — the state
/// of a minimal container image. Fall back to a client with an explicit empty
/// trust store: HTTP health checks keep working, and HTTPS targets fail closed
/// at the TLS handshake with a clear certificate error instead of aborting
/// the whole process at startup.
fn build_health_check_client() -> HttpClient {
    HttpClient::builder().build().unwrap_or_else(|error| {
        warn!(
            "bucket target health-check HTTP client could not load system TLS roots ({error}); continuing with an empty trust store — HTTPS target health checks will fail until a CA bundle is installed"
        );
        HttpClient::builder()
            .tls_certs_only(std::iter::empty::<reqwest::Certificate>())
            .build()
            .expect("HTTP client construction must succeed with an explicit empty trust store")
    })
}

impl BucketTargetSys {
    pub fn get() -> &'static Self {
        GLOBAL_BUCKET_TARGET_SYS.get_or_init(Self::new)
    }

    fn new() -> Self {
        Self {
            arn_remotes_map: Arc::new(RwLock::new(HashMap::new())),
            targets_map: Arc::new(RwLock::new(HashMap::new())),
            unreadable_targets: Arc::new(RwLock::new(HashSet::new())),
            h_mutex: Arc::new(RwLock::new(HashMap::new())),
            target_h_mutex: Arc::new(RwLock::new(HashMap::new())),
            hc_client: Arc::new(build_health_check_client()),
            arn_errs_map: Arc::new(RwLock::new(HashMap::new())),
            target_update_mutexes: Arc::new(Mutex::new(HashMap::new())),
            endpoint_upload_slots: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(test)]
            target_client_build_probe: Arc::new(Mutex::new(None)),
            heartbeat_started: OnceLock::new(),
        }
    }

    pub(crate) fn start_heartbeat(&'static self) {
        if self.heartbeat_started.set(()).is_err() {
            return;
        }

        tokio::spawn(async move {
            self.heartbeat().await;
        });
    }

    fn target_update_mutex<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Arc<Mutex<()>>> {
        Box::pin(async move {
            let mut mutexes = self.target_update_mutexes.lock().await;
            mutexes.retain(|_, mutex| mutex.strong_count() > 0);
            if let Some(mutex) = mutexes.get(bucket).and_then(Weak::upgrade) {
                return mutex;
            }
            let mutex = Arc::new(Mutex::new(()));
            mutexes.insert(bucket.to_string(), Arc::downgrade(&mutex));
            mutex
        })
    }

    /// The upload slots shared by every client of `endpoint` on this node, or
    /// `None` without a `ceiling`. Endpoints that differ only in host case, a
    /// default port, or a path share one cap, as they share one health entry.
    fn endpoint_upload_slots<'a>(
        &'a self,
        endpoint: &'a Url,
        ceiling: Option<usize>,
    ) -> BoxFuture<'a, Option<Arc<EndpointUploadSlots>>> {
        Box::pin(async move {
            let ceiling = ceiling?;
            let key = format!("{}://{}", endpoint.scheme(), endpoint_health_key(endpoint));
            let mut slots = self.endpoint_upload_slots.lock().await;
            slots.retain(|_, slot| slot.strong_count() > 0);
            if let Some(slot) = slots.get(&key).and_then(Weak::upgrade) {
                return Some(slot);
            }
            let slot = Arc::new(EndpointUploadSlots::new(key.clone(), ceiling));
            slots.insert(key, Arc::downgrade(&slot));
            Some(slot)
        })
    }

    /// Snapshot the heartbeat-tracked health of `url`'s endpoint.
    ///
    /// Returns `None` when the heartbeat has never seen the endpoint. Unlike
    /// [`Self::is_offline`] this deliberately does not call `init_hc`: a caller
    /// that only reports metrics must not create health entries as a side
    /// effect, or merely rendering a status page would mark an unknown peer
    /// online.
    pub fn endpoint_health<'a>(&'a self, url: &'a Url) -> BoxFuture<'a, Option<EpHealth>> {
        Box::pin(async move {
            let key = endpoint_health_key(url);
            let health_map = self.h_mutex.read().await;
            health_map.get(&key).cloned()
        })
    }

    pub fn is_offline<'a>(&'a self, url: &'a Url) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let key = endpoint_health_key(url);
            {
                let health_map = self.h_mutex.read().await;
                if let Some(health) = health_map.get(&key) {
                    return !health.online;
                }
            }
            self.init_hc(url).await;
            false
        })
    }

    pub fn mark_offline<'a>(&'a self, url: &'a Url) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let key = endpoint_health_key(url);
            let mut health_map = self.h_mutex.write().await;
            if let Some(health) = health_map.get_mut(&key) {
                update_endpoint_health(health, false, Duration::from_secs(0), OffsetDateTime::now_utc());
            }
        })
    }

    pub fn init_hc<'a>(&'a self, url: &'a Url) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut health_map = self.h_mutex.write().await;
            let host = endpoint_health_key(url);
            health_map.insert(
                host.clone(),
                EpHealth {
                    endpoint: host,
                    scheme: url.scheme().to_string(),
                    online: true,
                    ..Default::default()
                },
            );
        })
    }

    #[cfg(test)]
    pub(crate) async fn register_test_client(&self, client: &Arc<TargetClient>) {
        self.arn_remotes_map
            .write()
            .await
            .entry(client.source_bucket.clone())
            .or_default()
            .insert(client.arn.clone(), ArnTarget::with_client(client.clone()));
    }

    pub(crate) fn is_target_offline<'a>(&'a self, target: &'a Arc<TargetClient>) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            // Lock order: arn_remotes_map, then target_h_mutex. A stale client must not
            // read or initialize the health state of its replacement.
            let remotes = self.arn_remotes_map.read().await;
            if !target.is_published_in(&remotes) {
                return true;
            }
            {
                let health_map = self.target_h_mutex.read().await;
                if let Some(health) = health_map
                    .get(&target.source_bucket)
                    .and_then(|entries| entries.get(&target.arn))
                {
                    return !health.online;
                }
            }
            let mut health_map = self.target_h_mutex.write().await;
            let health = health_map
                .entry(target.source_bucket.clone())
                .or_default()
                .entry(target.arn.clone())
                .or_insert_with(|| target_health(target));
            !health.online
        })
    }

    pub(crate) fn mark_target_offline<'a>(&'a self, target: &'a Arc<TargetClient>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            // Lock order: arn_remotes_map, then target_h_mutex. Ignore failures reported
            // by a client that has already been replaced.
            let remotes = self.arn_remotes_map.read().await;
            if !target.is_published_in(&remotes) {
                return;
            }
            let mut health_map = self.target_h_mutex.write().await;
            let health = health_map
                .entry(target.source_bucket.clone())
                .or_default()
                .entry(target.arn.clone())
                .or_insert_with(|| target_health(target));
            update_endpoint_health(health, false, Duration::from_secs(0), OffsetDateTime::now_utc());
        })
    }

    /// Mark `target` offline only if a health probe confirms it is unreachable.
    ///
    /// A failed replication request alone does not prove the target is down: over
    /// a saturated link an upload can outlive its deadline, or the SDK can abandon
    /// a body the connection stopped draining (`ThroughputBelowMinimum`), while the
    /// target still answers. Marking it offline on that evidence skips every queued
    /// version until the next heartbeat. The probe is the heartbeat's own check, so
    /// a request failure only brings an offline verdict forward.
    pub(crate) fn mark_target_offline_if_unreachable<'a>(&'a self, target: &'a Arc<TargetClient>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if !Self::check_endpoint_health(target).await {
                self.mark_target_offline(target).await;
            }
        })
    }

    #[cfg(test)]
    async fn init_target_health(&self, target: &TargetClient) {
        let mut health_map = self.target_h_mutex.write().await;
        health_map
            .entry(target.source_bucket.clone())
            .or_default()
            .insert(target.arn.clone(), target_health(target));
        drop(health_map);
        self.init_hc(&target.to_url()).await;
    }

    /// Faster probe interval while any replication target is offline so target
    /// recovery triggers MRF replay and scanner wake within <=2s.
    const OFFLINE_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

    fn next_heartbeat_delay(base_interval: Duration, any_target_offline: bool) -> Duration {
        if any_target_offline {
            base_interval.min(Self::OFFLINE_HEARTBEAT_INTERVAL)
        } else {
            base_interval
        }
    }

    pub fn heartbeat(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            // Probe interval: `RUSTFS_REPL_HEALTH_CHECK_INTERVAL_MS` (default 5000ms,
            // clamped to >=10ms), read once when the heartbeat task starts. When any
            // target is currently offline, cap the sleep at 2s for faster recovery detection.
            let base_interval = crate::bucket::replication::replication_timing::health_check_interval();
            loop {
                let any_target_offline = self.heartbeat_once().await;
                tokio::time::sleep(Self::next_heartbeat_delay(base_interval, any_target_offline)).await;
            }
        })
    }

    fn heartbeat_once(&self) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let targets = {
                let remotes = self.arn_remotes_map.read().await;
                remotes
                    .values()
                    .flat_map(HashMap::values)
                    .filter_map(|target| target.client.clone())
                    .collect::<Vec<_>>()
            };

            let checks = stream::iter(targets.into_iter().map(|target| async move {
                let start = Instant::now();
                let online = Self::check_endpoint_health(&target).await;
                (target, online, start.elapsed())
            }));
            let mut checks = checks.buffer_unordered(MAX_CONCURRENT_TARGET_HEALTH_CHECKS);
            let mut endpoint_checks = HashMap::<String, (String, bool, Duration)>::new();
            let mut any_target_recovered = false;
            let mut any_target_offline = false;

            while let Some((target, online, duration)) = checks.next().await {
                let url = target.to_url();

                {
                    // Lock order: arn_remotes_map, then target_h_mutex. Keeping the remote
                    // read guard prevents a replaced client from receiving stale health.
                    let remotes = self.arn_remotes_map.read().await;
                    if !target.is_published_in(&remotes) {
                        continue;
                    }
                    let mut health_map = self.target_h_mutex.write().await;
                    let health = health_map
                        .entry(target.source_bucket.clone())
                        .or_default()
                        .entry(target.arn.clone())
                        .or_insert_with(|| target_health(&target));
                    let was_online = health.online;
                    update_endpoint_health(health, online, duration, OffsetDateTime::now_utc());
                    if !was_online && online {
                        any_target_recovered = true;
                    }
                    if !online {
                        any_target_offline = true;
                    }
                }

                let endpoint = endpoint_health_key(&url);
                endpoint_checks
                    .entry(endpoint)
                    .and_modify(|(_, endpoint_online, endpoint_duration)| {
                        *endpoint_online |= online;
                        *endpoint_duration = (*endpoint_duration).max(duration);
                    })
                    .or_insert_with(|| (url.scheme().to_string(), online, duration));
            }

            {
                let mut health_map = self.h_mutex.write().await;
                for (endpoint, (scheme, online, duration)) in endpoint_checks {
                    let health = health_map.entry(endpoint.clone()).or_insert_with(|| EpHealth {
                        endpoint,
                        scheme,
                        online: true,
                        ..Default::default()
                    });
                    update_endpoint_health(health, online, duration, OffsetDateTime::now_utc());
                }
            }

            if any_target_recovered {
                if let Some(pool) = runtime_sources::replication_pool() {
                    pool.notify_mrf_replay();
                }
                runtime_sources::notify_scanner_recovery_wake();
            }

            any_target_offline
        })
    }

    fn check_endpoint_health(target: &TargetClient) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            match tokio::time::timeout(Duration::from_secs(3), target.client.head_bucket().bucket(&target.bucket).send()).await {
                Ok(Ok(_)) => true,
                Ok(Err(err)) => err.raw_response().is_some_and(|response| response.status().as_u16() < 500),
                Err(_) => false,
            }
        })
    }

    pub fn health_stats(&self) -> BoxFuture<'_, HashMap<String, EpHealth>> {
        Box::pin(async move {
            let health_map = self.h_mutex.read().await;
            health_map.clone()
        })
    }

    /// Return the last successful heartbeat for this exact target. Unlike
    /// endpoint health, another bucket or ARN cannot supply this observation.
    pub async fn target_last_online(&self, bucket: &str, arn: &str, origin: &Url) -> Option<OffsetDateTime> {
        let key = endpoint_health_key(origin);
        let observations = self.target_h_mutex.read().await;
        let health = observations.get(bucket)?.get(arn)?;
        if health.endpoint != key || health.scheme != origin.scheme() {
            return None;
        }
        health.last_online
    }

    fn target_health_stats(&self) -> BoxFuture<'_, BucketArnMap<EpHealth>> {
        Box::pin(async move {
            let health_map = self.target_h_mutex.read().await;
            health_map.clone()
        })
    }

    /// Targets of one bucket, or of every bucket when `bucket` is empty.
    ///
    /// A bucket that simply has no targets yields an empty list; a bucket
    /// whose persisted configuration cannot be decoded is an error, so an
    /// admin listing reports the fault instead of an empty list that reads as
    /// "replication is not configured" (rustfs/backlog#2282).
    pub fn list_targets<'a>(
        &'a self,
        bucket: &'a str,
        arn_type: &'a str,
    ) -> BoxFuture<'a, Result<Vec<BucketTarget>, BucketTargetError>> {
        Box::pin(async move {
            let health_stats = self.target_health_stats().await;
            let mut targets = Vec::new();

            if !bucket.is_empty() {
                match self.list_bucket_targets(bucket).await {
                    Ok(bucket_targets) => {
                        for mut target in bucket_targets.targets {
                            if arn_type.is_empty() || target.target_type.to_string() == arn_type {
                                if let Some(health) = health_stats.get(bucket).and_then(|entries| entries.get(&target.arn)) {
                                    target.total_downtime = health.offline_duration;
                                    target.online = health.online;
                                    target.last_online = health.last_online;
                                    target.latency = target::LatencyStat {
                                        curr: health.latency.curr,
                                        avg: health.latency.avg,
                                        max: health.latency.peak,
                                    };
                                    target.offline_count = health.offline_count;
                                }
                                targets.push(target);
                            }
                        }
                    }
                    Err(BucketTargetError::BucketRemoteTargetNotFound { .. }) => {}
                    Err(err) => return Err(err),
                }
                return Ok(targets);
            }

            let targets_map = self.targets_map.read().await;
            for (source_bucket, bucket_targets) in targets_map.iter() {
                for mut target in bucket_targets.iter().cloned() {
                    if arn_type.is_empty() || target.target_type.to_string() == arn_type {
                        if let Some(health) = health_stats.get(source_bucket).and_then(|entries| entries.get(&target.arn)) {
                            target.total_downtime = health.offline_duration;
                            target.online = health.online;
                            target.last_online = health.last_online;
                            target.latency = target::LatencyStat {
                                curr: health.latency.curr,
                                avg: health.latency.avg,
                                max: health.latency.peak,
                            };
                            target.offline_count = health.offline_count;
                        }
                        targets.push(target);
                    }
                }
            }

            Ok(targets)
        })
    }

    pub fn list_bucket_targets<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<BucketTargets, BucketTargetError>> {
        Box::pin(async move {
            if self.unreadable_targets.read().await.contains(bucket) {
                return Err(BucketTargetError::BucketRemoteTargetsUnreadable {
                    bucket: bucket.to_string(),
                });
            }

            let targets_map = self.targets_map.read().await;
            if let Some(targets) = targets_map.get(bucket) {
                Ok(BucketTargets {
                    targets: targets.clone(),
                })
            } else {
                Err(BucketTargetError::BucketRemoteTargetNotFound {
                    bucket: bucket.to_string(),
                })
            }
        })
    }

    /// Record that this bucket's persisted targets configuration exists but
    /// cannot be decoded (rustfs/backlog#2282).
    ///
    /// Any snapshot published from an earlier readable load is deliberately
    /// left in place: withdrawing it would produce exactly the silent "no
    /// targets configured" state this marker exists to prevent. The marker is
    /// cleared by the next successful publish, which is what makes a repaired
    /// configuration take effect without a restart.
    pub fn mark_targets_unreadable<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let update_mutex = self.target_update_mutex(bucket).await;
            let _update_guard = update_mutex.lock().await;

            self.unreadable_targets.write().await.insert(bucket.to_string());
        })
    }

    pub fn delete<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let update_mutex = self.target_update_mutex(bucket).await;
            let _update_guard = update_mutex.lock().await;

            self.update_all_targets_locked(bucket, None).await;
        })
    }

    pub fn set_target<'a>(
        &'a self,
        bucket: &'a str,
        target: &'a BucketTarget,
        update: bool,
    ) -> BoxFuture<'a, Result<BucketTargets, BucketTargetError>> {
        Box::pin(async move {
            self.validate_target(bucket, target).await?;

            let mut bucket_targets = self.targets_base_for_write(bucket).await?;

            Self::upsert_target_entry(&mut bucket_targets.targets, target, update)?;

            Ok(bucket_targets)
        })
    }

    /// Ordinary writes must not turn an unreadable cached snapshot into an
    /// empty configuration. Explicit repair belongs to the metadata transaction
    /// that can inspect the current persisted state.
    fn targets_base_for_write<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<BucketTargets, BucketTargetError>> {
        Box::pin(async move {
            match self.list_bucket_targets(bucket).await {
                Ok(targets) => Ok(targets),
                Err(BucketTargetError::BucketRemoteTargetNotFound { .. }) => Ok(BucketTargets::default()),
                Err(err) => Err(err),
            }
        })
    }

    pub fn validate_target<'a>(
        &'a self,
        bucket: &'a str,
        target: &'a BucketTarget,
    ) -> BoxFuture<'a, Result<(), BucketTargetError>> {
        Box::pin(async move {
            if !target.target_type.is_valid() {
                return Err(BucketTargetError::BucketRemoteArnTypeInvalid {
                    bucket: bucket.to_string(),
                });
            }

            let target_client = self.get_remote_target_client_internal(target).await?;

            // Validate target credentials
            if !self.validate_target_credentials(target).await? {
                return Err(BucketTargetError::BucketRemoteTargetNotFound {
                    bucket: target.target_bucket.clone(),
                });
            }

            match target_client.bucket_exists(&target.target_bucket).await {
                Ok(false) => {
                    return Err(BucketTargetError::BucketRemoteTargetNotFound {
                        bucket: target.target_bucket.clone(),
                    });
                }
                Err(e) => {
                    return Err(BucketTargetError::RemoteTargetConnectionErr {
                        bucket: target.target_bucket.clone(),
                        access_key: target.credentials.as_ref().map(|c| c.access_key.clone()).unwrap_or_default(),
                        error: e.to_string(),
                    });
                }
                Ok(true) => {}
            }

            if target.target_type == BucketTargetType::ReplicationService {
                if !BucketVersioningSys::enabled(bucket).await {
                    return Err(BucketTargetError::BucketReplicationSourceNotVersioned {
                        bucket: bucket.to_string(),
                    });
                }

                let versioning = target_client
                    .get_bucket_versioning(&target.target_bucket)
                    .await
                    .map_err(|e| BucketTargetError::RemoteTargetConnectionErr {
                        bucket: target.target_bucket.clone(),
                        access_key: target.credentials.as_ref().map(|c| c.access_key.clone()).unwrap_or_default(),
                        error: e.to_string(),
                    })?;

                if !replication_target_versioning_enabled(versioning.as_ref()) {
                    return Err(BucketTargetError::BucketRemoteTargetNotVersioned {
                        bucket: target.target_bucket.to_string(),
                    });
                }

                // Retention and legal holds replicate with each version, and a
                // target bucket without Object Lock refuses them. Only a locked
                // source asks, so an unlocked one sends nothing new.
                if source_object_lock_enabled(bucket).await? {
                    match target_client.object_lock_enabled(&target.target_bucket).await {
                        Ok(true) => {}
                        Ok(false) => {
                            return Err(BucketTargetError::BucketRemoteTargetObjectLockNotEnabled {
                                bucket: target.target_bucket.clone(),
                            });
                        }
                        // Target credentials scoped to replication may not read
                        // this configuration, and not every S3 service serves it.
                        // Only a confirmed absence refuses the target; an
                        // unanswered probe keeps it. The remote message can echo
                        // request details, so only its code is logged.
                        Err(err) => {
                            warn!(
                                event = "replication_target_object_lock_unknown",
                                result = "accepted",
                                bucket = %bucket,
                                target_bucket = %target.target_bucket,
                                endpoint = %target.endpoint,
                                remote_code = err.code.as_deref().unwrap_or("none"),
                                "target bucket Object Lock state could not be read; target accepted without the check"
                            );
                        }
                    }
                }
            }

            Ok(())
        })
    }

    /// Merge a validated target into a caller-owned snapshot. The caller must
    /// protect that snapshot through persistence.
    pub fn upsert_target_entry(
        bucket_targets: &mut Vec<BucketTarget>,
        target: &BucketTarget,
        update: bool,
    ) -> Result<(), BucketTargetError> {
        let mut replace_index = None;
        for (index, existing) in bucket_targets.iter().enumerate() {
            if existing.target_type != target.target_type {
                continue;
            }
            if update && existing.arn == target.arn {
                replace_index.get_or_insert(index);
            } else if existing.arn == target.arn
                || (target::endpoint_identity(&existing.endpoint) == target::endpoint_identity(&target.endpoint)
                    && existing.target_bucket == target.target_bucket)
            {
                return Err(BucketTargetError::BucketRemoteAlreadyExists {
                    bucket: existing.target_bucket.clone(),
                });
            }
        }
        if let Some(index) = replace_index {
            bucket_targets[index] = target.clone();
        } else if !update {
            bucket_targets.push(target.clone());
        }

        Ok(())
    }

    pub fn remove_target<'a>(
        &'a self,
        bucket: &'a str,
        arn_str: &'a str,
    ) -> BoxFuture<'a, Result<BucketTargets, BucketTargetError>> {
        Box::pin(async move {
            if arn_str.is_empty() {
                return Err(BucketTargetError::BucketRemoteArnInvalid {
                    bucket: bucket.to_string(),
                });
            }

            let arn = ARN::from_str(arn_str).map_err(|_e| BucketTargetError::BucketRemoteArnInvalid {
                bucket: bucket.to_string(),
            })?;

            if arn.arn_type == BucketTargetType::ReplicationService
                && let Ok((config, _)) = get_replication_config(bucket).await
                && ReplicationTargetConfigBridge::target_is_used_by_rules(&config, arn_str)
            {
                let arn_remotes_map = self.arn_remotes_map.read().await;
                if arn_remotes_map
                    .get(bucket)
                    .is_some_and(|entries| entries.contains_key(arn_str))
                {
                    return Err(BucketTargetError::BucketRemoteRemoveDisallowed {
                        bucket: bucket.to_string(),
                    });
                }
            }

            let targets = self.list_bucket_targets(bucket).await?;
            let new_targets: Vec<BucketTarget> = targets.targets.iter().filter(|t| t.arn != arn_str).cloned().collect();

            if new_targets.len() == targets.targets.len() {
                return Err(BucketTargetError::BucketRemoteTargetNotFound {
                    bucket: bucket.to_string(),
                });
            }

            Ok(BucketTargets { targets: new_targets })
        })
    }

    fn mark_refresh_attempt<'a>(&'a self, bucket: &'a str, arn: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            // Rate-limit a failed config fetch as well as a failed client build.
            // A successful rebuild replaces this timestamp during publication.
            self.arn_remotes_map
                .write()
                .await
                .entry(bucket.to_owned())
                .or_default()
                .entry(arn.to_string())
                .or_default()
                .last_refresh = OffsetDateTime::now_utc();
        })
    }

    pub fn mark_refresh_in_progress<'a>(&'a self, bucket: &'a str, arn: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut arn_errs = self.arn_errs_map.write().await;
            let err = arn_errs
                .entry(bucket.to_owned())
                .or_default()
                .entry(arn.to_string())
                .or_insert_with(|| ArnErrs {
                    count: 1,
                    ..Default::default()
                });
            err.update_in_progress = true;
        })
    }

    pub fn mark_refresh_done<'a>(&'a self, bucket: &'a str, arn: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut arn_errs = self.arn_errs_map.write().await;
            if let Some(err) = arn_errs.get_mut(bucket).and_then(|entries| entries.get_mut(arn)) {
                err.update_in_progress = false;
            }
        })
    }

    pub fn is_reloading_target<'a>(&'a self, bucket: &'a str, arn: &'a str) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.arn_errs_map
                .read()
                .await
                .get(bucket)
                .and_then(|entries| entries.get(arn))
                .is_some_and(|err| err.update_in_progress)
        })
    }

    pub fn inc_arn_errs<'a>(&'a self, bucket: &'a str, arn: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut arn_errs = self.arn_errs_map.write().await;
            let err = arn_errs
                .entry(bucket.to_owned())
                .or_default()
                .entry(arn.to_string())
                .or_default();
            err.count += 1;
        })
    }

    pub fn get_remote_target_client<'a>(&'a self, bucket: &'a str, arn: &'a str) -> BoxFuture<'a, Option<Arc<TargetClient>>> {
        Box::pin(async move {
            let (cli, last_refresh) = {
                self.arn_remotes_map
                    .read()
                    .await
                    .get(bucket)
                    .and_then(|entries| entries.get(arn))
                    .map(|target| (target.client.clone(), Some(target.last_refresh)))
                    .unwrap_or((None, None))
            };

            let credentials_expired = cli
                .as_ref()
                .is_some_and(|client| client.credentials_expired_at(jiff::Timestamp::now()));
            if let Some(cli) = cli
                && !credentials_expired
            {
                return Some(cli);
            }

            if let Some(last_refresh) = last_refresh {
                let now = OffsetDateTime::now_utc();
                if now - last_refresh < Duration::from_secs(60 * 5) {
                    return None;
                }
            }

            // The existing per-bucket publication lock is also the reload claim:
            // try-locking keeps the request path non-blocking, is cancellation-safe,
            // and prevents a stale reload from publishing after a credential update.
            let update_mutex = self.target_update_mutex(bucket).await;
            let Ok(_update_guard) = update_mutex.try_lock() else {
                return None;
            };
            // A publisher may have filled this entry between the miss and the claim.
            if let Some(client) = self.get_remote_target_client_by_arn(bucket, arn).await {
                return Some(client);
            }
            self.mark_refresh_attempt(bucket, arn).await;

            match get_bucket_targets_config(bucket).await {
                Ok(bucket_targets) => {
                    self.update_all_targets_locked(bucket, Some(&bucket_targets)).await;
                    if let Some(cli) = self.get_remote_target_client_by_arn(bucket, arn).await {
                        return Some(cli);
                    }
                    // Publishing a fresh snapshot drops placeholders for unconfigured ARNs.
                    self.mark_refresh_attempt(bucket, arn).await;
                }
                Err(e) => {
                    error!("get bucket targets config error:{}", e);
                }
            };

            self.inc_arn_errs(bucket, arn).await;
            None
        })
    }

    pub fn get_remote_target_client_internal<'a>(
        &'a self,
        target: &'a BucketTarget,
    ) -> BoxFuture<'a, Result<TargetClient, BucketTargetError>> {
        Box::pin(async move {
            #[cfg(test)]
            {
                let probe = self.target_client_build_probe.lock().await.clone();
                if let Some(probe) = probe
                    && probe.arn == target.arn
                {
                    probe.started.add_permits(1);
                    probe
                        .release
                        .acquire()
                        .await
                        .expect("test probe semaphore should remain open")
                        .forget();
                }
            }

            let Some(credentials) = &target.credentials else {
                return Err(BucketTargetError::BucketRemoteTargetNotFound {
                    bucket: target.target_bucket.clone(),
                });
            };

            let spec = RemoteS3EndpointSpec::from(target);
            let client = build_remote_s3_client(&spec)
                .await
                .map_err(|err| BucketTargetError::RemoteTargetConnectionErr {
                    bucket: target.target_bucket.clone(),
                    access_key: credentials.access_key.clone(),
                    error: err.to_string(),
                })?;
            let endpoint = spec.endpoint_url();
            // The client build above already rejected an endpoint that does not parse.
            let upload_slots = match Url::parse(&endpoint) {
                Ok(url) => self.endpoint_upload_slots(&url, replication_upload_ceiling()).await,
                Err(_) => None,
            };

            Ok(TargetClient {
                source_bucket: String::new(),
                capabilities: Default::default(),
                upload_slots,
                endpoint,
                credentials: target.credentials.clone(),
                bucket: target.target_bucket.clone(),
                storage_class: target.storage_class.clone(),
                disable_proxy: target.disable_proxy,
                arn: target.arn.clone(),
                reset_id: target.reset_id.clone(),
                site_peer_deployment_id: target.deployment_id.trim().to_string(),
                replica_repair_endpoint: target
                    .replica_repair_endpoint
                    .clone()
                    .map(|endpoint| (endpoint, spec.clone())),
                secure: spec.secure,
                health_check_duration: target.health_check_duration,
                replicate_sync: target.replication_sync,
                client: Arc::new(client),
                timeouts: TargetRequestTimeouts::from_env(),
            })
        })
    }

    /// Confirms the management listener belongs to the data listener before saving its origin.
    ///
    /// # Errors
    /// Refuses unidentified, mismatched or unreachable listeners.
    pub async fn bind_replica_repair_endpoint(&self, target: &mut BucketTarget) -> Result<(), BucketTargetError> {
        self.bind_replica_repair_endpoint_with_ca(target, None).await
    }

    /// Verify a site's management listener using only the CA from its registration.
    ///
    /// # Errors
    /// Refuses unidentified, mismatched or unreachable listeners.
    pub async fn bind_replica_repair_endpoint_with_ca(
        &self,
        target: &mut BucketTarget,
        admin_ca: Option<String>,
    ) -> Result<(), BucketTargetError> {
        let Some(binding) = target.replica_repair_endpoint.as_ref() else {
            return Ok(());
        };
        let target_client = self.get_remote_target_client_internal(target).await?;
        let endpoint_error = |reason: &str| BucketTargetError::RemoteTargetConnectionErr {
            bucket: target.target_bucket.clone(),
            access_key: String::new(),
            error: reason.to_owned(),
        };
        let deployment = target_client
            .replica_repair_deployment()
            .await
            .ok_or_else(|| endpoint_error("the data listener could not confirm a RustFS deployment identity"))?;
        if binding.deployment_id.is_some_and(|previous| previous != deployment) {
            return Err(endpoint_error("the replication target deployment has changed"));
        }
        let client = new_replica_repair_client(&RemoteS3EndpointSpec::from(&*target), &binding.origin, admin_ca)
            .await
            .ok_or_else(|| endpoint_error("the management endpoint could not be configured"))?;
        if !target_client.confirm_replica_repair_destination(&client, deployment).await {
            return Err(endpoint_error("the management listener did not confirm the same deployment"));
        }
        if let Some(binding) = target.replica_repair_endpoint.as_mut() {
            binding.deployment_id = Some(deployment);
        }
        Ok(())
    }

    fn validate_target_credentials<'a>(&'a self, _target: &'a BucketTarget) -> BoxFuture<'a, Result<bool, BucketTargetError>> {
        Box::pin(async move {
            // In a real implementation, you would validate the credentials
            // by making actual API calls to the target
            Ok(true)
        })
    }

    fn update_bandwidth_limit(&self, bucket: &str, arn: &str, limit: i64) {
        if let Some(bucket_monitor) = runtime_sources::bucket_monitor() {
            if limit == 0 {
                bucket_monitor.delete_bucket_throttle(bucket, arn);
                return;
            }
            bucket_monitor.set_bandwidth_limit(bucket, arn, limit);
        } else {
            error!(
                "Global bucket monitor uninitialized; skipping bandwidth limit update for bucket '{}' and ARN '{}'",
                bucket, arn
            );
        }
    }

    /// Return the source bucket's published, unexpired client without reloading metadata.
    pub fn get_remote_target_client_by_arn<'a>(
        &'a self,
        bucket: &'a str,
        arn: &'a str,
    ) -> BoxFuture<'a, Option<Arc<TargetClient>>> {
        Box::pin(async move {
            let arn_remotes_map = self.arn_remotes_map.read().await;
            arn_remotes_map
                .get(bucket)
                .and_then(|entries| entries.get(arn))
                .and_then(|target| target.client.clone())
                .filter(|client| !client.credentials_expired_at(jiff::Timestamp::now()))
        })
    }

    pub fn get_remote_bucket_target_by_arn<'a>(&'a self, bucket: &'a str, arn: &'a str) -> BoxFuture<'a, Option<BucketTarget>> {
        Box::pin(async move {
            let targets_map = self.targets_map.read().await;
            let mut matches = targets_map.get(bucket)?.iter().filter(|target| target.arn == arn);
            let target = matches.next()?;
            matches.next().is_none().then(|| target.clone())
        })
    }

    pub fn update_all_targets<'a>(&'a self, bucket: &'a str, targets: Option<&'a BucketTargets>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let update_mutex = self.target_update_mutex(bucket).await;
            let _update_guard = update_mutex.lock().await;

            self.update_all_targets_locked(bucket, targets).await;
        })
    }

    /// Builds and publishes one bucket snapshot while its update mutex is held.
    /// Keeping persisted-config reads under the same mutex prevents a stale
    /// reload from overwriting a concurrent credential rotation.
    fn update_all_targets_locked<'a>(&'a self, bucket: &'a str, targets: Option<&'a BucketTargets>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            // Reaching here means the persisted configuration decoded, so the
            // unreadable marker (if any) is stale. Cleared before the maps below
            // so `unreadable_targets` stays the outermost of this module's locks.
            self.unreadable_targets.write().await.remove(bucket);

            let mut clients = Vec::new();
            if let Some(new_targets) = targets {
                // Equal ARNs in different buckets are valid. Within one snapshot there
                // is no way to select credentials for a repeated ARN, so fail closed.
                let mut seen = HashSet::new();
                let duplicates: HashSet<_> = new_targets
                    .targets
                    .iter()
                    .map(|target| target.arn.as_str())
                    .filter(|arn| !seen.insert(*arn))
                    .collect();
                for target in &new_targets.targets {
                    let client = if duplicates.contains(target.arn.as_str()) {
                        Err(BucketTargetError::BucketRemoteArnInvalid {
                            bucket: bucket.to_owned(),
                        })
                    } else {
                        self.get_remote_target_client_internal(target).await
                    };
                    clients.push((target, client));
                }
            }

            // Lock order: targets_map, arn_remotes_map, target_h_mutex, arn_errs_map.
            let mut targets_map = self.targets_map.write().await;
            let mut remotes = self.arn_remotes_map.write().await;
            let mut health = self.target_h_mutex.write().await;
            self.arn_errs_map.write().await.remove(bucket);
            let old_remotes = remotes.remove(bucket).unwrap_or_default();
            health.remove(bucket);
            let old_targets = targets_map.remove(bucket).unwrap_or_default();
            for target in &old_targets {
                self.update_bandwidth_limit(bucket, &target.arn, 0);
            }

            if let Some(new_targets) = targets
                && !new_targets.is_empty()
            {
                let previous: HashMap<_, _> = old_targets.iter().map(|target| (target.arn.as_str(), target)).collect();
                let bucket_remotes = remotes.entry(bucket.to_owned()).or_default();
                let bucket_health = health.entry(bucket.to_owned()).or_default();
                for (target, result) in clients {
                    // Resync and bandwidth edits retain version-addressing knowledge for the
                    // same service and credentials, even through a transient failed build.
                    let previous_versions = previous
                        .get(target.arn.as_str())
                        .filter(|old| {
                            !matches!(&result, Err(BucketTargetError::BucketRemoteArnInvalid { .. }))
                                && same_replication_service(target, old)
                        })
                        .and_then(|_| old_remotes.get(&target.arn))
                        .map(|entry| entry.versions.clone());
                    let client = match result {
                        Ok(mut client) => {
                            client.source_bucket = bucket.to_owned();
                            if let Some(versions) = &previous_versions {
                                client.capabilities.versions = versions.clone();
                            }
                            bucket_health.insert(target.arn.clone(), target_health(&client));
                            self.update_bandwidth_limit(bucket, &target.arn, target.bandwidth_limit);
                            Some(Arc::new(client))
                        }
                        Err(err) => {
                            warn!(
                                bucket = %bucket,
                                arn = %target.arn,
                                endpoint = %target.endpoint,
                                error = %err,
                                "replication target client unavailable; objects for this ARN will not replicate"
                            );
                            None
                        }
                    };
                    // Failed builds retain a timestamped placeholder to rate-limit reloads.
                    bucket_remotes.insert(
                        target.arn.clone(),
                        ArnTarget {
                            versions: client
                                .as_ref()
                                .map(|client| client.capabilities.versions.clone())
                                .or(previous_versions)
                                .unwrap_or_default(),
                            client,
                            last_refresh: OffsetDateTime::now_utc(),
                        },
                    );
                }
                targets_map.insert(bucket.to_string(), new_targets.targets.clone());
            }
        })
    }

    pub fn set<'a>(&'a self, bucket: &'a str, meta: &'a BucketMetadata) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if meta.bucket_targets_unreadable() {
                self.mark_targets_unreadable(bucket).await;
                return;
            }

            self.update_all_targets(bucket, meta.bucket_target_config.as_ref()).await;
        })
    }

    // getRemoteARN gets existing ARN for an endpoint or generates a new one.
    pub fn get_remote_arn<'a>(
        &'a self,
        bucket: &'a str,
        target: Option<&'a BucketTarget>,
        depl_id: &'a str,
    ) -> BoxFuture<'a, (String, bool)> {
        Box::pin(async move {
            let Some(target) = target else {
                return (String::new(), false);
            };

            let targets_map = self.targets_map.read().await;
            let targets = targets_map.get(bucket).map(Vec::as_slice).unwrap_or_default();
            Self::remote_arn_for_targets(targets, target, depl_id)
        })
    }

    /// Resolve create idempotency against the snapshot the caller will persist.
    pub fn remote_arn_for_targets(targets: &[BucketTarget], target: &BucketTarget, depl_id: &str) -> (String, bool) {
        for tgt in targets {
            if tgt.target_type == target.target_type
                && tgt.target_bucket == target.target_bucket
                && target::endpoint_identity(&target.endpoint) == target::endpoint_identity(&tgt.endpoint)
                && tgt
                    .credentials
                    .as_ref()
                    .map(|c| {
                        let default_creds = Credentials::default();
                        c.access_key == target.credentials.as_ref().unwrap_or(&default_creds).access_key
                    })
                    .unwrap_or(false)
            {
                return (tgt.arn.clone(), true);
            }
        }

        if !target.target_type.is_valid() {
            return (String::new(), false);
        }
        let arn = generate_arn(target, depl_id);
        (arn, false)
    }
}

// generate ARN that is unique to this target type
fn generate_arn(t: &BucketTarget, depl_id: &str) -> String {
    let uuid = if depl_id.is_empty() {
        Uuid::new_v4().to_string()
    } else {
        depl_id.to_string()
    };
    let arn = ARN {
        arn_type: t.target_type.clone(),
        id: uuid,
        region: t.region.clone(),
        bucket: t.target_bucket.clone(),
    };
    arn.to_string()
}

#[derive(Debug, Clone)]
pub struct RemoveObjectOptions {
    pub force_delete: bool,
    pub governance_bypass: bool,
    pub replication_delete_marker: bool,
    pub replication_mtime: Option<OffsetDateTime>,
    pub replication_status: ReplicationStatusType,
    pub replication_request: bool,
    pub replication_validity_check: bool,
}

fn build_remove_object_headers(version_id: Option<&str>, opts: &RemoveObjectOptions) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if opts.force_delete {
        insert_header(&mut headers, SUFFIX_FORCE_DELETE, "true");
    }
    if opts.governance_bypass {
        headers.insert(AMZ_OBJECT_LOCK_BYPASS_GOVERNANCE, "true".parse().unwrap());
    }

    if opts.replication_delete_marker {
        insert_header(&mut headers, SUFFIX_SOURCE_DELETEMARKER, "true");
    }

    if let Some(t) = opts.replication_mtime {
        insert_header(&mut headers, SUFFIX_SOURCE_MTIME, t.format(&Rfc3339).unwrap_or_default());
    }

    if !opts.replication_status.is_empty() {
        headers.insert(AMZ_BUCKET_REPLICATION_STATUS, opts.replication_status.as_str().parse().unwrap());
    }

    if let Some(version_id) = version_id {
        insert_header(&mut headers, SUFFIX_SOURCE_VERSION_ID, version_id);
    }

    if opts.replication_request {
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
    }
    if opts.replication_validity_check {
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_CHECK, "true");
    }

    headers
}

/// Resolve the S3 `versionId` query parameter for a target DELETE.
///
/// A replication delete omits the `versionId` query param ONLY when it is
/// propagating a delete-marker CREATION (`replication_delete_marker`), so the
/// target mints its own marker. A version purge / delete-marker purge / force
/// delete must address the exact version — otherwise a generic (non-MinIO /
/// non-RustFS) S3 target ignores the internal `x-*-source-version-id` header
/// and silently creates a delete marker instead of removing the version, while
/// the source stamps `VersionPurgeStatus=Complete` (backlog#799 B8 / #857).
/// Non-replication callers always pass the version through unchanged.
/// The `versionId` a replicated DELETE puts on the wire: none for a
/// delete-marker creation (the target mints the marker; the source version
/// travels in the internal headers for RustFS peers), the addressed version
/// otherwise. A generic S3 target given the version id on a marker-creation
/// DELETE would permanently delete that version instead.
pub fn resolve_delete_api_version_id(version_id: Option<String>, opts: &RemoveObjectOptions) -> Option<String> {
    if opts.replication_request && opts.replication_delete_marker {
        None
    } else {
        version_id
    }
}

/// Resolve the S3 `versionId` query parameter for a replication PUT /
/// CreateMultipartUpload against a remote target.
///
/// MinIO reads the replicated version only from the query string
/// (`putOptsFromReq`); the internal `x-*-source-version-id` headers do not
/// exist there, so without the query a MinIO target mints fresh version ids
/// and the deployments drift apart. RustFS represents the null version
/// internally as the nil UUID while the S3 API addresses it as the literal
/// "null" (the delete path already maps it via `target_delete_version_id`),
/// and an empty id means the source object carries no version: send no query
/// so an unversioned target stays valid.
///
/// A standard S3 target (AWS S3 included) instead rejects this query on PUT /
/// CreateMultipartUpload outright with `InvalidArgument: This operation does
/// not accept a version-id`. Once a target ARN has been observed to reject
/// it (`arn_rejected_query`), it is never sent to that ARN again.
fn resolve_put_api_version_id(source_version_id: &str, arn_rejected_query: bool) -> Option<&str> {
    if arn_rejected_query || source_version_id.is_empty() {
        None
    } else if Uuid::parse_str(source_version_id).is_ok_and(|uuid| uuid.is_nil()) {
        Some(rustfs_filemeta::NULL_VERSION_ID)
    } else {
        Some(source_version_id)
    }
}

/// AWS S3 answers a locked upload without an integrity header with
/// `InvalidRequest: Content-MD5 OR x-amz-checksum- HTTP header is required ...`.
fn is_object_lock_integrity_rejection(code: Option<&str>, message: Option<&str>) -> bool {
    code == Some("InvalidRequest") && message.is_some_and(|m| m.contains("Content-MD5 OR x-amz-checksum-"))
}

/// True when a PUT / CreateMultipartUpload service error is the standard S3
/// rejection of a `versionId` query on those operations (AWS S3 and other
/// strict S3-compatible targets; MinIO/RustFS peers accept the query).
fn is_put_version_id_query_rejected(code: Option<&str>, message: Option<&str>) -> bool {
    code == Some("InvalidArgument") && message.is_some_and(|m| m.to_ascii_lowercase().contains("version-id"))
}

/// Resolve the S3 `versionId` for a proxied read against a remote target.
/// RustFS represents the null version internally as the nil UUID while the S3
/// API addresses it as the literal "null" (same mapping as
/// [`resolve_put_api_version_id`]); empty means "no version requested".
pub(crate) fn resolve_read_api_version_id(version_id: Option<String>) -> Option<String> {
    let version_id = version_id?;
    let trimmed = version_id.trim();
    if trimmed.is_empty() {
        None
    } else if Uuid::parse_str(trimmed).is_ok_and(|uuid| uuid.is_nil()) {
        Some(rustfs_filemeta::NULL_VERSION_ID.to_string())
    } else {
        Some(trimmed.to_string())
    }
}

/// Outbound header set for a proxied read: the caller-provided passthrough
/// headers (client SSE-C key family, conditional headers) plus the anti-loop
/// `source-proxy-request` marker in both the x-rustfs- and x-minio- prefixes
/// (a MinIO target only understands the latter). Never adds
/// `source-replication-check`: that exemption channel belongs exclusively to
/// the replication worker's HEAD.
fn proxy_outbound_headers(mut extra_headers: HeaderMap) -> HeaderMap {
    insert_header(&mut extra_headers, SUFFIX_SOURCE_PROXY_REQUEST, "true");
    extra_headers
}

/// Copy `headers` onto an SDK request inside `customize().map_request` (runs
/// before signing, so the headers join the SigV4 canonical request).
fn apply_extra_headers(mut req: HttpRequest, headers: &HeaderMap) -> Result<HttpRequest, std::convert::Infallible> {
    for (k, v) in headers.iter() {
        req.headers_mut()
            .insert(k.as_str().to_string(), v.to_str().unwrap_or("").to_string());
    }
    Ok(req)
}

async fn new_replica_repair_client(spec: &RemoteS3EndpointSpec, origin: &str, ca_cert_pem: Option<String>) -> Option<S3Client> {
    let parsed = ReplicaRepairEndpoint::parse(origin).ok()?;
    let (secure, authority) = target::split_endpoint_scheme(&parsed.origin);
    let mut spec = spec.clone();
    spec.endpoint = authority.to_owned();
    spec.secure = secure?;
    spec.path_style = PathStyle::Path;
    // Data-plane TLS exceptions do not apply to the management origin.
    spec.skip_tls_verify = false;
    spec.ca_cert_pem = ca_cert_pem;
    build_remote_s3_client(&spec).await.ok()
}

fn replica_metadata_repair_request(
    mut req: HttpRequest,
    route: &str,
    bucket: &str,
    expected: Uuid,
    verify_only: bool,
) -> Result<HttpRequest, std::io::Error> {
    let mut uri = req.uri().parse::<http::Uri>().map_err(std::io::Error::other)?.into_parts();
    let mut path = format!("{route}/{}?destinationDeploymentId={expected}", urlencoding::encode(bucket));
    if verify_only {
        path.push_str("&verifyDestination=true");
    }
    uri.path_and_query = Some(path.parse().map_err(std::io::Error::other)?);
    let uri = http::Uri::from_parts(uri).map_err(std::io::Error::other)?;
    req.set_uri(uri.to_string()).map_err(std::io::Error::other)?;
    req.set_method("POST").map_err(std::io::Error::other)?;
    Ok(req)
}

/// Append `versionId=<id>` to an already-built request URI. aws-sdk-s3's
/// `PutObjectInput` / `CreateMultipartUploadInput` expose no version id
/// member, so the query is spliced in via `map_request`, which runs at
/// `modify_before_signing`: the parameter becomes part of the SigV4 canonical
/// request.
pub fn append_version_id_query(uri: &str, version_id: &str) -> String {
    let separator = if uri.contains('?') { '&' } else { '?' };
    format!("{uri}{separator}versionId={}", urlencoding::encode(version_id))
}

#[derive(Debug, Clone)]
pub struct AdvancedPutOptions {
    pub source_version_id: String,
    pub source_etag: String,
    pub replication_status: ReplicationStatusType,
    pub source_mtime: OffsetDateTime,
    pub replication_request: bool,
    pub retention_timestamp: OffsetDateTime,
    pub tagging_timestamp: OffsetDateTime,
    pub legalhold_timestamp: OffsetDateTime,
    pub replication_validity_check: bool,
}

impl Default for AdvancedPutOptions {
    fn default() -> Self {
        Self {
            source_version_id: "".to_string(),
            source_etag: "".to_string(),
            replication_status: ReplicationStatusType::Pending,
            source_mtime: OffsetDateTime::now_utc(),
            replication_request: false,
            // UNIX_EPOCH means "never modified": header() must not emit a
            // timestamp header for it, otherwise a receiver would treat an
            // unset category as a modification made right now.
            retention_timestamp: OffsetDateTime::UNIX_EPOCH,
            tagging_timestamp: OffsetDateTime::UNIX_EPOCH,
            legalhold_timestamp: OffsetDateTime::UNIX_EPOCH,
            replication_validity_check: false,
        }
    }
}

/// Whether the PUT itself carries Object Lock parameters.
fn put_carries_object_lock_params(opts: &PutObjectOptions) -> bool {
    opts.mode.is_some() || opts.retain_until_date.unix_timestamp() != 0 || opts.legalhold.is_some()
}

fn has_integrity_header(headers: &HeaderMap) -> bool {
    headers.keys().any(|name| {
        let name = name.as_str();
        name.starts_with("x-amz-checksum-") || name == "x-amz-sdk-checksum-algorithm" || name == "content-md5"
    })
}

/// Decide how a replication PUT satisfies the Object Lock integrity rule from
/// the headers it is about to send (the pure decision lives in the replication crate, re-exported through the replication boundary).
/// `target_locked` reports that the target bucket applies a default
/// retention, so the rule holds even when the PUT names no retention.
fn object_lock_put_integrity_for(headers: &HeaderMap, opts: &PutObjectOptions, target_locked: bool) -> ObjectLockIntegrity {
    let lock_params = target_locked || put_carries_object_lock_params(opts);
    let plaintext_end_to_end = !headers.contains_key("x-amz-server-side-encryption")
        && !headers.contains_key("x-amz-server-side-encryption-customer-algorithm")
        && !rustfs_utils::http::has_ssec_transport_headers(headers);
    object_lock_put_integrity(
        lock_params,
        has_integrity_header(headers),
        plaintext_end_to_end,
        Some(opts.internal.source_etag.as_str()),
    )
}

/// The subset of the target's PutObject response replication audits.
#[derive(Debug, Clone)]
pub struct RemotePutObjectResponse {
    /// Version id the target assigned (`x-amz-version-id`).
    pub version_id: Option<String>,
    /// ETag of what the target stored; `None` when the target withheld it or
    /// when its encryption mode (SSE-KMS / SSE-C) makes it incomparable to
    /// the source ETag. `None` is therefore "not decidable", never evidence.
    pub etag: Option<String>,
}

#[derive(Clone)]
pub struct PutObjectOptions {
    pub user_metadata: HashMap<String, String>,
    pub user_tags: HashMap<String, String>,
    //pub progress: ReaderImpl,
    pub content_type: String,
    pub content_encoding: String,
    pub content_disposition: String,
    pub content_language: String,
    pub cache_control: String,
    pub expires: OffsetDateTime,
    pub mode: Option<ObjectLockRetentionMode>,
    pub retain_until_date: OffsetDateTime,
    //pub server_side_encryption: encrypt::ServerSide,
    pub num_threads: u64,
    pub storage_class: String,
    pub website_redirect_location: String,
    pub part_size: u64,
    pub legalhold: Option<ObjectLockLegalHoldStatus>,
    pub send_content_md5: bool,
    pub disable_content_sha256: bool,
    pub disable_multipart: bool,
    pub auto_checksum: Option<ChecksumMode>,
    pub checksum: Option<ChecksumMode>,
    pub concurrent_stream_parts: bool,
    pub internal: AdvancedPutOptions,
    pub custom_header: HeaderMap,
}

impl Default for PutObjectOptions {
    fn default() -> Self {
        Self {
            user_metadata: HashMap::new(),
            user_tags: HashMap::new(),
            //progress: ReaderImpl::Body(Bytes::new()),
            content_type: "".to_string(),
            content_encoding: "".to_string(),
            content_disposition: "".to_string(),
            content_language: "".to_string(),
            cache_control: "".to_string(),
            expires: OffsetDateTime::UNIX_EPOCH,
            mode: None,
            retain_until_date: OffsetDateTime::UNIX_EPOCH,
            //server_side_encryption: encrypt.ServerSide::default(),
            num_threads: 0,
            storage_class: "".to_string(),
            website_redirect_location: "".to_string(),
            part_size: 0,
            legalhold: None,
            send_content_md5: false,
            disable_content_sha256: false,
            disable_multipart: false,
            auto_checksum: None,
            checksum: None,
            concurrent_stream_parts: false,
            internal: AdvancedPutOptions::default(),
            custom_header: HeaderMap::new(),
        }
    }
}

/// HTTP-date in its preferred IMF-fixdate form, e.g. `Wed, 21 Oct 2037 07:28:00 GMT`.
/// The zone is literal, so format a UTC clock reading.
const HTTP_DATE: &[FormatItem<'static>] =
    format_description!("[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT");

impl PutObjectOptions {
    #[allow(dead_code, reason = "optional If-Match condition for target uploads (backlog#1823)")]
    fn set_match_etag(&mut self, etag: &str) {
        if etag == "*" {
            self.custom_header
                .insert("If-Match", HeaderValue::from_str("*").expect("err"));
        } else {
            self.custom_header
                .insert("If-Match", HeaderValue::from_str(&format!("\"{etag}\"")).expect("err"));
        }
    }

    #[allow(dead_code, reason = "optional If-None-Match condition for target uploads (backlog#1823)")]
    fn set_match_etag_except(&mut self, etag: &str) {
        if etag == "*" {
            self.custom_header
                .insert("If-None-Match", HeaderValue::from_str("*").expect("err"));
        } else {
            self.custom_header
                .insert("If-None-Match", HeaderValue::from_str(&format!("\"{etag}\"")).expect("err"));
        }
    }

    /// Insert `value` as header `name`, skipping values that are not valid
    /// HTTP header values (with a warning) instead of panicking mid-replication.
    fn insert_checked(header: &mut HeaderMap, name: &'static str, value: &str) {
        match HeaderValue::from_str(value) {
            Ok(v) => {
                header.insert(name, v);
            }
            Err(_) => warn!("skipping header {} with invalid value", name),
        }
    }

    pub fn header(&self) -> HeaderMap {
        let mut header = HeaderMap::new();

        let mut content_type = self.content_type.clone();
        if content_type.is_empty() {
            content_type = "application/octet-stream".to_string();
        }
        match HeaderValue::from_str(&content_type) {
            Ok(v) => {
                header.insert("Content-Type", v);
            }
            Err(_) => {
                warn!("invalid Content-Type header value, falling back to application/octet-stream");
                header.insert("Content-Type", HeaderValue::from_static("application/octet-stream"));
            }
        }

        if !self.content_encoding.is_empty() {
            Self::insert_checked(&mut header, "Content-Encoding", &self.content_encoding);
        }
        if !self.content_disposition.is_empty() {
            Self::insert_checked(&mut header, "Content-Disposition", &self.content_disposition);
        }
        if !self.content_language.is_empty() {
            Self::insert_checked(&mut header, "Content-Language", &self.content_language);
        }
        if !self.cache_control.is_empty() {
            Self::insert_checked(&mut header, "Cache-Control", &self.cache_control);
        }

        if self.expires.unix_timestamp() != 0 {
            // `Expires` is an HTTP-date (RFC 9110 IMF-fixdate), unlike the
            // RFC 3339 object-lock and replication timestamps below. A RustFS
            // target rejects any other shape on PutObject, and a MinIO target
            // stores it but then leaves the header out of its responses.
            match self.expires.to_offset(UtcOffset::UTC).format(HTTP_DATE) {
                Ok(expires) => Self::insert_checked(&mut header, "Expires", &expires),
                Err(err) => warn!("skipping Expires header, format failed: {}", err),
            }
        }

        if let Some(mode) = &self.mode {
            Self::insert_checked(&mut header, AMZ_OBJECT_LOCK_MODE, mode.as_str());
        }

        if self.retain_until_date.unix_timestamp() != 0 {
            match self.retain_until_date.format(&Rfc3339) {
                Ok(retain_until) => Self::insert_checked(&mut header, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE, &retain_until),
                Err(err) => warn!("skipping object-lock retain-until-date header, format failed: {}", err),
            }
        }

        if let Some(legalhold) = &self.legalhold {
            Self::insert_checked(&mut header, AMZ_OBJECT_LOCK_LEGAL_HOLD, legalhold.as_str());
        }

        if !self.storage_class.is_empty() {
            Self::insert_checked(&mut header, AMZ_STORAGE_CLASS, &self.storage_class);
        }

        if !self.website_redirect_location.is_empty() {
            Self::insert_checked(&mut header, AMZ_WEBSITE_REDIRECT_LOCATION, &self.website_redirect_location);
        }

        if !self.internal.replication_status.as_str().is_empty() {
            Self::insert_checked(&mut header, AMZ_BUCKET_REPLICATION_STATUS, self.internal.replication_status.as_str());
        }

        // MinIO PutObjectOptions.Header parity: object tags travel on the
        // `x-amz-tagging` header (form-urlencoded). `replication_put_object_options`
        // fills `user_tags` from the source version; without this header the
        // whole-object transport delivered a tagless replica, so tag edits
        // never reached the peer and the receiver-side LWW comparison
        // (rustfs/backlog#1953) had nothing to judge.
        if !self.user_tags.is_empty() {
            let mut tags: Vec<(&String, &String)> = self.user_tags.iter().collect();
            tags.sort();
            let mut encoded = url::form_urlencoded::Serializer::new(String::new());
            for (key, value) in tags {
                encoded.append_pair(key, value);
            }
            Self::insert_checked(&mut header, AMZ_OBJECT_TAGGING_LOWER, &encoded.finish());
        }

        for (k, v) in &self.user_metadata {
            let Ok(header_value) = HeaderValue::from_str(v) else {
                warn!("skipping user metadata header with invalid value: {}", k);
                continue;
            };
            if is_amz_header(k) || is_standard_header(k) || is_storageclass_header(k) || is_rustfs_header(k) || is_minio_header(k)
            {
                if let Ok(header_name) = HeaderName::from_bytes(k.as_bytes()) {
                    header.insert(header_name, header_value);
                }
            } else if let Ok(header_name) = HeaderName::from_bytes(format!("x-amz-meta-{k}").as_bytes()) {
                header.insert(header_name, header_value);
            }
        }

        for (k, v) in self.custom_header.iter() {
            header.insert(k.clone(), v.clone());
        }

        if !self.internal.source_version_id.is_empty() {
            insert_header(&mut header, SUFFIX_SOURCE_VERSION_ID, &self.internal.source_version_id);
        }
        if !self.internal.source_etag.is_empty() {
            insert_header(&mut header, SUFFIX_SOURCE_ETAG, &self.internal.source_etag);
        }
        if self.internal.source_mtime.unix_timestamp() != 0 {
            insert_header(
                &mut header,
                SUFFIX_SOURCE_MTIME,
                self.internal.source_mtime.format(&Rfc3339).unwrap_or_default(),
            );
        }

        for (suffix, timestamp) in [
            (SUFFIX_SOURCE_REPLICATION_TAGGING_TIMESTAMP, self.internal.tagging_timestamp),
            (SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, self.internal.retention_timestamp),
            (SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, self.internal.legalhold_timestamp),
        ] {
            if timestamp.unix_timestamp() != 0 {
                insert_header(&mut header, suffix, timestamp.format(&Rfc3339).unwrap_or_default());
            }
        }

        if self.internal.replication_request {
            insert_header(&mut header, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        }

        header
    }

    #[allow(dead_code, reason = "reserved target upload validation hook (backlog#1823)")]
    fn validate(&self, _c: Arc<TargetClient>) -> Result<(), std::io::Error> {
        //if self.checksum.is_set() {
        /*if !self.trailing_header_support {
            return Err(Error::from(err_invalid_argument("Checksum requires Client with TrailingHeaders enabled")));
        }*/
        /*else if self.override_signer_type == SignatureType::SignatureV2 {
            return Err(Error::from(err_invalid_argument("Checksum cannot be used with v2 signatures")));
        }*/
        //}

        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub struct PutObjectPartOptions {
    pub md5_base64: String,
    pub sha256_hex: String,
    //pub sse: encrypt.ServerSide,
    pub custom_header: HeaderMap,
    pub trailer: HeaderMap,
    pub disable_content_sha256: bool,
    /// Have the SDK compute a CRC32 of the part and send it as a trailer.
    /// Set exactly when the upload was created announcing CRC32, so the
    /// target expects that checksum on every part.
    pub sdk_crc32: bool,
}

#[derive(Debug)]
pub struct S3ClientError {
    pub error: String,
    pub status_code: Option<StatusCode>,
    pub code: Option<String>,
    pub message: Option<String>,
}
impl S3ClientError {
    pub fn new(value: impl Into<String>) -> Self {
        Self::with_metadata(value, None, None, None)
    }

    pub fn with_metadata(
        error: impl Into<String>,
        status_code: Option<StatusCode>,
        code: Option<String>,
        message: Option<String>,
    ) -> Self {
        S3ClientError {
            error: error.into(),
            status_code,
            code,
            message,
        }
    }

    pub fn add_message(self, message: impl Into<String>) -> Self {
        S3ClientError {
            error: format!("{}: {}", message.into(), self.error),
            status_code: self.status_code,
            code: self.code,
            message: self.message,
        }
    }
}

impl<T: aws_sdk_s3::error::ProvideErrorMetadata> From<T> for S3ClientError {
    fn from(value: T) -> Self {
        let code = value.code().map(String::from);
        let message = value.message().map(String::from);
        let error = match (code.as_deref(), message.as_deref()) {
            (Some(code), Some(message)) => format!("{code}: {message}"),
            (Some(code), None) => code.to_string(),
            (None, Some(message)) => message.to_string(),
            (None, None) => "unknown remote error".to_string(),
        };

        S3ClientError::with_metadata(error, None, code, message)
    }
}

impl std::error::Error for S3ClientError {}

impl std::fmt::Display for S3ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.error)
    }
}

/// How long the connection may take nothing of an upload before the SDK gives
/// the request up. Its default of 5 seconds is shorter than ordinary pauses on a
/// slow link: the kernel asks for more only once a good part of the send buffer
/// has drained, and a lost packet can hold the rest back for seconds. An upload
/// that still moves is bounded by its operation budget.
const REPLICATION_UPLOAD_STALL_GRACE: Duration = Duration::from_secs(20);

/// Replication request budgets, snapshotted when a target client is built.
/// Streamed GET bodies are not subject to the upload-response budget.
#[derive(Debug, Clone, Copy)]
pub struct TargetRequestTimeouts {
    request: Duration,
    complete: Duration,
    minimum_transfer_rate: u64,
}

impl Default for TargetRequestTimeouts {
    fn default() -> Self {
        Self {
            request: Duration::from_secs(60),
            complete: Duration::from_secs(15 * 60),
            minimum_transfer_rate: 1024 * 1024,
        }
    }
}

impl TargetRequestTimeouts {
    fn from_env() -> Self {
        let defaults = Self::default();
        let seconds = |name: &str, fallback: Duration| {
            let value = rustfs_utils::get_env_u64(name, fallback.as_secs());
            Duration::from_secs(if (1..=86400).contains(&value) {
                value
            } else {
                fallback.as_secs()
            })
        };
        let minimum_transfer_rate =
            rustfs_utils::get_env_u64("RUSTFS_REPLICATION_MIN_TRANSFER_RATE_BYTES_PER_SEC", defaults.minimum_transfer_rate);
        Self {
            request: seconds("RUSTFS_REPLICATION_REQUEST_TIMEOUT_SECS", defaults.request),
            complete: seconds("RUSTFS_REPLICATION_COMPLETE_TIMEOUT_SECS", defaults.complete),
            minimum_transfer_rate: if minimum_transfer_rate == 0 {
                defaults.minimum_transfer_rate
            } else {
                minimum_transfer_rate
            },
        }
    }

    fn upload_timeout(self, size: i64) -> Result<Duration, S3ClientError> {
        let size = u64::try_from(size).map_err(|_| S3ClientError::new("replication upload size must be non-negative"))?;
        // The SDK can make three attempts. Leave transmission headroom for
        // all three; the separate response deadline still bounds a trickling
        // target after each upload finishes.
        let attempts = match REPLICATION_TARGET_RETRY_POLICY {
            RemoteS3RetryPolicy::Disabled => 1,
            RemoteS3RetryPolicy::Standard { max_attempts } => u64::from(max_attempts.max(1)),
        };
        let seconds = size
            .div_ceil(self.minimum_transfer_rate)
            .checked_mul(attempts)
            .ok_or_else(|| S3ClientError::new("replication upload timeout exceeds supported duration"))?;
        let timeout = self
            .request
            .checked_add(Duration::from_secs(seconds))
            .ok_or_else(|| S3ClientError::new("replication upload timeout exceeds supported duration"))?;
        if Instant::now().checked_add(timeout).is_none() {
            return Err(S3ClientError::new("replication upload timeout exceeds supported duration"));
        }
        Ok(timeout)
    }

    fn upload_override(self, size: i64) -> Result<aws_sdk_s3::config::Builder, S3ClientError> {
        Ok(aws_sdk_s3::config::Builder::new()
            .timeout_config(
                aws_smithy_types::timeout::TimeoutConfig::builder()
                    .operation_timeout(self.upload_timeout(size)?)
                    .build(),
            )
            .stalled_stream_protection(
                aws_sdk_s3::config::StalledStreamProtectionConfig::enabled()
                    .grace_period(REPLICATION_UPLOAD_STALL_GRACE)
                    .build(),
            )
            .interceptor(UploadResponseDeadline(self.request)))
    }
}

/// Tell the endpoint when an upload succeeded, ran out of its budget, or was
/// given up by the SDK because the connection stopped taking its body.
fn report_upload<T, E>(meter: Option<&UploadMeter>, result: &Result<T, SdkError<E>>) {
    let Some(meter) = meter else {
        return;
    };
    let slow = match result {
        Ok(_) => {
            meter.completed();
            false
        }
        Err(SdkError::TimeoutError(_)) => true,
        Err(SdkError::DispatchFailure(failure)) => failure.is_timeout(),
        _ => false,
    };
    if slow {
        meter.gave_up();
    }
}

#[derive(Debug)]
pub struct TargetClient {
    pub(crate) source_bucket: String,
    pub(crate) capabilities: TargetCapabilities,
    /// Limits concurrent object uploads to this client's endpoint; `None` leaves
    /// them bounded only by the replication worker pools.
    pub(crate) upload_slots: Option<Arc<EndpointUploadSlots>>,
    pub endpoint: String,
    pub credentials: Option<Credentials>,
    pub bucket: String,
    pub storage_class: String,
    pub disable_proxy: bool,
    pub arn: String,
    pub reset_id: String,
    /// Deployment id of the site-replication peer this target was derived
    /// for; empty for an operator-configured bucket-replication target.
    pub site_peer_deployment_id: String,
    pub(crate) replica_repair_endpoint: Option<(ReplicaRepairEndpoint, RemoteS3EndpointSpec)>,
    pub secure: bool,
    pub health_check_duration: Duration,
    pub replicate_sync: bool,
    pub client: Arc<S3Client>,
    pub timeouts: TargetRequestTimeouts,
}

/// A version or delete marker as the listing of a target shows it.
struct ListedVersion {
    key: String,
    version_id: Option<String>,
    written: Option<aws_sdk_s3::primitives::DateTime>,
}

impl ListedVersion {
    /// The listing has no more than milliseconds. A version of the same moment is not older.
    fn is_older_than(&self, time: OffsetDateTime) -> bool {
        self.written
            .is_some_and(|written| written.as_nanos() / 1_000_000 < time.unix_timestamp_nanos() / 1_000_000)
    }

    fn is_null(&self) -> bool {
        self.version_id.as_deref().is_none_or(|id| id.is_empty() || id == "null")
    }
}

impl TargetClient {
    /// Wait for a slot to upload one object version (all of its parts) to this
    /// client's endpoint. Hold it until the upload is finished; take it before
    /// any request is sent, so time spent queued is not charged to a request's
    /// operation deadline.
    pub(crate) async fn acquire_upload_slot(&self) -> Option<UploadSlot> {
        self.upload_slots.as_ref()?.acquire().await
    }

    /// Follow an upload request of `size` bytes, so that the endpoint's limit can
    /// adapt to its rate. That of a target with a bandwidth limit is left out:
    /// its uploads are slow by request, whatever the link carries.
    fn meter_upload(&self, size: i64, body: ByteStream) -> Result<(Option<UploadMeter>, ByteStream), S3ClientError> {
        let Some(slots) = self.upload_slots.as_ref() else {
            return Ok((None, body));
        };
        let budget = self.timeouts.upload_timeout(size)?;
        let size = u64::try_from(size).unwrap_or_default();
        if runtime_sources::bucket_monitor().is_some_and(|monitor| monitor.is_throttled(&self.source_bucket, &self.arn)) {
            return Ok((Some(slots.start_throttled_upload(size, budget)), body));
        }
        let meter = slots.start_upload(size, budget);
        let body = meter.body(body);
        Ok((Some(meter), body))
    }

    pub(crate) async fn head_replica_checksum(
        &self,
        object: &str,
        version_id: &str,
    ) -> Result<HeadObjectOutput, HeadObjectSdkError> {
        let mut headers = proxy_outbound_headers(HeaderMap::new());
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_CHECK, "true");
        self.client
            .head_object()
            .bucket(&self.bucket)
            .key(object)
            .version_id(version_id)
            .checksum_mode(ChecksumMode::Enabled)
            .customize()
            .map_request(move |req| apply_extra_headers(req, &headers))
            .send()
            .await
            .map_err(Box::new)
    }

    async fn site_replica_repair_client(
        &self,
        configured_target: &BucketTarget,
        resolve: &SiteReplicaRepairEndpointResolver<'_>,
    ) -> Result<Option<(S3Client, Uuid)>, ReplicaTagRepairError> {
        let Ok(deployment) = Uuid::parse_str(&self.site_peer_deployment_id) else {
            // Legacy site targets can have non-UUID deployment IDs.
            return Ok(None);
        };
        if deployment.is_nil() {
            return Ok(None);
        }
        let peer = rustfs_madmin::PeerInfo {
            deployment_id: self.site_peer_deployment_id.clone(),
            endpoint: self.endpoint.clone(),
            skip_tls_verify: configured_target.skip_tls_verify,
            ca_cert_pem: configured_target.ca_cert_pem.clone(),
            ..Default::default()
        };
        let Some(admin) = resolve(peer).await.map_err(|_| ReplicaTagRepairError::Refused)? else {
            return Ok(None);
        };
        let spec = RemoteS3EndpointSpec::from(configured_target);
        let client = new_replica_repair_client(&spec, &admin.origin, Some(admin.ca_cert_pem))
            .await
            .ok_or(ReplicaTagRepairError::Refused)?;
        Ok(Some((client, deployment)))
    }

    pub(crate) async fn repair_replica_tags(
        &self,
        repair: &crate::bucket::replication::ReplicaTagRepairRequest,
        site_admin: SiteReplicaRepairTransport<'_>,
    ) -> Result<Option<String>, ReplicaTagRepairError> {
        let payload = serde_json::to_vec(repair).map_err(|_| ReplicaTagRepairError::Refused)?;
        self.send_replica_metadata_repair(
            crate::bucket::replication::REPLICA_TAG_REPAIR_PATH,
            &repair.key,
            payload,
            Some(site_admin),
        )
        .await
    }

    pub(crate) async fn repair_replica_from_evidence(
        &self,
        evidence: &crate::bucket::replication::LegacyReplicaRepairEvidence,
        site_admin: SiteReplicaRepairTransport<'_>,
    ) -> Result<Option<String>, ReplicaTagRepairError> {
        let payload = serde_json::to_vec(evidence).map_err(|_| ReplicaTagRepairError::Refused)?;
        self.send_replica_metadata_repair(
            crate::bucket::replication::AUDITED_REPLICA_REPAIR_PATH,
            &evidence.key,
            payload,
            Some(site_admin),
        )
        .await
    }

    async fn send_replica_metadata_repair(
        &self,
        route: &'static str,
        key: &str,
        payload: Vec<u8>,
        site_admin: Option<SiteReplicaRepairTransport<'_>>,
    ) -> Result<Option<String>, ReplicaTagRepairError> {
        let (client, deployment) = if self.is_site_replication_peer() {
            let (target, resolve) = site_admin.ok_or(ReplicaTagRepairError::Unsupported)?;
            self.site_replica_repair_client(target, resolve)
                .await?
                .ok_or(ReplicaTagRepairError::Unsupported)?
        } else if let Some((binding, spec)) = &self.replica_repair_endpoint {
            let deployment = binding
                .deployment_id
                .filter(|id| !id.is_nil())
                .ok_or(ReplicaTagRepairError::Unsupported)?;
            let client = new_replica_repair_client(spec, &binding.origin, None)
                .await
                .ok_or(ReplicaTagRepairError::Refused)?;
            (client, deployment)
        } else {
            return Err(ReplicaTagRepairError::Unsupported);
        };
        let digest = rustfs_utils::crypto::hex_sha256(&payload, str::to_owned);
        let bucket = self.bucket.clone();
        // The SDK provides signing and the configured transport. The wire request
        // is always the dedicated POST; a rewrite failure sends no request.
        client
            .put_object()
            .bucket(&self.bucket)
            .key(key)
            .body(ByteStream::from(payload))
            .content_type("application/json")
            .customize()
            .map_request(move |req| {
                let mut req = replica_metadata_repair_request(req, route, &bucket, deployment, false)?;
                req.headers_mut().insert(REPLICA_REPAIR_GUARDED_DIGEST_HEADER, digest.clone());
                Ok::<_, std::io::Error>(req)
            })
            .send()
            .await
            .map(|output| output.version_id)
            .map_err(|err| match err.raw_response().map(|response| response.status().as_u16()) {
                Some(404 | 405 | 501) => ReplicaTagRepairError::Unsupported,
                Some(409 | 412) => ReplicaTagRepairError::Conflict,
                _ => ReplicaTagRepairError::Refused,
            })
    }

    async fn replica_repair_deployment(&self) -> Option<Uuid> {
        let probe = ReplicaRepairProbe::default();
        let versioning = self
            .client
            .get_bucket_versioning()
            .bucket(&self.bucket)
            .customize()
            .map_request(|mut req| {
                req.headers_mut().insert(REPLICA_REPAIR_DEPLOYMENT_HEADER, "true");
                Ok::<_, std::convert::Infallible>(req)
            })
            .interceptor(probe.clone())
            .send()
            .await
            .ok()?;
        if !replication_target_versioning_enabled(versioning.status.as_ref()) {
            return None;
        }
        probe.result().1
    }

    async fn confirm_replica_repair_destination(&self, client: &S3Client, deployment: Uuid) -> bool {
        let probe = ReplicaRepairProbe::default();
        let bucket = self.bucket.clone();
        let result = client
            .put_object()
            .bucket(&self.bucket)
            .key("replica-repair-check")
            .customize()
            .map_request(move |request| {
                replica_metadata_repair_request(
                    request,
                    crate::bucket::replication::REPLICA_TAG_REPAIR_PATH,
                    &bucket,
                    deployment,
                    true,
                )
            })
            .interceptor(probe.clone())
            .send()
            .await;
        result.is_ok() && probe.result() == (204, Some(deployment))
    }

    fn is_published_in(self: &Arc<Self>, remotes: &BucketArnMap<ArnTarget>) -> bool {
        remotes
            .get(&self.source_bucket)
            .and_then(|entries| entries.get(&self.arn))
            .and_then(|entry| entry.client.as_ref())
            .is_some_and(|current| Arc::ptr_eq(current, self))
    }

    /// Version addressing learned by this client from the selected remote.
    pub fn version_identity_capability(&self) -> VersionIdentityCapability {
        *self
            .capabilities
            .versions
            .version_identity
            .read()
            .unwrap_or_else(|err| err.into_inner())
    }

    /// Record the verdict on the client that performed the audit.
    pub fn record_version_identity_capability(&self, capability: VersionIdentityCapability) {
        *self
            .capabilities
            .versions
            .version_identity
            .write()
            .unwrap_or_else(|err| err.into_inner()) = capability;
    }

    fn put_version_id_query_rejected(&self) -> bool {
        self.capabilities
            .versions
            .put_version_id_query_rejected
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn record_put_version_id_query_rejected(&self) {
        self.capabilities
            .versions
            .put_version_id_query_rejected
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    /// Cached SSE-C audit and whether its TTL has elapsed; a new client needs an audit.
    pub fn ssec_passthrough_capability(&self) -> (SsecPassthroughCapability, bool) {
        self.capabilities
            .ssec_passthrough
            .read()
            .unwrap_or_else(|err| err.into_inner())
            .as_ref()
            .map_or((SsecPassthroughCapability::Unknown, false), |record| {
                (record.capability, record.recorded_at.elapsed() >= SSEC_PASSTHROUGH_CAPABILITY_TTL)
            })
    }

    /// Record SSE-C evidence only for the client whose credentials were used.
    pub fn record_ssec_passthrough_capability(&self, capability: SsecPassthroughCapability) {
        *self
            .capabilities
            .ssec_passthrough
            .write()
            .unwrap_or_else(|err| err.into_inner()) = Some(SsecPassthroughRecord {
            capability,
            recorded_at: Instant::now(),
        });
    }

    /// Whether `bucket` applies a default retention, which locks every
    /// upload into it: AWS S3 then refuses a PutObject or UploadPart without
    /// `Content-MD5` or an `x-amz-checksum-*` header even when the request
    /// names no retention of its own. `None` when the target did not answer
    /// the probe (credentials scoped to replication may not read the
    /// configuration, and not every S3 service serves it).
    pub(crate) async fn target_default_retention(&self, bucket: &str) -> Option<bool> {
        if self
            .capabilities
            .integrity_rejected
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return Some(true);
        }
        let cached = *self
            .capabilities
            .default_retention
            .read()
            .unwrap_or_else(|err| err.into_inner());
        if let Some(record) = cached
            && record.recorded_at.elapsed() < TARGET_DEFAULT_RETENTION_PROBE_TTL
        {
            return record.default_retention;
        }
        let default_retention = match self.object_lock_default_retention(bucket).await {
            Ok(default_retention) => Some(default_retention),
            Err(err) => {
                // Warn when the state changes, not on every re-probe of a target
                // that never serves the configuration. The remote message can
                // echo request details; log only its code.
                if cached.is_none_or(|record| record.default_retention.is_some()) {
                    warn!(
                        event = "replication_target_object_lock_unknown",
                        result = "content_md5_only",
                        target_bucket = %bucket,
                        endpoint = %self.endpoint,
                        remote_code = err.code.as_deref().unwrap_or("none"),
                        "target bucket default retention could not be read; replication writes carry Content-MD5 when it is known"
                    );
                }
                None
            }
        };
        self.record_target_default_retention(default_retention);
        default_retention
    }

    /// Whether every UploadPart of a multipart upload created with `opts`
    /// into `bucket` must carry `Content-MD5` or an `x-amz-checksum-*`
    /// header: the upload names its own Object Lock parameters, or the bucket
    /// applies a default retention. An unanswered probe counts as no, as for
    /// PutObject: announcing a checksum reframes every part as aws-chunked,
    /// which some targets refuse. A refused part settles the question for the
    /// retry through [`Self::record_object_lock_integrity_rejection`].
    pub(crate) async fn multipart_parts_need_integrity(&self, bucket: &str, opts: &PutObjectOptions) -> bool {
        put_carries_object_lock_params(opts) || self.target_default_retention(bucket).await == Some(true)
    }

    /// The target refused a write for lacking an integrity header, so it
    /// locks uploads whatever the probe said; the next attempt carries one.
    fn record_object_lock_integrity_rejection(&self, code: Option<&str>, message: Option<&str>) {
        if is_object_lock_integrity_rejection(code, message) {
            self.capabilities
                .integrity_rejected
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }

    pub(crate) fn record_target_default_retention(&self, default_retention: Option<bool>) {
        *self
            .capabilities
            .default_retention
            .write()
            .unwrap_or_else(|err| err.into_inner()) = Some(TargetDefaultRetentionRecord {
            default_retention,
            recorded_at: Instant::now(),
        });
    }

    /// Whether the target is a site-replication peer. Peers share bucket
    /// configuration and IAM, and are required to hold KMS keys under the
    /// same names; an operator-configured target promises neither.
    pub fn is_site_replication_peer(&self) -> bool {
        !self.site_peer_deployment_id.is_empty()
    }

    fn credentials_expired_at(&self, now: jiff::Timestamp) -> bool {
        self.credentials
            .as_ref()
            .and_then(Credentials::effective_expiration)
            .is_some_and(|expiration| expiration <= now)
    }

    pub fn to_url(&self) -> Url {
        Url::parse(&self.endpoint).unwrap()
    }

    pub fn bucket_exists<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<bool, S3ClientError>> {
        Box::pin(async move {
            match self.client.head_bucket().bucket(bucket).send().await {
                Ok(_) => Ok(true),
                Err(e) => match e {
                    SdkError::ServiceError(oe) => match oe.into_err() {
                        HeadBucketError::NotFound(_) => Ok(false),
                        other => {
                            warn!(
                                "failed to check bucket exists for bucket:{bucket} please check the bucket name and credentials, error:{:?}",
                                other
                            );
                            let message = other.meta().meta();
                            Err(S3ClientError::with_metadata(
                                format!(
                                    "failed to check bucket exists for bucket:{bucket} please check the bucket name and credentials, error:{:?}",
                                    message
                                ),
                                None,
                                message.code().map(ToOwned::to_owned),
                                message.message().map(ToOwned::to_owned),
                            ))
                        }
                    },
                    SdkError::DispatchFailure(e) => Err(S3ClientError::new(format!(
                        "failed to dispatch bucket exists for bucket:{bucket} error:{e:?}"
                    ))),

                    _ => Err(S3ClientError::new(format!(
                        "failed to check bucket exists for bucket:{bucket} error:{e:?}"
                    ))),
                },
            }
        })
    }

    pub fn get_bucket_versioning<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, Result<Option<BucketVersioningStatus>, S3ClientError>> {
        Box::pin(async move {
            match self.client.get_bucket_versioning().bucket(bucket).send().await {
                Ok(res) => Ok(res.status),
                Err(e) => Err(e.into()),
            }
        })
    }

    /// Before a target's first named write, discover native version adoption through
    /// its authorized versioning response. A refusal or an older response keeps the
    /// existing marker path. Successful PUTs remain the durable identity evidence.
    pub(super) async fn confirms_native_replica_versions(&self, version: Option<Uuid>) -> bool {
        if self.is_site_replication_peer()
            || self.version_identity_capability() != VersionIdentityCapability::Unknown
            || version.is_none_or(|id| id.is_nil())
        {
            return false;
        }
        let capture = NativeReplicaVersionCapture::default();
        let result = self
            .client
            .get_bucket_versioning()
            .bucket(&self.bucket)
            .customize()
            .interceptor(capture.clone())
            .send()
            .await;
        result.is_ok_and(|versioning| replication_target_versioning_enabled(versioning.status.as_ref()))
            && capture.0.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Whether the target bucket has Object Lock enabled.
    ///
    /// # Errors
    ///
    /// Any failure other than the target's "no Object Lock configuration"
    /// answer, which leaves the state unknown.
    pub fn object_lock_enabled<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<bool, S3ClientError>> {
        Box::pin(async move {
            Ok(self
                .object_lock_configuration(bucket)
                .await?
                .is_some_and(|config| config.object_lock_enabled() == Some(&ObjectLockEnabled::Enabled)))
        })
    }

    /// Whether `bucket` has Object Lock enabled with a default retention,
    /// which locks every upload into it. Errors as [`Self::object_lock_enabled`].
    fn object_lock_default_retention<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<bool, S3ClientError>> {
        Box::pin(async move {
            Ok(self.object_lock_configuration(bucket).await?.is_some_and(|config| {
                config.object_lock_enabled() == Some(&ObjectLockEnabled::Enabled)
                    && config.rule().and_then(|rule| rule.default_retention()).is_some()
            }))
        })
    }

    /// The bucket's Object Lock configuration; `None` when the target answers
    /// that it has none.
    async fn object_lock_configuration(
        &self,
        bucket: &str,
    ) -> Result<Option<aws_sdk_s3::types::ObjectLockConfiguration>, S3ClientError> {
        match self.client.get_object_lock_configuration().bucket(bucket).send().await {
            Ok(res) => Ok(res.object_lock_configuration),
            Err(e) => {
                let err = S3ClientError::from(e);
                if object_lock_configuration_absent(&err) {
                    Ok(None)
                } else {
                    Err(err)
                }
            }
        }
    }

    pub fn head_object<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
    ) -> BoxFuture<'a, Result<HeadObjectOutput, HeadObjectSdkError>> {
        Box::pin(async move {
            // Announce the replication check so a RustFS target returns SSE-C
            // object metadata (etag/size) without the customer key the replication
            // worker cannot hold; otherwise SSE-C replicas never converge on HEAD.
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_CHECK, "true");
            // `source-proxy-request: false` (MinIO `ProxyHeaderSet` semantics):
            // the header's mere presence tells the receiver to answer LOCALLY
            // instead of proxying the miss back to us. Without it, a not-found on
            // the target gets read-proxied back to this source, echoes the source
            // object with an identical ETag, and the worker concludes the object
            // already converged — so it never actually replicates it.
            insert_header(&mut headers, SUFFIX_SOURCE_PROXY_REQUEST, "false");
            // Ask for the tag set itself (MinIO `x-amz-tagging-directive: ACCESS`):
            // a plain HEAD reports only the tag count, which cannot tell the
            // replica's tags from the source's.
            headers.insert(HeaderName::from_static(AMZ_TAGGING_DIRECTIVE_LOWER), HeaderValue::from_static("ACCESS"));
            let target_tagging = HeadObjectTaggingCapture::default();
            let mut output = self
                .client
                .head_object()
                .bucket(bucket)
                .key(object)
                .set_version_id(resolve_read_api_version_id(version_id))
                .customize()
                .interceptor(target_tagging.clone())
                .map_request(move |mut req| {
                    for (k, v) in headers.clone().into_iter() {
                        if let Some(key_str) = k.map(|k| k.as_str().to_string()) {
                            let value_str = v.to_str().unwrap_or("").to_string();
                            req.headers_mut().insert(key_str, value_str);
                        }
                    }
                    Result::<_, std::convert::Infallible>::Ok(req)
                })
                .send()
                .await
                .map_err(Box::new)?;
            // The SDK's typed output has no field for the tag set; carry it where
            // the replication comparison reads it. A target that ignores the
            // directive leaves the key absent, which compares as "tags unknown".
            if let Some(tagging) = target_tagging.take() {
                output
                    .metadata
                    .get_or_insert_default()
                    .insert(AMZ_OBJECT_TAGGING.to_string(), tagging);
            }
            Ok(output)
        })
    }

    pub(super) fn uses_replica_source_version_marker(&self) -> bool {
        !self.is_site_replication_peer() && self.version_identity_capability() != VersionIdentityCapability::Adopts
    }

    // Put the marker in the options so multipart initiation and the
    // bandwidth monitor see the same headers as a single PUT.
    pub(super) fn mark_replica_source_version(&self, opts: &mut PutObjectOptions, source: &HashMap<String, String>) {
        if opts.internal.replication_request
            && self.uses_replica_source_version_marker()
            && let Ok(version) = Uuid::parse_str(&opts.internal.source_version_id)
            && !version.is_nil()
        {
            let suffix = self.replica_history_suffix(version);
            let history = rustfs_utils::http::get_consistent_str(source, &suffix);
            let Some((marker, _)) = replica_write_marker(version, history) else {
                return;
            };
            let mut headers = opts.header();
            if insert_replica_source_version(&mut headers, marker)
                && let Some(value) = headers.remove(REPLICA_SOURCE_VERSION_HEADER)
            {
                opts.custom_header.insert(REPLICA_SOURCE_VERSION_HEADER, value);
            }
        }
    }

    /// Removes what lies under `prefix` and was written up to `deleted_at`, version by version. One request for the whole
    /// prefix would also take what a client writes meanwhile, because not every target looks at its time.
    pub(crate) fn remove_prefix_written_before<'a>(
        &'a self,
        prefix: &'a str,
        deleted_at: OffsetDateTime,
        opts: RemoveObjectOptions,
    ) -> BoxFuture<'a, Result<(), S3ClientError>> {
        Box::pin(async move {
            let descendants = format!("{}/", prefix.trim_end_matches('/'));
            let (mut old, mut more) = (Vec::new(), false);
            self.visit_version_pages(prefix, LATE_PREFIX_DELETE_PAGE_SIZE, |page| {
                for version in page {
                    let is_in_prefix = version.key == prefix || version.key.starts_with(&descendants);
                    if !is_in_prefix || !version.is_older_than(deleted_at) {
                        continue;
                    }
                    if old.len() == MAX_LATE_PREFIX_DELETE_VERSIONS {
                        // The next replay goes on with the rest.
                        more = true;
                        return ControlFlow::Break(());
                    }
                    old.push(version);
                }
                ControlFlow::Continue(())
            })
            .await?;
            let opts = RemoveObjectOptions {
                force_delete: false,
                ..opts
            };
            stream::iter(old)
                .map(|version| {
                    let opts = opts.clone();
                    async move {
                        let removed = if version.is_null() {
                            self.remove_null_version_written_before(version, deleted_at, opts).await
                        } else {
                            self.remove_object(&self.bucket, &version.key, version.version_id, opts)
                                .await
                                .map(|_| ())
                        };
                        match removed {
                            Err(error) if !matches!(error.code.as_deref(), Some("NoSuchKey" | "NoSuchVersion")) => Err(error),
                            _ => Ok(()),
                        }
                    }
                })
                .buffer_unordered(LATE_PREFIX_DELETE_CONCURRENCY)
                // One refused version must not keep the others.
                .fold(Ok(()), |result, removed| async { result.and(removed) })
                .await?;
            if more {
                return Err(S3ClientError::new("the prefix holds more versions than one replay removes"));
            }
            Ok(())
        })
    }

    /// Removes the null version that was `listed` under a prefix, unless it was written again after `deleted_at`. Every
    /// write of a folder, or of a key in an excluded prefix, replaces the null version, so its id does not tell one
    /// write from the next. Only a target that compares the times itself closes the gap between this look and the delete.
    async fn remove_null_version_written_before(
        &self,
        listed: ListedVersion,
        deleted_at: OffsetDateTime,
        opts: RemoveObjectOptions,
    ) -> Result<(), S3ClientError> {
        let mut current = None;
        self.visit_version_pages(&listed.key, NULL_VERSION_PAGE_SIZE, |page| {
            // The delete markers of a page come after its versions, so a later key does not end the page.
            let is_past_key = page.iter().any(|version| version.key > listed.key);
            current = page
                .into_iter()
                .find(|version| version.key == listed.key && version.is_null());
            if current.is_some() || is_past_key {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        })
        .await?;
        let Some(current) = current.filter(|current| current.written.is_some()) else {
            // Nothing tells what a delete would remove now. The next replay starts with a new listing.
            return Err(S3ClientError::new("the target does not show the null version that it has listed"));
        };
        if !current.is_older_than(deleted_at) {
            return Ok(());
        }
        // The client sends a request that failed again by itself, and then without another look.
        let once = aws_sdk_s3::config::Builder::new().retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled());
        self.remove_object_with_config(&self.bucket, &listed.key, listed.version_id, opts, Some(once))
            .await
            .map(|_| ())
    }

    /// Hands the versions and delete markers under `prefix` to `visit`, page by page, until that breaks or the listing
    /// ends. A listing that comes back to a page it has shown before would never end, and is an error.
    async fn visit_version_pages(
        &self,
        prefix: &str,
        page_size: i32,
        mut visit: impl FnMut(Vec<ListedVersion>) -> ControlFlow<()> + Send,
    ) -> Result<(), S3ClientError> {
        let mut shown = HashSet::new();
        let (mut key_marker, mut version_marker) = (None, None);
        loop {
            let page = self
                .client
                .list_object_versions()
                .bucket(&self.bucket)
                .prefix(prefix)
                .max_keys(page_size)
                .set_key_marker(key_marker.take())
                .set_version_id_marker(version_marker.take())
                .send()
                .await
                .map_err(|error| S3ClientError::new(format!("list_object_versions failed: {error:?}")))?;
            let versions = page
                .versions()
                .iter()
                .map(|version| (version.key(), version.version_id(), version.last_modified()));
            let markers = page
                .delete_markers()
                .iter()
                .map(|marker| (marker.key(), marker.version_id(), marker.last_modified()));
            let listed = versions
                .chain(markers)
                .filter_map(|(key, version_id, written)| {
                    Some(ListedVersion {
                        key: key?.to_owned(),
                        version_id: version_id.map(str::to_owned),
                        written: written.copied(),
                    })
                })
                .collect();
            if visit(listed).is_break() || !page.is_truncated().unwrap_or(false) {
                return Ok(());
            }
            key_marker = page.next_key_marker().map(str::to_owned);
            version_marker = page.next_version_id_marker().map(str::to_owned);
            if key_marker.is_none() || !shown.insert((key_marker.clone(), version_marker.clone())) {
                return Err(S3ClientError::new("the listing of the target did not advance"));
            }
        }
    }

    pub(super) fn replica_history_suffix(&self, version: Uuid) -> String {
        format!(
            "{}{version}-{}",
            rustfs_utils::http::SUFFIX_REPLICATION_TARGET_BEFORE_WRITE_PREFIX,
            self.arn
        )
    }

    fn replica_history_prefix(&self) -> String {
        let mut digest = Sha256::new();
        for field in [&self.endpoint, &self.bucket] {
            digest.update(field.len().to_string().as_bytes());
            digest.update(b":");
            digest.update(field.as_bytes());
        }
        format!("1:{}:", hex_simd::encode_to_string(digest.finalize(), hex_simd::AsciiCase::Lower))
    }

    /// Capture the exact target versions which already existed before the
    /// first write. The target owns version ordering and timestamps.
    pub(super) async fn replica_history_before_write(&self, object: &str) -> Result<String, HeadObjectSdkError> {
        let mut key_marker = None;
        let mut version_marker = None;
        let mut history = Vec::new();
        for _ in 0..FIND_VERSION_BY_ETAG_MAX_PAGES {
            let page = self
                .client
                .list_object_versions()
                .bucket(&self.bucket)
                .prefix(object)
                .max_keys(FIND_VERSION_BY_ETAG_PAGE_SIZE)
                .set_key_marker(key_marker.take())
                .set_version_id_marker(version_marker.take())
                .send()
                .await
                .map_err(|error| Box::new(SdkError::construction_failure(error)))?;

            for version in page.versions().iter().filter(|version| version.key() == Some(object)) {
                let Some(id) = version.version_id().filter(|id| !id.is_empty() && *id != "null") else {
                    return Err(replica_origin_lookup_incomplete());
                };
                if history.len() == REPLICA_ORIGIN_MAX_HEADS {
                    return Err(replica_origin_lookup_incomplete());
                }
                history.push(version_digest(id));
            }
            key_marker = page.next_key_marker().map(str::to_string);
            version_marker = page.next_version_id_marker().map(str::to_string);
            if !page.is_truncated().unwrap_or(false) || key_marker.as_deref().is_some_and(|key| key > object) {
                history.sort_unstable();
                return Ok(self.replica_history_prefix() + &history.concat());
            }
            if key_marker.is_none() {
                break;
            }
        }
        Err(replica_origin_lookup_incomplete())
    }

    /// The version digests of a baseline taken on this endpoint and bucket.
    fn parse_replica_history<'a>(&self, baseline: &'a str) -> Option<&'a [u8]> {
        baseline
            .strip_prefix(&self.replica_history_prefix())
            .map(str::as_bytes)
            .filter(|value| {
                value.len() <= REPLICA_ORIGIN_MAX_HEADS * REPLICA_VERSION_DIGEST_LEN
                    && value.len().is_multiple_of(REPLICA_VERSION_DIGEST_LEN)
                    && value
                        .iter()
                        .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
            })
    }

    /// Whether the record of `version`'s first write to this target rules out
    /// `target_version` as its replica: the baseline taken before that write
    /// lists it, no write was attempted yet, or the record cannot be read.
    /// Without a record, or with one whose baseline is unknown (the target
    /// denied the listing, or a retry staged the record), nothing is ruled out.
    pub(super) fn replica_precedes_first_write(
        &self,
        source: &HashMap<String, String>,
        version: Uuid,
        target_version: &str,
    ) -> bool {
        let suffix = self.replica_history_suffix(version);
        let record = rustfs_utils::http::get_consistent_str(source, &suffix);
        if record.is_none() {
            return rustfs_utils::http::contains_key_str(source, &suffix);
        }
        match replica_write_marker(version, record) {
            Some((_, Some("unknown"))) => false,
            Some((_, Some(baseline))) => self
                .parse_replica_history(baseline)
                .is_none_or(|history| replica_history_contains(history, target_version)),
            _ => true,
        }
    }

    pub(super) async fn replica_with_source_version(
        &self,
        object: &str,
        source_version: Uuid,
        identity: Option<ReplicaIdentity<'_>>,
        history_before_write: Option<&str>,
        claimed_by_siblings: &HashSet<String>,
    ) -> Result<Option<(String, HeadObjectOutput)>, HeadObjectSdkError> {
        let (write_id, history_before_write) =
            replica_write_marker(source_version, history_before_write).ok_or_else(replica_origin_lookup_incomplete)?;
        let marker = write_id.hyphenated().to_string();
        let matches_marker = |head: &HeadObjectOutput| {
            head.metadata()
                .and_then(|meta| meta.get(REPLICA_SOURCE_VERSION_META))
                .is_some_and(|value| value == &marker)
        };
        let history = history_before_write.and_then(|value| self.parse_replica_history(value));
        if history.is_none() && history_before_write.is_some_and(|record| record != "unknown") {
            return Err(replica_origin_lookup_incomplete());
        }
        // A version already present before the write cannot be our replica,
        // even when its user-provided metadata happens to match the marker.
        // Another source version may have completed since the snapshot.
        let disowned =
            |id: &str| claimed_by_siblings.contains(id) || history.is_some_and(|history| replica_history_contains(history, id));
        // A parsed baseline disowns pre-existing versions, so any remaining
        // unmarked version is new and may be a replica whose ETag changed on
        // an encrypting destination or whose marker was dropped. Without a
        // baseline, only versions that match the source identity count as
        // unmarked replica candidates.
        let could_be_replica = |head: &HeadObjectOutput| history.is_some() || head_could_hold_replica(head, identity);
        let finish = |replica: Option<(String, HeadObjectOutput)>, has_unmarked_candidate| {
            if replica.is_none() && has_unmarked_candidate {
                Err(Box::new(SdkError::construction_failure(ReplicaOriginIndeterminate::UnmarkedVersion)))
            } else {
                Ok(replica)
            }
        };
        let mut has_unmarked_candidate = false;
        let mut found = None;
        let current = match self.head_object(&self.bucket, object, None).await {
            Ok(head) => {
                let assigned = head
                    .version_id()
                    .filter(|id| !id.is_empty() && *id != "null")
                    .map(str::to_string);
                if let Some(id) = &assigned {
                    if !disowned(id) && matches_marker(&head) {
                        found = Some((id.clone(), head));
                    } else {
                        has_unmarked_candidate = !disowned(id) && could_be_replica(&head);
                    }
                } else {
                    has_unmarked_candidate = could_be_replica(&head);
                }
                assigned
            }
            // The current-version HEAD can require a different permission (403),
            // have no live head (404), or hit a delete marker (405), so still
            // try the version listing.
            Err(error)
                if error
                    .raw_response()
                    .is_some_and(|response| matches!(response.status().as_u16(), 403..=405))
                    || (error.raw_response().is_none()
                        && error
                            .as_service_error()
                            .and_then(|se| se.code())
                            .is_some_and(|code| code.eq_ignore_ascii_case("MethodNotAllowed") || code == "405")) =>
            {
                None
            }
            Err(_) => return Err(replica_origin_lookup_incomplete()),
        };

        let mut key_marker = None;
        let mut version_marker = None;
        let mut remaining_heads = REPLICA_ORIGIN_MAX_HEADS;
        for _ in 0..FIND_VERSION_BY_ETAG_MAX_PAGES {
            let page = self
                .client
                .list_object_versions()
                .bucket(&self.bucket)
                .prefix(object)
                .max_keys(FIND_VERSION_BY_ETAG_PAGE_SIZE)
                .set_key_marker(key_marker.take())
                .set_version_id_marker(version_marker.take())
                .send()
                .await
                .map_err(|_| replica_origin_lookup_incomplete())?;

            for version in page.versions() {
                if version.key().is_some_and(|key| key > object) {
                    return finish(found, has_unmarked_candidate);
                }
                if version.key() != Some(object) {
                    continue;
                }
                let Some(id) = version.version_id().filter(|id| !id.is_empty() && *id != "null") else {
                    has_unmarked_candidate = true;
                    continue;
                };
                if current.as_deref() == Some(id) || disowned(id) {
                    continue;
                }
                let Some(next) = remaining_heads.checked_sub(1) else {
                    return Err(replica_origin_lookup_incomplete());
                };
                remaining_heads = next;
                match self.head_object(&self.bucket, object, Some(id.to_string())).await {
                    Ok(head) if matches_marker(&head) => {
                        if found.is_some() {
                            return Err(Box::new(SdkError::construction_failure(ReplicaOriginIndeterminate::DuplicateMarker)));
                        }
                        found = Some((id.to_string(), head));
                    }
                    Ok(head) => has_unmarked_candidate |= could_be_replica(&head),
                    Err(error) if error.raw_response().is_some_and(|response| response.status().as_u16() == 404) => {}
                    Err(_) => return Err(replica_origin_lookup_incomplete()),
                }
            }
            if !page.is_truncated().unwrap_or(false) {
                return finish(found, has_unmarked_candidate);
            }
            key_marker = page.next_key_marker().map(str::to_string);
            version_marker = page.next_version_id_marker().map(str::to_string);
            if key_marker.as_deref().is_some_and(|key| key > object) {
                return finish(found, has_unmarked_candidate);
            }
            if key_marker.is_none() {
                return Err(replica_origin_lookup_incomplete());
            }
        }
        Err(replica_origin_lookup_incomplete())
    }

    /// Candidate replicas by content identity on a target that mints its own
    /// version ids: page `ListObjectVersions` under the exact key and report
    /// the live versions that match `identity`, newest first. Delete markers
    /// and prefix siblings never match. Bounded to
    /// [`FIND_VERSION_BY_ETAG_MAX_PAGES`] pages and
    /// [`FIND_VERSION_BY_ETAG_MAX_MATCHES`] candidates per kind so a key with
    /// a very deep history cannot turn one convergence check into an
    /// unbounded scan; a replica beyond that window reads as missing and is
    /// re-PUT. That never loses an object, but on a target that orders
    /// versions by its own upload time the re-PUT becomes the key's current
    /// version, so an older generation can end up current there.
    ///
    /// Content identity is not version identity: two source generations with
    /// the same bytes have the same ETag, and two with the same size have the
    /// same shape. Callers drop the candidates other source versions already
    /// claim through their ledgers and decide through
    /// [`ReplicaCandidates::locate`].
    pub fn replica_candidates<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        identity: &'a ReplicaIdentity<'a>,
    ) -> BoxFuture<'a, Result<ReplicaCandidates, ListObjectVersionsSdkError>> {
        Box::pin(async move {
            let mut key_marker: Option<String> = None;
            let mut version_id_marker: Option<String> = None;
            let mut candidates = ReplicaCandidates::default();
            for _ in 0..FIND_VERSION_BY_ETAG_MAX_PAGES {
                let page = self
                    .client
                    .list_object_versions()
                    .bucket(bucket)
                    .prefix(object)
                    .max_keys(FIND_VERSION_BY_ETAG_PAGE_SIZE)
                    .set_key_marker(key_marker.take())
                    .set_version_id_marker(version_id_marker.take())
                    .send()
                    .await
                    .map_err(Box::new)?;
                for version in page.versions() {
                    let Some(version_id) = version.version_id().filter(|id| !id.is_empty()) else {
                        continue;
                    };
                    if version.key() != Some(object) {
                        continue;
                    }
                    match identity.evidence(version.e_tag(), version.size(), version.last_modified()) {
                        Some(ReplicaEvidence::Etag) => candidates.exact.push(version_id.to_string()),
                        // An unversioned target overwrites the key in place: its
                        // `null` version holds whichever generation was written
                        // last, so a shape match there identifies nothing.
                        Some(ReplicaEvidence::Shape) if version_id != "null" => candidates.shaped.push(version_id.to_string()),
                        Some(ReplicaEvidence::Shape) => {}
                        None => {}
                    }
                }
                // A listing that moved past the exact key (every listed key is >=
                // the prefix), ended, or already filled a candidate cap decides.
                if candidates.exact.len() >= FIND_VERSION_BY_ETAG_MAX_MATCHES
                    || candidates.shaped.len() >= FIND_VERSION_BY_ETAG_MAX_MATCHES
                    || page
                        .versions()
                        .iter()
                        .any(|version| version.key().is_some_and(|key| key > object))
                    || !page.is_truncated().unwrap_or(false)
                {
                    break;
                }
                key_marker = page.next_key_marker().map(str::to_string);
                version_id_marker = page.next_version_id_marker().map(str::to_string);
                if key_marker.is_none() {
                    break;
                }
            }
            candidates.exact.truncate(FIND_VERSION_BY_ETAG_MAX_MATCHES);
            candidates.shaped.truncate(FIND_VERSION_BY_ETAG_MAX_MATCHES);
            Ok(candidates)
        })
    }

    /// PutObjectRetention against a replica version on a target that does not
    /// take retention through the replication PUT's own headers (it mints its
    /// own version ids, so a re-PUT would create another version instead of
    /// updating this one). Anti-loop marker always added.
    pub fn put_object_retention<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
        mode: ObjectLockRetentionMode,
        retain_until: aws_sdk_s3::primitives::DateTime,
    ) -> BoxFuture<'a, Result<PutObjectRetentionOutput, PutObjectRetentionSdkError>> {
        Box::pin(async move {
            let headers = proxy_outbound_headers(HeaderMap::new());
            self.client
                .put_object_retention()
                .bucket(bucket)
                .key(object)
                .set_version_id(resolve_read_api_version_id(version_id))
                .retention(
                    ObjectLockRetention::builder()
                        .mode(mode)
                        .retain_until_date(retain_until)
                        .build(),
                )
                .customize()
                .map_request(move |req| apply_extra_headers(req, &headers))
                .send()
                .await
                .map_err(Box::new)
        })
    }

    /// PutObjectLegalHold counterpart of [`Self::put_object_retention`].
    pub fn put_object_legal_hold<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
        status: ObjectLockLegalHoldStatus,
    ) -> BoxFuture<'a, Result<PutObjectLegalHoldOutput, PutObjectLegalHoldSdkError>> {
        Box::pin(async move {
            let headers = proxy_outbound_headers(HeaderMap::new());
            self.client
                .put_object_legal_hold()
                .bucket(bucket)
                .key(object)
                .set_version_id(resolve_read_api_version_id(version_id))
                .legal_hold(ObjectLockLegalHold::builder().status(status).build())
                .customize()
                .map_request(move |req| apply_extra_headers(req, &headers))
                .send()
                .await
                .map_err(Box::new)
        })
    }

    /// HEAD used by the read-proxy path (GET/HEAD of an object not yet
    /// replicated locally, MinIO `proxyHeadToRepTarget`).
    ///
    /// Deliberately different from [`TargetClient::head_object`]: it must NOT
    /// send `source-replication-check` — that header is the replication
    /// worker's SSE-C metadata exemption channel. A proxied client request
    /// instead forwards the client's own SSE-C headers (`extra_headers`) so
    /// the target performs the real SSE-C validation/decryption. The
    /// `source-proxy-request` marker is always added so the target does not
    /// proxy the request onward (anti-loop).
    pub fn head_object_for_proxy<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
        range: Option<String>,
        part_number: Option<i32>,
        extra_headers: HeaderMap,
    ) -> BoxFuture<'a, Result<HeadObjectOutput, HeadObjectSdkError>> {
        Box::pin(async move {
            let headers = proxy_outbound_headers(extra_headers);
            self.client
                .head_object()
                .bucket(bucket)
                .key(object)
                .set_version_id(resolve_read_api_version_id(version_id))
                .set_range(range)
                .set_part_number(part_number)
                .customize()
                .map_request(move |req| apply_extra_headers(req, &headers))
                .send()
                .await
                .map_err(Box::new)
        })
    }

    /// GET used by the read-proxy path (MinIO `proxyGetToReplicationTarget`).
    /// Returns the streaming SDK output; callers must forward the body without
    /// buffering it. Same header contract as [`Self::head_object_for_proxy`]:
    /// anti-loop marker on, replication-check never sent, client SSE-C /
    /// conditional headers forwarded verbatim via `extra_headers`.
    pub fn get_object<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
        range: Option<String>,
        part_number: Option<i32>,
        extra_headers: HeaderMap,
    ) -> BoxFuture<'a, Result<GetObjectOutput, GetObjectSdkError>> {
        Box::pin(async move {
            let headers = proxy_outbound_headers(extra_headers);
            self.client
                .get_object()
                .bucket(bucket)
                .key(object)
                .set_version_id(resolve_read_api_version_id(version_id))
                .set_range(range)
                .set_part_number(part_number)
                .customize()
                .map_request(move |req| apply_extra_headers(req, &headers))
                .send()
                .await
                .map_err(Box::new)
        })
    }

    /// GetObjectTagging for the tagging read-proxy path
    /// (MinIO `proxyGetTaggingToRepTarget`). Anti-loop marker always added.
    pub fn get_object_tagging<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
    ) -> BoxFuture<'a, Result<GetObjectTaggingOutput, GetObjectTaggingSdkError>> {
        Box::pin(async move {
            let headers = proxy_outbound_headers(HeaderMap::new());
            self.client
                .get_object_tagging()
                .bucket(bucket)
                .key(object)
                .set_version_id(resolve_read_api_version_id(version_id))
                .customize()
                .map_request(move |req| apply_extra_headers(req, &headers))
                .send()
                .await
                .map_err(Box::new)
        })
    }

    /// PutObjectTagging for the tagging proxy path
    /// (MinIO `proxyTaggingToRepTarget`). Anti-loop marker always added.
    pub fn put_object_tagging<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
        tagging: SdkTagging,
    ) -> BoxFuture<'a, Result<PutObjectTaggingOutput, PutObjectTaggingSdkError>> {
        Box::pin(async move {
            let headers = proxy_outbound_headers(HeaderMap::new());
            self.client
                .put_object_tagging()
                .bucket(bucket)
                .key(object)
                .set_version_id(resolve_read_api_version_id(version_id))
                .tagging(tagging)
                .customize()
                .map_request(move |req| apply_extra_headers(req, &headers))
                .send()
                .await
                .map_err(Box::new)
        })
    }

    /// DeleteObjectTagging for the tagging proxy path
    /// (MinIO `proxyTaggingToRepTarget`). Anti-loop marker always added.
    pub fn delete_object_tagging<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
    ) -> BoxFuture<'a, Result<DeleteObjectTaggingOutput, DeleteObjectTaggingSdkError>> {
        Box::pin(async move {
            let headers = proxy_outbound_headers(HeaderMap::new());
            self.client
                .delete_object_tagging()
                .bucket(bucket)
                .key(object)
                .set_version_id(resolve_read_api_version_id(version_id))
                .customize()
                .map_request(move |req| apply_extra_headers(req, &headers))
                .send()
                .await
                .map_err(Box::new)
        })
    }

    /// On success returns the version id the target assigned (from
    /// `x-amz-version-id`), letting callers audit the version-identity
    /// contract — a target that adopts the source version echoes it back —
    /// together with the ETag of what the target actually stored, so callers
    /// can detect a target that persisted transformed bytes (#6853).
    pub fn put_object<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        size: i64,
        body: ByteStream,
        opts: &'a PutObjectOptions,
    ) -> BoxFuture<'a, Result<RemotePutObjectResponse, S3ClientError>> {
        Box::pin(async move {
            let mut headers = opts.header();

            let mut builder = self.client.put_object();

            let version_id = opts.internal.source_version_id.clone();
            if !version_id.is_empty() {
                insert_header(&mut headers, SUFFIX_SOURCE_VERSION_ID, &version_id);
            }
            let api_version_id =
                resolve_put_api_version_id(&version_id, self.put_version_id_query_rejected()).map(ToOwned::to_owned);

            // A PUT carrying Object Lock parameters, or landing in a bucket whose
            // default retention locks it (rustfs#10477), must also carry Content-MD5 or an
            // x-amz-checksum-* header on AWS-compatible targets (rustfs#7082).
            // The plain-payload default (rustfs#6853) sends neither, so supply one
            // here: the source ETag when it is the MD5 of the wire bytes, else an
            // SDK-computed checksum. The bucket is probed only when the request
            // itself does not already settle the question. When the probe went
            // unanswered only the free Content-MD5 is added: an SDK checksum
            // reframes the body as aws-chunked, which some targets refuse.
            let integrity = if put_carries_object_lock_params(opts) || has_integrity_header(&headers) {
                object_lock_put_integrity_for(&headers, opts, false)
            } else {
                match self.target_default_retention(bucket).await {
                    Some(true) => object_lock_put_integrity_for(&headers, opts, true),
                    Some(false) => ObjectLockIntegrity::NotRequired,
                    // A plaintext source ETag that is not the MD5 of its bytes (an
                    // on-demand-migrated object keeping a foreign ETag) would get a
                    // BadDigest here; such objects already fail ETag verification
                    // on targets that compute their own ETags.
                    None => match object_lock_put_integrity_for(&headers, opts, true) {
                        ObjectLockIntegrity::ContentMd5Hex(md5_hex) => ObjectLockIntegrity::ContentMd5Hex(md5_hex),
                        _ => ObjectLockIntegrity::NotRequired,
                    },
                }
            };
            match integrity {
                ObjectLockIntegrity::NotRequired => {}
                ObjectLockIntegrity::ContentMd5Hex(md5_hex) => {
                    let digest = hex_simd::decode_to_vec(md5_hex.as_bytes())
                        .map_err(|err| S3ClientError::new(format!("source etag is not hex: {err}")))?;
                    let encoded = base64_simd::STANDARD.encode_to_string(digest);
                    headers.insert(
                        http::header::HeaderName::from_static("content-md5"),
                        HeaderValue::from_str(&encoded)
                            .map_err(|err| S3ClientError::new(format!("invalid Content-MD5: {err}")))?,
                    );
                }
                ObjectLockIntegrity::SdkChecksum => {
                    builder = builder.checksum_algorithm(ChecksumAlgorithm::Crc32);
                }
            }

            // A forwarded source checksum is this PUT's integrity header. In
            // streaming-checksum mode (`RUSTFS_REPLICATION_STREAMING_CHECKSUMS`)
            // the SDK would still add its default CRC32 trailer, and a target that
            // receives both keeps the trailer's algorithm: a forwarded SHA256
            // vanished from the replica while the source reported COMPLETED. Pin
            // this request to WhenRequired so nothing is sent beside the source's
            // own checksum.
            let forwards_source_checksum = headers.keys().any(|name| name.as_str().starts_with("x-amz-checksum-"));
            let (meter, body) = self.meter_upload(size, body)?;
            let mut operation = builder
                .bucket(bucket)
                .key(object)
                .content_length(size)
                .body(body)
                .customize()
                .map_request(move |mut req| {
                    for (k, v) in headers.clone().into_iter() {
                        if let Some(key_str) = k.map(|k| k.as_str().to_string()) {
                            let value_str = v.to_str().unwrap_or("").to_string();
                            req.headers_mut().insert(key_str, value_str);
                        }
                    }
                    if let Some(version_id) = &api_version_id {
                        let uri = append_version_id_query(req.uri(), version_id);
                        req.set_uri(uri)
                            .map_err(aws_smithy_types::error::operation::BuildError::other)?;
                    }

                    Result::<_, aws_smithy_types::error::operation::BuildError>::Ok(req)
                });
            let mut config = self.timeouts.upload_override(size)?;
            if forwards_source_checksum {
                config = config.request_checksum_calculation(aws_sdk_s3::config::RequestChecksumCalculation::WhenRequired);
            }
            operation = operation.config_override(config);
            let result = operation.send().await;
            report_upload(meter.as_ref(), &result);
            match result {
                Ok(output) => {
                    // Under SSE-KMS/DSSE or SSE-C the target's ETag is not the MD5
                    // of the stored plaintext, so it cannot be compared against the
                    // source ETag; withhold it rather than let a caller conclude
                    // corruption from an opaque value.
                    let etag_comparable = output.sse_customer_algorithm().is_none()
                        && !matches!(
                            output.server_side_encryption(),
                            Some(ServerSideEncryption::AwsKms) | Some(ServerSideEncryption::AwsKmsDsse)
                        );
                    Ok(RemotePutObjectResponse {
                        version_id: output.version_id().map(ToOwned::to_owned),
                        etag: if etag_comparable {
                            output.e_tag().map(ToOwned::to_owned)
                        } else {
                            None
                        },
                    })
                }
                Err(e) => match e {
                    SdkError::ServiceError(service_err) => {
                        let status = StatusCode::from_u16(service_err.raw().status().as_u16()).ok();
                        let err = service_err.into_err();
                        let meta = err.meta();
                        if is_put_version_id_query_rejected(meta.code(), meta.message()) {
                            self.record_put_version_id_query_rejected();
                        }
                        self.record_object_lock_integrity_rejection(meta.code(), meta.message());
                        let error = match (meta.code(), meta.message()) {
                            (Some(code), Some(message)) => format!("put_object failed: {code}: {message}"),
                            (Some(code), None) => format!("put_object failed: {code}"),
                            (None, Some(message)) => format!("put_object failed: {message}"),
                            (None, None) => format!("put_object failed: {err:?}"),
                        };
                        Err(S3ClientError::with_metadata(
                            error,
                            status,
                            meta.code().map(ToOwned::to_owned),
                            meta.message().map(ToOwned::to_owned),
                        ))
                    }
                    SdkError::DispatchFailure(dispatch_err) => Err(S3ClientError::new(format!(
                        "put_object dispatch failure for bucket:{bucket} object:{object}: {dispatch_err:?}"
                    ))),
                    other => Err(S3ClientError::new(format!(
                        "put_object request failed for bucket:{bucket} object:{object}: {other:?}"
                    ))),
                },
            }
        })
    }

    pub fn create_multipart_upload<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        opts: &'a PutObjectOptions,
    ) -> BoxFuture<'a, Result<String, S3ClientError>> {
        Box::pin(async move {
            // Object metadata belongs to CreateMultipartUpload in S3 semantics;
            // building only the source-version headers here used to drop user
            // metadata, content-type, and the SSE intent for multipart replicas.
            let headers = opts.header();
            let version_id = opts.internal.source_version_id.clone();
            // The remote version of a multipart replication is decided at initiate
            // time; CompleteMultipartUpload does not read a versionId.
            let api_version_id =
                resolve_put_api_version_id(&version_id, self.put_version_id_query_rejected()).map(ToOwned::to_owned);

            match self
                .client
                .create_multipart_upload()
                .bucket(bucket)
                .key(object)
                .customize()
                .map_request(move |mut req| {
                    for (k, v) in headers.clone().into_iter() {
                        if let Some(key_str) = k.map(|k| k.as_str().to_string()) {
                            let value_str = v.to_str().unwrap_or("").to_string();
                            req.headers_mut().insert(key_str, value_str);
                        }
                    }
                    if let Some(version_id) = &api_version_id {
                        let uri = append_version_id_query(req.uri(), version_id);
                        req.set_uri(uri)
                            .map_err(aws_smithy_types::error::operation::BuildError::other)?;
                    }
                    Result::<_, aws_smithy_types::error::operation::BuildError>::Ok(req)
                })
                .send()
                .await
            {
                Ok(res) => Ok(res.upload_id.unwrap_or_default()),
                Err(e) => {
                    if let SdkError::ServiceError(service_err) = e {
                        let status = StatusCode::from_u16(service_err.raw().status().as_u16()).ok();
                        let err = service_err.into_err();
                        let meta = err.meta();
                        if is_put_version_id_query_rejected(meta.code(), meta.message()) {
                            self.record_put_version_id_query_rejected();
                        }
                        let mut error = S3ClientError::from(err);
                        error.status_code = status;
                        Err(error)
                    } else {
                        Err(e.into())
                    }
                }
            }
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn put_object_part<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        upload_id: &'a str,
        part_id: i32,
        size: i64,
        body: ByteStream,
        opts: &'a PutObjectPartOptions,
    ) -> BoxFuture<'a, Result<UploadPartOutput, S3ClientError>> {
        Box::pin(async move {
            let mut headers = opts.custom_header.clone();
            // A part of a locked upload (lock parameters on CreateMultipartUpload,
            // or a bucket default retention) must carry Content-MD5 or a checksum.
            // The caller supplies the part's MD5 only when the stored part ETag is
            // the MD5 of the bytes sent, so it never changes the payload and is
            // sent whenever known, without probing the bucket. Without it the part
            // goes out as before and a target that enforces the rule refuses it.
            if !opts.md5_base64.is_empty() && !has_integrity_header(&headers) {
                headers.insert(
                    http::header::HeaderName::from_static("content-md5"),
                    HeaderValue::from_str(&opts.md5_base64)
                        .map_err(|err| S3ClientError::new(format!("invalid part Content-MD5: {err}")))?,
                );
            }
            // A forwarded part checksum is this part's integrity header; as in
            // `put_object`, the SDK must not add its own beside it. The target
            // was told the upload's algorithm and refuses a part that arrives
            // with a different one.
            let forwards_source_checksum = headers.keys().any(|name| name.as_str().starts_with("x-amz-checksum-"));
            let mut config = self.timeouts.upload_override(size)?;
            if forwards_source_checksum {
                config = config.request_checksum_calculation(aws_sdk_s3::config::RequestChecksumCalculation::WhenRequired);
            }
            // The upload announced CRC32 and the source has no value to send,
            // so the SDK computes one while streaming the part.
            let checksum_algorithm = (opts.sdk_crc32 && !forwards_source_checksum).then_some(ChecksumAlgorithm::Crc32);

            let (meter, body) = self.meter_upload(size, body)?;
            let result = self
                .client
                .upload_part()
                .set_checksum_algorithm(checksum_algorithm)
                .bucket(bucket)
                .key(object)
                .upload_id(upload_id)
                .part_number(part_id)
                .content_length(size)
                .body(body)
                .customize()
                .map_request(move |mut req| {
                    for (k, v) in headers.clone().into_iter() {
                        if let Some(key_str) = k.map(|k| k.as_str().to_string()) {
                            let value_str = v.to_str().unwrap_or("").to_string();
                            req.headers_mut().insert(key_str, value_str);
                        }
                    }
                    Result::<_, aws_smithy_types::error::operation::BuildError>::Ok(req)
                })
                .config_override(config)
                .send()
                .await;
            report_upload(meter.as_ref(), &result);
            match result {
                Ok(res) => Ok(res),
                Err(e) => {
                    if let SdkError::ServiceError(service_err) = &e {
                        let meta = service_err.err().meta();
                        self.record_object_lock_integrity_rejection(meta.code(), meta.message());
                    }
                    Err(e.into())
                }
            }
        })
    }

    pub fn complete_multipart_upload<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        upload_id: &'a str,
        parts: Vec<CompletedPart>,
        opts: &'a PutObjectOptions,
    ) -> BoxFuture<'a, Result<CompleteMultipartUploadOutput, S3ClientError>> {
        Box::pin(async move {
            let multipart_upload = CompletedMultipartUpload::builder().set_parts(Some(parts)).build();

            let headers = opts.header();

            match self
                .client
                .complete_multipart_upload()
                .bucket(bucket)
                .key(object)
                .upload_id(upload_id)
                .multipart_upload(multipart_upload)
                .customize()
                .map_request(move |mut req| {
                    for (k, v) in headers.clone().into_iter() {
                        if let Some(key_str) = k.map(|k| k.as_str().to_string()) {
                            let value_str = v.to_str().unwrap_or("").to_string();
                            req.headers_mut().insert(key_str, value_str);
                        }
                    }
                    Result::<_, aws_smithy_types::error::operation::BuildError>::Ok(req)
                })
                .config_override(
                    aws_sdk_s3::config::Builder::new().timeout_config(
                        aws_smithy_types::timeout::TimeoutConfig::builder()
                            .operation_timeout(self.timeouts.complete)
                            .build(),
                    ),
                )
                .send()
                .await
            {
                Ok(res) => Ok(res),
                Err(e) => Err(e.into()),
            }
        })
    }

    pub fn abort_multipart_upload<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        upload_id: &'a str,
    ) -> BoxFuture<'a, Result<(), S3ClientError>> {
        Box::pin(async move {
            match self
                .client
                .abort_multipart_upload()
                .bucket(bucket)
                .key(object)
                .upload_id(upload_id)
                .send()
                .await
            {
                Ok(_) => Ok(()),
                Err(e) => Err(e.into()),
            }
        })
    }

    pub fn remove_object<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
        opts: RemoveObjectOptions,
    ) -> BoxFuture<'a, Result<Option<String>, S3ClientError>> {
        self.remove_object_with_config(bucket, object, version_id, opts, None)
    }

    /// [`Self::remove_object`] with `config` laid over the configuration of the client for this request.
    fn remove_object_with_config<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: Option<String>,
        opts: RemoveObjectOptions,
        config: Option<aws_sdk_s3::config::Builder>,
    ) -> BoxFuture<'a, Result<Option<String>, S3ClientError>> {
        Box::pin(async move {
            let headers = build_remove_object_headers(version_id.as_deref(), &opts);
            let api_version_id = resolve_delete_api_version_id(version_id, &opts);

            let mut operation = self
                .client
                .delete_object()
                .bucket(bucket)
                .key(object)
                .set_version_id(api_version_id)
                .customize()
                .map_request(move |mut req| {
                    for (k, v) in headers.clone().into_iter() {
                        if let Some(key_str) = k.map(|k| k.as_str().to_string()) {
                            let value_str = v.to_str().unwrap_or("").to_string();
                            req.headers_mut().insert(key_str, value_str);
                        }
                    }
                    Result::<_, aws_smithy_types::error::operation::BuildError>::Ok(req)
                });
            if let Some(config) = config {
                operation = operation.config_override(config);
            }
            match operation.send().await {
                // A DELETE without a version id on a versioned target creates a delete
                // marker and reports the version it assigned. That id is the only
                // reliable handle for purging the marker later: a generic S3 target
                // does not mirror source version ids.
                Ok(res) => Ok(res.version_id().map(ToOwned::to_owned)),
                Err(e) => match e {
                    SdkError::ServiceError(service_err) => {
                        // Kept so a caller can tell a refused version id (400)
                        // from other failures that carry the same code.
                        let status = StatusCode::from_u16(service_err.raw().status().as_u16()).ok();
                        let err = service_err.into_err();
                        let meta = err.meta();
                        let error = match (meta.code(), meta.message()) {
                            (Some(code), Some(message)) => format!("remove_object failed: {code}: {message}"),
                            (Some(code), None) => format!("remove_object failed: {code}"),
                            (None, Some(message)) => format!("remove_object failed: {message}"),
                            (None, None) => format!("remove_object failed: {err:?}"),
                        };
                        Err(S3ClientError::with_metadata(
                            error,
                            status,
                            meta.code().map(ToOwned::to_owned),
                            meta.message().map(ToOwned::to_owned),
                        ))
                    }
                    SdkError::DispatchFailure(dispatch_err) => Err(S3ClientError::new(format!(
                        "remove_object dispatch failure for bucket:{bucket} object:{object}: {dispatch_err:?}"
                    ))),
                    other => Err(S3ClientError::new(format!(
                        "remove_object request failed for bucket:{bucket} object:{object}: {other:?}"
                    ))),
                },
            }
        })
    }
}

/// Where a replica stands on a target that mints its own version ids, by
/// content identity after the candidates other source versions claim were
/// removed. See [`TargetClient::replica_candidates`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicaLocation {
    /// No live version under the key matches the source.
    Missing,
    /// Exactly one live version matches: safe to address.
    Unique(String),
    /// More than one live version carries the source ETag (same bytes
    /// replicated for several source generations). `newest` is the most
    /// recently listed one — good enough to prove the replica exists, never
    /// good enough to pick which one to mutate or delete.
    Ambiguous { newest: String },
}

impl ReplicaLocation {
    /// `matches` newest first, as the target listed them.
    pub fn from_matches(mut matches: Vec<String>) -> Self {
        match matches.len() {
            0 => Self::Missing,
            1 => Self::Unique(matches.remove(0)),
            _ => Self::Ambiguous {
                newest: matches.remove(0),
            },
        }
    }

    /// The version to read for existence/ETag checks, where an ambiguous
    /// match is still a located replica.
    pub fn any_version_id(&self) -> Option<&str> {
        match self {
            Self::Missing => None,
            Self::Unique(version_id) | Self::Ambiguous { newest: version_id } => Some(version_id),
        }
    }
}

/// What a replica of an encrypted source version still has in common with
/// it on a target that computes its own ETags. The source ETag is a keyed
/// fingerprint (docs/operations/encrypted-etags.md) or a legacy plaintext
/// MD5 the target's re-encrypted replica never reports, so the replica is
/// recognised by the byte count the replication PUT sent and by a write time
/// no earlier than the source version's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EncryptedReplicaShape {
    /// Bytes on the replication wire: the plaintext size for managed SSE,
    /// the stored ciphertext size for an SSE-C passthrough.
    pub size: i64,
    /// The source version's mtime in whole seconds; listings and HEAD report
    /// second-precision times.
    pub not_before_secs: i64,
}

impl EncryptedReplicaShape {
    pub fn matches(&self, size: Option<i64>, last_modified: Option<&aws_sdk_s3::primitives::DateTime>) -> bool {
        size == Some(self.size) && last_modified.is_some_and(|written| written.secs() >= self.not_before_secs)
    }
}

/// How a source version recognises its replica among a key's target
/// versions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaIdentity<'a> {
    /// Unencrypted source: its ETag is the MD5 of the replicated bytes, which
    /// every target reports back — exact identity.
    Etag(&'a str),
    /// Encrypted source: a target that adopts the source ETag (RustFS,
    /// MinIO) still reports `etag`; any other target only keeps the shape.
    Encrypted {
        etag: Option<&'a str>,
        shape: EncryptedReplicaShape,
    },
}

/// Which kind of evidence tied a target version to the source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaEvidence {
    /// The target reports the source ETag.
    Etag,
    /// Encrypted source on a target that computes its own ETag: same size,
    /// written no earlier than the source version.
    Shape,
}

impl ReplicaIdentity<'_> {
    pub fn evidence(
        &self,
        etag: Option<&str>,
        size: Option<i64>,
        last_modified: Option<&aws_sdk_s3::primitives::DateTime>,
    ) -> Option<ReplicaEvidence> {
        match *self {
            Self::Etag(source_etag) => replication_etags_match(Some(source_etag), etag).then_some(ReplicaEvidence::Etag),
            Self::Encrypted {
                etag: source_etag,
                shape,
            } => {
                if replication_etags_match(source_etag, etag) {
                    Some(ReplicaEvidence::Etag)
                } else {
                    shape.matches(size, last_modified).then_some(ReplicaEvidence::Shape)
                }
            }
        }
    }
}

/// Content-identity candidates of one key, newest first, by evidence kind.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplicaCandidates {
    /// Versions that report the source ETag.
    pub exact: Vec<String>,
    /// Encrypted sources only: versions without the source ETag whose shape
    /// matches.
    pub shaped: Vec<String>,
}

impl ReplicaCandidates {
    pub fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.shaped.is_empty()
    }

    /// Drop the candidates other source versions claim and decide. An ETag
    /// match outranks any shape match. A shape is weaker evidence than an
    /// ETag — two generations of one size share it — so several shape
    /// matches are never resolved by picking one: they read as
    /// [`ReplicaLocation::Missing`] for convergence (the caller re-PUTs, a
    /// duplicate at worst) and as ambiguous for a purge (it refuses).
    pub fn locate(mut self, claimed: &HashSet<String>) -> (ReplicaLocation, ReplicaEvidence) {
        self.exact.retain(|candidate| !claimed.contains(candidate));
        if !self.exact.is_empty() {
            return (ReplicaLocation::from_matches(self.exact), ReplicaEvidence::Etag);
        }
        self.shaped.retain(|candidate| !claimed.contains(candidate));
        (ReplicaLocation::from_matches(self.shaped), ReplicaEvidence::Shape)
    }
}

#[derive(Debug)]
pub enum BucketTargetError {
    BucketRemoteTargetNotFound {
        bucket: String,
    },
    /// The bucket's persisted targets configuration exists but cannot be
    /// decoded. Distinct from `BucketRemoteTargetNotFound`, which means the
    /// bucket genuinely has no targets: callers must not degrade this one to
    /// an empty target set (rustfs/backlog#2282).
    BucketRemoteTargetsUnreadable {
        bucket: String,
    },
    BucketRemoteArnTypeInvalid {
        bucket: String,
    },
    BucketRemoteAlreadyExists {
        bucket: String,
    },
    BucketRemoteArnInvalid {
        bucket: String,
    },
    RemoteTargetConnectionErr {
        bucket: String,
        access_key: String,
        error: String,
    },
    BucketReplicationSourceNotVersioned {
        bucket: String,
    },
    BucketRemoteTargetNotVersioned {
        bucket: String,
    },
    /// The source bucket has Object Lock and the target bucket does not.
    BucketRemoteTargetObjectLockNotEnabled {
        bucket: String,
    },
    BucketRemoteRemoveDisallowed {
        bucket: String,
    },

    Io(std::io::Error),
}

impl fmt::Display for BucketTargetError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            BucketTargetError::BucketRemoteTargetNotFound { bucket } => {
                write!(f, "Remote target not found for bucket: {bucket}")
            }
            BucketTargetError::BucketRemoteTargetsUnreadable { bucket } => {
                write!(f, "Persisted replication target configuration is unreadable for bucket: {bucket}")
            }
            BucketTargetError::BucketRemoteArnTypeInvalid { bucket } => {
                write!(f, "Invalid ARN type for bucket: {bucket}")
            }
            BucketTargetError::BucketRemoteAlreadyExists { bucket } => {
                write!(f, "Remote target already exists for bucket: {bucket}")
            }
            BucketTargetError::BucketRemoteArnInvalid { bucket } => {
                write!(f, "Invalid ARN for bucket: {bucket}")
            }
            BucketTargetError::RemoteTargetConnectionErr {
                bucket,
                access_key: _,
                error,
            } => {
                write!(
                    f,
                    "Connection error for bucket: {bucket}, access key: {REDACTED_CREDENTIAL}, error: {error}"
                )
            }
            BucketTargetError::BucketReplicationSourceNotVersioned { bucket } => {
                write!(f, "Replication source bucket not versioned: {bucket}")
            }
            BucketTargetError::BucketRemoteTargetNotVersioned { bucket } => {
                write!(f, "Remote target bucket not versioned: {bucket}")
            }
            BucketTargetError::BucketRemoteTargetObjectLockNotEnabled { bucket } => {
                write!(f, "Remote target bucket does not have Object Lock enabled: {bucket}")
            }
            BucketTargetError::BucketRemoteRemoveDisallowed { bucket } => {
                write!(f, "Remote target removal disallowed for bucket: {bucket}")
            }
            BucketTargetError::Io(e) => write!(f, "IO error: {e}"),
        }
    }
}

impl From<std::io::Error> for BucketTargetError {
    fn from(e: std::io::Error) -> Self {
        BucketTargetError::Io(e)
    }
}

impl Error for BucketTargetError {}

#[cfg(test)]
mod tests {
    #[test]
    fn replica_write_id_survives_replay_and_distinguishes_inherited_source_metadata() {
        let version = Uuid::new_v4();
        let write_id = Uuid::new_v4();
        let record = format!("2:{write_id}:1:target:");
        assert_eq!(replica_write_marker(version, Some(&record)), Some((write_id, Some("1:target:"))));
        assert_eq!(replica_write_marker(version, Some("1:target:")), Some((version, Some("1:target:"))));
        assert_eq!(replica_write_marker(version, Some("2:invalid:unknown")), None);
        assert_eq!(
            replica_write_marker(version, Some("2:00000000-0000-0000-0000-000000000000:unknown")),
            None
        );
    }

    #[test]
    fn replica_source_version_metadata_respects_destination_user_metadata() {
        let version = uuid::Uuid::new_v4();
        let mut headers = http::HeaderMap::new();
        let key = super::REPLICA_SOURCE_VERSION_HEADER;
        let payload_size = super::S3_USER_METADATA_LIMIT - key.len() - 36 - "x-amz-meta-existing".len();
        headers.insert("x-amz-meta-existing", http::HeaderValue::from_str(&"a".repeat(payload_size)).unwrap());
        super::insert_replica_source_version(&mut headers, version);
        assert_eq!(headers[key].to_str().unwrap(), version.hyphenated().to_string());

        headers.insert(key, http::HeaderValue::from_static("existing-user-value"));
        super::insert_replica_source_version(&mut headers, version);
        assert_eq!(headers[key], "existing-user-value");

        headers.remove(key);
        headers.insert("x-amz-meta-existing", http::HeaderValue::from_str(&"a".repeat(payload_size + 1)).unwrap());
        super::insert_replica_source_version(&mut headers, version);
        assert!(!headers.contains_key(key));
    }

    use super::*;
    use crate::bucket::remote_s3_client::{
        EXPIRED_REMOTE_TARGET_CREDENTIALS, RemoteS3RetryPolicy, RemoteTargetCredentialsProvider,
        build_aws_s3_http_client_for_spec, build_aws_s3_http_client_from_target_ca_pem,
        build_aws_s3_http_client_with_trust_store, build_insecure_aws_s3_http_client, compose_replication_trust_store,
        load_tls_path_ca_bundles, remote_sdk_credentials, replication_request_checksum_calculation,
        validate_remote_endpoint_inner, validate_target_ca_pem,
    };
    use aws_credential_types::Credentials as SdkCredentials;
    use aws_sdk_s3::Config as S3Config;
    use aws_sdk_s3::config::{Region as SdkRegion, RequestChecksumCalculation, SharedCredentialsProvider, SharedHttpClient};
    use aws_smithy_runtime_api::client::http::{
        HttpConnector as SmithyHttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn,
    };
    use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
    use aws_smithy_types::body::SdkBody;
    use rcgen::generate_simple_self_signed;
    use rustfs_config::{RUSTFS_CA_CERT, RUSTFS_TLS_CERT};
    use rustfs_utils::egress::OutboundUrlError;
    use rustfs_utils::http::AMZ_SERVER_SIDE_ENCRYPTION;

    // The startup panic fix for hosts without a CA bundle (issue #6734) rests
    // on two properties: the health-check client constructor never panics, and
    // its degraded fallback — an explicit empty trust store — always builds.
    #[test]
    fn health_check_client_construction_never_panics() {
        let _ = build_health_check_client();
        HttpClient::builder()
            .tls_certs_only(std::iter::empty::<reqwest::Certificate>())
            .build()
            .expect("empty-trust-store client build must succeed without touching system roots");
    }

    #[derive(Clone, Debug)]
    struct RecordingHttpConnector {
        request_uris: Arc<std::sync::Mutex<Vec<String>>>,
    }

    impl SmithyHttpConnector for RecordingHttpConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            self.request_uris
                .lock()
                .expect("recorded request lock should not be poisoned")
                .push(request.uri().to_string());
            HttpConnectorFuture::ready(Ok(HttpResponse::new(
                aws_smithy_runtime_api::http::StatusCode::try_from(204_u16).expect("204 should be a valid response status"),
                SdkBody::empty(),
            )))
        }
    }

    type RecordedHeaders = Arc<std::sync::Mutex<Vec<Vec<(String, String)>>>>;

    /// Records full request headers and answers with canned response headers,
    /// for asserting wire framing and response parsing.
    #[derive(Clone, Debug)]
    struct RecordingHeaderConnector {
        request_headers: RecordedHeaders,
        response_headers: Vec<(String, String)>,
    }

    impl SmithyHttpConnector for RecordingHeaderConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            self.request_headers
                .lock()
                .expect("recorded header lock should not be poisoned")
                .push(
                    request
                        .headers()
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                );
            let mut response = HttpResponse::new(
                aws_smithy_runtime_api::http::StatusCode::try_from(200_u16).expect("200 should be a valid response status"),
                SdkBody::empty(),
            );
            for (name, value) in &self.response_headers {
                response.headers_mut().insert(name.clone(), value.clone());
            }
            HttpConnectorFuture::ready(Ok(response))
        }
    }

    fn header_recording_target_client(response_headers: Vec<(String, String)>) -> (TargetClient, RecordedHeaders) {
        header_recording_target_client_with_checksums(response_headers, replication_request_checksum_calculation())
    }

    fn header_recording_target_client_with_checksums(
        response_headers: Vec<(String, String)>,
        checksums: RequestChecksumCalculation,
    ) -> (TargetClient, RecordedHeaders) {
        let request_headers: RecordedHeaders = Arc::new(std::sync::Mutex::new(Vec::new()));
        let connector = SharedHttpConnector::new(RecordingHeaderConnector {
            request_headers: Arc::clone(&request_headers),
            response_headers,
        });
        let http_client = http_client_fn(move |_settings, _components| connector.clone());
        let client =
            s3_client_for_endpoint_test_with_checksums("https://localhost:443".to_string(), Some(http_client), checksums);
        (
            TargetClient {
                source_bucket: "bucket".to_owned(),
                capabilities: TargetCapabilities::without_default_retention(),
                upload_slots: None,
                endpoint: "https://localhost:443".to_string(),
                credentials: None,
                bucket: "target-bucket".to_string(),
                storage_class: String::new(),
                disable_proxy: false,
                arn: "arn:rustfs:replication:us-east-1:target:bucket".to_string(),
                reset_id: String::new(),
                site_peer_deployment_id: String::new(),
                replica_repair_endpoint: None,
                secure: true,
                health_check_duration: Duration::from_secs(5),
                replicate_sync: false,
                client: Arc::new(client),
                timeouts: TargetRequestTimeouts::default(),
            },
            request_headers,
        )
    }

    #[derive(Debug, Clone)]
    struct TimedResponseConnector {
        upload_delay: Duration,
        response_delay: Duration,
        prefix_bytes: usize,
        response: bytes::Bytes,
        frames: Arc<std::sync::atomic::AtomicUsize>,
        dropped: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct ResponseDrop(Arc<std::sync::atomic::AtomicUsize>);
    impl Drop for ResponseDrop {
        fn drop(&mut self) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl SmithyHttpConnector for TimedResponseConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let settings = self.clone();
            HttpConnectorFuture::new(async move {
                http_body_util::BodyExt::collect(request.into_body())
                    .await
                    .map_err(aws_smithy_runtime_api::client::result::ConnectorError::io)?;
                tokio::time::sleep(settings.upload_delay).await;
                let guard = ResponseDrop(Arc::clone(&settings.dropped));
                let stream = futures::stream::unfold(
                    (settings.prefix_bytes, Some(settings.response), true, guard),
                    move |(remaining, mut body, first, guard)| {
                        let frames = Arc::clone(&settings.frames);
                        async move {
                            if remaining == 0 && body.is_none() {
                                return None;
                            }
                            if !first {
                                tokio::time::sleep(settings.response_delay).await;
                            }
                            let bytes = if remaining > 0 {
                                bytes::Bytes::from_static(b" ")
                            } else {
                                body.take()?
                            };
                            frames.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                            Some((
                                Ok::<_, std::io::Error>(http_body::Frame::data(bytes)),
                                (remaining.saturating_sub(1), body, false, guard),
                            ))
                        }
                    },
                )
                .fuse();
                let body = SdkBody::from_body_1_x(http_body_util::StreamBody::new(stream));
                let mut response =
                    HttpResponse::new(aws_smithy_runtime_api::http::StatusCode::try_from(200u16).expect("status"), body);
                response.headers_mut().insert("etag", "\"test-etag\"");
                Ok(response)
            })
        }
    }

    fn timed_response_target(
        upload_delay: Duration,
        response_delay: Duration,
        prefix_bytes: usize,
        response: &'static [u8],
    ) -> (TargetClient, Arc<std::sync::atomic::AtomicUsize>, Arc<std::sync::atomic::AtomicUsize>) {
        let frames = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let dropped = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let connector = SharedHttpConnector::new(TimedResponseConnector {
            upload_delay,
            response_delay,
            prefix_bytes,
            response: bytes::Bytes::from_static(response),
            frames: Arc::clone(&frames),
            dropped: Arc::clone(&dropped),
        });
        let http_client = http_client_fn(move |_settings, _components| connector.clone());
        let (mut target, _) = header_recording_target_client(Vec::new());
        target.timeouts = TargetRequestTimeouts {
            request: Duration::from_secs(2),
            complete: Duration::from_secs(10),
            minimum_transfer_rate: 1024 * 1024,
        };
        target.client = Arc::new(S3Client::from_conf(
            target
                .client
                .config()
                .to_builder()
                .http_client(http_client)
                .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
                .timeout_config(
                    aws_smithy_types::timeout::TimeoutConfig::builder()
                        .operation_timeout(target.timeouts.request)
                        .build(),
                )
                .build(),
        ));
        (target, frames, dropped)
    }

    #[test]
    fn replication_upload_budgets_preserve_large_transfers_and_reject_invalid_sizes() {
        let policy = TargetRequestTimeouts::default();
        assert_eq!(policy.upload_timeout(0).expect("empty upload"), Duration::from_secs(60));
        assert_eq!(
            policy.upload_timeout(5 * 1024 * 1024 * 1024).expect("maximum single PUT"),
            Duration::from_secs(15420)
        );
        assert!(policy.upload_timeout(-1).is_err());
        let slow = TargetRequestTimeouts {
            minimum_transfer_rate: 1,
            ..policy
        };
        assert!(slow.upload_timeout(i64::MAX).is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn replication_upload_response_deadline_is_independent_of_size_and_checksum_override() {
        for operation in ["put", "forwarded-checksum", "part"] {
            let (target, frames, dropped) = timed_response_target(Duration::from_secs(4), Duration::from_millis(500), 100, b"");
            let body = vec![b'x'; 2 * 1024 * 1024];
            let size = i64::try_from(body.len()).expect("size");
            let started = tokio::time::Instant::now();
            let error = if operation == "part" {
                target
                    .put_object_part(
                        "bucket",
                        "key",
                        "upload",
                        1,
                        size,
                        ByteStream::from(body),
                        &PutObjectPartOptions::default(),
                    )
                    .await
                    .expect_err("response deadline")
            } else {
                let mut opts = PutObjectOptions::default();
                if operation == "forwarded-checksum" {
                    opts.user_metadata.insert(
                        "x-amz-checksum-sha256".to_owned(),
                        "OoJ3yNhRwv3wwtZoGqEIPrPX9xwTnfLl+ka0wStN1g0=".to_owned(),
                    );
                }
                target
                    .put_object("bucket", "key", size, ByteStream::from(body), &opts)
                    .await
                    .expect_err("response deadline")
            };
            assert!(
                started.elapsed() >= Duration::from_secs(6),
                "upload gets its full independent window: {error}"
            );
            assert!(
                started.elapsed() < target.timeouts.upload_timeout(size).expect("budget"),
                "response must end before the larger total deadline"
            );
            assert!(
                frames.load(std::sync::atomic::Ordering::SeqCst) >= 2,
                "trickle delivered progress before failure"
            );
            assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1, "transport body released");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn uploads_report_their_progress_and_timeouts_to_the_endpoint_slots() {
        let body = vec![b'x'; 128 * 1024];
        let size = i64::try_from(body.len()).expect("size");
        for operation in ["put", "part"] {
            // A prompt upload, and one that outlasts any budget.
            for (upload_delay, gives_up) in [(1, false), (3600, true)] {
                let (mut target, _, _) =
                    timed_response_target(Duration::from_secs(upload_delay), Duration::from_millis(100), 5, b"");
                let slots = Arc::new(EndpointUploadSlots::new("http://target".to_string(), 500));
                target.upload_slots = Some(Arc::clone(&slots));
                let body = ByteStream::from(body.clone());
                let succeeded = if operation == "part" {
                    let opts = PutObjectPartOptions::default();
                    target
                        .put_object_part("bucket", "key", "upload", 1, size, body, &opts)
                        .await
                        .is_ok()
                } else {
                    target
                        .put_object("bucket", "key", size, body, &PutObjectOptions::default())
                        .await
                        .is_ok()
                };
                assert_eq!(succeeded, !gives_up, "{operation}");
                assert_eq!(slots.completed(), usize::from(succeeded), "{operation}");
                let (counted, given_up) = slots.window_report();
                assert!(counted > 0, "{operation}: the body is counted as it leaves");
                assert_eq!(given_up, gives_up, "{operation}");
            }
        }
    }

    /// Takes the first chunk of a body, pauses, and takes the rest.
    #[derive(Debug, Clone)]
    struct PausingConnector(Duration);

    impl SmithyHttpConnector for PausingConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let pause = self.0;
            HttpConnectorFuture::new(async move {
                let mut body = request.into_body();
                let io = aws_smithy_runtime_api::client::result::ConnectorError::io;
                http_body_util::BodyExt::frame(&mut body)
                    .await
                    .expect("a first chunk")
                    .map_err(io)?;
                tokio::time::sleep(pause).await;
                http_body_util::BodyExt::collect(body).await.map_err(io)?;
                let status = aws_smithy_runtime_api::http::StatusCode::try_from(200u16).expect("status");
                let mut response = HttpResponse::new(status, SdkBody::empty());
                response.headers_mut().insert("etag", "\"test-etag\"");
                Ok(response)
            })
        }
    }

    /// The SDK reads its own clock, which must follow the paused one.
    #[derive(Debug)]
    struct TokioClock(tokio::time::Instant);

    impl aws_smithy_async::time::TimeSource for TokioClock {
        fn now(&self) -> std::time::SystemTime {
            std::time::SystemTime::UNIX_EPOCH + self.0.elapsed()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_upload_outlasts_a_pause_of_the_connection_but_not_a_dead_one() {
        for (pause, succeeds) in [(15, true), (45, false)] {
            let (mut target, _) = header_recording_target_client(Vec::new());
            let connector = SharedHttpConnector::new(PausingConnector(Duration::from_secs(pause)));
            target.client = Arc::new(S3Client::from_conf(
                target
                    .client
                    .config()
                    .to_builder()
                    .http_client(http_client_fn(move |_settings, _components| connector.clone()))
                    .time_source(TokioClock(tokio::time::Instant::now()))
                    .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
                    .build(),
            ));
            let chunks =
                (0..4).map(|_| Ok::<_, std::io::Error>(http_body::Frame::data(bytes::Bytes::from_static(&[b'x'; 1024]))));
            let body = SdkBody::from_body_1_x(http_body_util::StreamBody::new(futures::stream::iter(chunks)));
            let started = tokio::time::Instant::now();
            let result = target
                .put_object("bucket", "key", 4096, ByteStream::new(body), &PutObjectOptions::default())
                .await;
            assert_eq!(result.is_ok(), succeeds, "a pause of {pause} seconds: {result:?}");
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "a dead connection is given up well before the 63 second budget: {:?}",
                started.elapsed()
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_bandwidth_limited_target_tells_nothing_of_the_link() {
        // Ignored when another test of the process got there first.
        crate::runtime::global::init_global_bucket_monitor(1);
        let monitor = runtime_sources::bucket_monitor().expect("the monitor is installed");
        for throttled in [false, true] {
            let (mut target, _, _) = timed_response_target(Duration::ZERO, Duration::ZERO, 0, b"");
            let slots = Arc::new(EndpointUploadSlots::new("http://target".to_string(), 500));
            target.source_bucket = "bandwidth-limited-source".to_string();
            target.upload_slots = Some(Arc::clone(&slots));
            if throttled {
                monitor.set_bandwidth_limit(&target.source_bucket, &target.arn, 1024 * 1024);
            }
            target
                .put_object("bucket", "key", 4, ByteStream::from_static(b"body"), &PutObjectOptions::default())
                .await
                .expect("the target takes it");
            let (counted, _) = slots.window_report();
            assert_eq!(counted > 0, !throttled, "a rate held down by request is not that of the link");
            assert_eq!(slots.completed(), 1, "but a target that took an upload early may get more");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn replication_slow_upload_preserves_transfer_window_and_streaming_get_body() {
        let (target, _, _) = timed_response_target(Duration::from_secs(4), Duration::from_millis(100), 5, b"");
        let body = vec![b'x'; 2 * 1024 * 1024];
        let size = i64::try_from(body.len()).expect("size");
        target
            .put_object("bucket", "key", size, ByteStream::from(body), &PutObjectOptions::default())
            .await
            .expect("slow upload, prompt response");
        let (target, _, dropped) = timed_response_target(Duration::ZERO, Duration::from_secs(1), 5, b"payload");
        let response = target
            .get_object("bucket", "key", None, None, None, HeaderMap::new())
            .await
            .expect("GET headers");
        let started = tokio::time::Instant::now();
        let body = response
            .body
            .collect()
            .await
            .expect("streamed GET remains outside upload deadline")
            .into_bytes();
        assert!(started.elapsed() > target.timeouts.request);
        assert_eq!(&body[..], b"     payload");
        assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn replication_complete_processing_whitespace_has_a_separate_bounded_window() {
        const RESULT: &[u8] = b"<CompleteMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ETag>\"etag\"</ETag></CompleteMultipartUploadResult>";
        for prefix in [5, 100] {
            let (target, frames, dropped) = timed_response_target(Duration::ZERO, Duration::from_secs(1), prefix, RESULT);
            let started = tokio::time::Instant::now();
            let result = target
                .complete_multipart_upload(
                    "bucket",
                    "key",
                    "upload",
                    vec![CompletedPart::builder().part_number(1).e_tag("etag").build()],
                    &PutObjectOptions::default(),
                )
                .await;
            if prefix == 5 {
                assert!(result.is_ok(), "legal processing whitespace: {result:?}");
            } else {
                assert!(result.is_err());
                assert!(started.elapsed() <= Duration::from_secs(11));
            }
            assert!(started.elapsed() > target.timeouts.request);
            assert!(frames.load(std::sync::atomic::Ordering::SeqCst) >= 2);
            assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn replication_control_operation_deadline_covers_response_trickle() {
        let (target, frames, dropped) =
            timed_response_target(Duration::ZERO, Duration::from_millis(500), 100, b"<VersioningConfiguration/>");
        let started = tokio::time::Instant::now();
        assert!(target.get_bucket_versioning("bucket").await.is_err());
        assert!(started.elapsed() <= Duration::from_secs(3));
        assert!(frames.load(std::sync::atomic::Ordering::SeqCst) >= 2);
        assert_eq!(dropped.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    fn streaming_test_body(payload: &'static [u8]) -> ByteStream {
        let stream = tokio_util::io::ReaderStream::new(std::io::Cursor::new(payload));
        let body = http_body_util::StreamBody::new(futures::StreamExt::map(stream, |r| r.map(http_body::Frame::data)));
        ByteStream::new(SdkBody::from_body_1_x(body))
    }

    #[test]
    fn replication_checksums_default_to_plain_payloads() {
        assert!(matches!(
            replication_request_checksum_calculation(),
            RequestChecksumCalculation::WhenRequired
        ));
    }

    #[tokio::test]
    async fn replication_put_object_sends_plain_signed_payloads_by_default() {
        let (client, recorded) = header_recording_target_client(Vec::new());
        client
            .put_object("target-bucket", "object", 4, streaming_test_body(b"data"), &PutObjectOptions::default())
            .await
            .expect("recorded put_object should succeed");

        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        let headers = &recorded[0];
        let header = |name: &str| {
            headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.as_str())
        };
        // The #6853 regression shape: trailer checksums force aws-chunked
        // framing, which a non-decoding target stores verbatim as the object.
        assert_eq!(header("x-amz-trailer"), None, "streaming uploads must not carry a trailer checksum");
        assert!(
            header("content-encoding").is_none_or(|v| !v.contains("aws-chunked")),
            "streaming uploads must not be aws-chunked framed"
        );
        assert_eq!(header("x-amz-decoded-content-length"), None);
        assert_eq!(header("content-length"), Some("4"));
    }

    fn recorded_header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    fn locked_put_options(source_etag: &str) -> PutObjectOptions {
        PutObjectOptions {
            mode: Some(ObjectLockRetentionMode::Governance),
            retain_until_date: OffsetDateTime::from_unix_timestamp(4_102_444_800).expect("valid timestamp"),
            internal: AdvancedPutOptions {
                source_etag: source_etag.to_string(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// rustfs#7082: a locked PUT of a plaintext single-part object carries a
    /// Content-MD5 derived from the source ETag, still as a plain payload.
    #[tokio::test]
    async fn locked_put_object_carries_content_md5_from_the_source_etag() {
        let (client, recorded) = header_recording_target_client(Vec::new());
        client
            .put_object(
                "target-bucket",
                "object",
                4,
                streaming_test_body(b"data"),
                &locked_put_options("\"8d777f385d3dfec8815d20f7496026dc\""),
            )
            .await
            .expect("recorded put_object should succeed");

        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        let headers = &recorded[0];
        // base64 of the MD5 bytes of "data".
        assert_eq!(recorded_header(headers, "content-md5"), Some("jXd/OF09/siBXSD3SWAm3A=="));
        assert_eq!(recorded_header(headers, "x-amz-object-lock-mode"), Some("GOVERNANCE"));
        assert_eq!(
            recorded_header(headers, "x-amz-trailer"),
            None,
            "Content-MD5 must not change the payload framing"
        );
        assert!(
            recorded_header(headers, "content-encoding").is_none_or(|v| !v.contains("aws-chunked")),
            "locked uploads stay plain signed payloads"
        );
        assert_eq!(recorded_header(headers, "content-length"), Some("4"));
    }

    /// A legal hold is an Object Lock parameter too.
    #[tokio::test]
    async fn legal_hold_put_object_carries_content_md5() {
        let (client, recorded) = header_recording_target_client(Vec::new());
        let opts = PutObjectOptions {
            legalhold: Some(ObjectLockLegalHoldStatus::On),
            internal: AdvancedPutOptions {
                source_etag: "8d777f385d3dfec8815d20f7496026dc".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };
        client
            .put_object("target-bucket", "object", 4, streaming_test_body(b"data"), &opts)
            .await
            .expect("recorded put_object should succeed");
        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        assert_eq!(recorded_header(&recorded[0], "content-md5"), Some("jXd/OF09/siBXSD3SWAm3A=="));
        assert_eq!(recorded_header(&recorded[0], "x-amz-object-lock-legal-hold"), Some("ON"));
    }

    /// When the source ETag is not the MD5 of the wire bytes (multipart
    /// layout, or an encrypted object) the SDK computes the checksum instead;
    /// with a streaming body that is a CRC32 trailer.
    #[tokio::test]
    async fn locked_put_object_without_a_usable_etag_uses_an_sdk_checksum() {
        for (label, opts) in [
            ("multipart etag", locked_put_options("8d777f385d3dfec8815d20f7496026dc-3")),
            ("managed sse", {
                let mut opts = locked_put_options("8d777f385d3dfec8815d20f7496026dc");
                opts.user_metadata
                    .insert(AMZ_SERVER_SIDE_ENCRYPTION.to_string(), "AES256".to_string());
                opts
            }),
        ] {
            let (client, recorded) = header_recording_target_client(Vec::new());
            client
                .put_object("target-bucket", "object", 4, streaming_test_body(b"data"), &opts)
                .await
                .expect("recorded put_object should succeed");
            let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
            let headers = &recorded[0];
            assert_eq!(
                recorded_header(headers, "content-md5"),
                None,
                "{label}: the source etag is not the wire MD5"
            );
            assert!(
                recorded_header(headers, "x-amz-sdk-checksum-algorithm").is_some_and(|v| v.eq_ignore_ascii_case("CRC32"))
                    || recorded_header(headers, "x-amz-checksum-crc32").is_some(),
                "{label}: the SDK must announce a CRC32 checksum; headers: {headers:?}"
            );
        }
    }

    /// With streaming checksums enabled the SDK adds a CRC32 trailer to every
    /// upload. A PUT that forwards the source's checksum must not get that
    /// second algorithm: a target that receives both keeps the trailer's and
    /// the forwarded SHA256 never reaches the replica (rustfs/backlog#2340).
    #[tokio::test]
    async fn streaming_put_object_with_forwarded_checksum_sends_no_sdk_checksum() {
        let (client, recorded) =
            header_recording_target_client_with_checksums(Vec::new(), RequestChecksumCalculation::WhenSupported);
        let mut forwarded = PutObjectOptions::default();
        forwarded.user_metadata.insert(
            "x-amz-checksum-sha256".to_string(),
            "OoJ3yNhRwv3wwtZoGqEIPrPX9xwTnfLl+ka0wStN1g0=".to_string(),
        );
        client
            .put_object("target-bucket", "object", 4, streaming_test_body(b"data"), &forwarded)
            .await
            .expect("recorded put_object should succeed");
        client
            .put_object("target-bucket", "object", 4, streaming_test_body(b"data"), &PutObjectOptions::default())
            .await
            .expect("recorded put_object should succeed");
        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        let with_forwarded = &recorded[0];
        assert_eq!(
            recorded_header(with_forwarded, "x-amz-checksum-sha256"),
            Some("OoJ3yNhRwv3wwtZoGqEIPrPX9xwTnfLl+ka0wStN1g0=")
        );
        assert_eq!(
            recorded_header(with_forwarded, "x-amz-trailer"),
            None,
            "the SDK must not add a trailer checksum"
        );
        assert_eq!(recorded_header(with_forwarded, "x-amz-sdk-checksum-algorithm"), None);
        // Control: the same client still streams a trailer when nothing is forwarded.
        let without_forwarded = &recorded[1];
        assert!(
            recorded_header(without_forwarded, "x-amz-trailer").is_some(),
            "streaming mode must still apply to uploads without a forwarded checksum: {without_forwarded:?}"
        );
    }

    /// The same rule for a multipart part: the target was told the upload's
    /// algorithm and refuses a part whose checksum is a different one.
    #[tokio::test]
    async fn streaming_put_object_part_with_forwarded_checksum_sends_no_sdk_checksum() {
        let (client, recorded) =
            header_recording_target_client_with_checksums(Vec::new(), RequestChecksumCalculation::WhenSupported);
        let mut forwarded = PutObjectPartOptions::default();
        forwarded.custom_header.insert(
            "x-amz-checksum-sha256",
            HeaderValue::from_static("OoJ3yNhRwv3wwtZoGqEIPrPX9xwTnfLl+ka0wStN1g0="),
        );
        for opts in [&forwarded, &PutObjectPartOptions::default()] {
            client
                .put_object_part("target-bucket", "object", "upload", 1, 4, streaming_test_body(b"data"), opts)
                .await
                .expect("recorded put_object_part should succeed");
        }
        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        let with_forwarded = &recorded[0];
        assert_eq!(
            recorded_header(with_forwarded, "x-amz-checksum-sha256"),
            Some("OoJ3yNhRwv3wwtZoGqEIPrPX9xwTnfLl+ka0wStN1g0=")
        );
        assert_eq!(
            recorded_header(with_forwarded, "x-amz-trailer"),
            None,
            "the SDK must not add a trailer checksum"
        );
        assert_eq!(recorded_header(with_forwarded, "x-amz-sdk-checksum-algorithm"), None);
        // Control: the same client still streams a trailer when nothing is forwarded.
        let without_forwarded = &recorded[1];
        assert!(
            recorded_header(without_forwarded, "x-amz-trailer").is_some(),
            "streaming mode must still apply to parts without a forwarded checksum: {without_forwarded:?}"
        );
    }

    /// A forwarded source checksum already satisfies the rule; nothing is added.
    #[tokio::test]
    async fn locked_put_object_keeps_a_forwarded_source_checksum() {
        let (client, recorded) = header_recording_target_client(Vec::new());
        let mut opts = locked_put_options("8d777f385d3dfec8815d20f7496026dc");
        opts.user_metadata
            .insert("x-amz-checksum-crc32".to_string(), "rfPzYw==".to_string());
        client
            .put_object("target-bucket", "object", 4, streaming_test_body(b"data"), &opts)
            .await
            .expect("recorded put_object should succeed");
        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        let headers = &recorded[0];
        assert_eq!(recorded_header(headers, "x-amz-checksum-crc32"), Some("rfPzYw=="));
        assert_eq!(recorded_header(headers, "content-md5"), None);
        assert_eq!(recorded_header(headers, "x-amz-trailer"), None);
    }

    /// Without Object Lock parameters, into a bucket without a default
    /// retention, the plain-payload default is untouched.
    #[tokio::test]
    async fn unlocked_put_object_adds_no_integrity_header() {
        let (client, recorded) = header_recording_target_client(Vec::new());
        let opts = PutObjectOptions {
            internal: AdvancedPutOptions {
                source_etag: "8d777f385d3dfec8815d20f7496026dc".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };
        client
            .put_object("target-bucket", "object", 4, streaming_test_body(b"data"), &opts)
            .await
            .expect("recorded put_object should succeed");
        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        let headers = &recorded[0];
        assert_eq!(recorded_header(headers, "content-md5"), None);
        assert_eq!(recorded_header(headers, "x-amz-trailer"), None);
        assert_eq!(recorded_header(headers, "x-amz-sdk-checksum-algorithm"), None);
    }

    fn unlocked_put_options(source_etag: &str) -> PutObjectOptions {
        PutObjectOptions {
            internal: AdvancedPutOptions {
                source_etag: source_etag.to_string(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// rustfs#10477: a bucket default retention locks every upload, so a PUT
    /// naming no retention of its own still needs an integrity header.
    #[tokio::test]
    async fn put_object_under_a_default_retention_carries_content_md5_without_lock_params() {
        let (client, recorded) = header_recording_target_client(Vec::new());
        client.record_target_default_retention(Some(true));
        client
            .put_object(
                "target-bucket",
                "object",
                4,
                streaming_test_body(b"data"),
                &unlocked_put_options("8d777f385d3dfec8815d20f7496026dc"),
            )
            .await
            .expect("recorded put_object should succeed");
        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        assert_eq!(recorded.len(), 1, "a cached lock answer sends no probe");
        let headers = &recorded[0];
        assert_eq!(recorded_header(headers, "content-md5"), Some("jXd/OF09/siBXSD3SWAm3A=="));
        assert_eq!(recorded_header(headers, "x-amz-object-lock-mode"), None);
        assert_eq!(recorded_header(headers, "x-amz-trailer"), None);
    }

    /// The same rule when the source ETag is not the wire MD5: the SDK
    /// computes the checksum.
    #[tokio::test]
    async fn put_object_under_a_default_retention_without_a_usable_etag_uses_an_sdk_checksum() {
        let (client, recorded) = header_recording_target_client(Vec::new());
        client.record_target_default_retention(Some(true));
        client
            .put_object(
                "target-bucket",
                "object",
                4,
                streaming_test_body(b"data"),
                &unlocked_put_options("8d777f385d3dfec8815d20f7496026dc-3"),
            )
            .await
            .expect("recorded put_object should succeed");
        let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
        let headers = &recorded[0];
        assert_eq!(recorded_header(headers, "content-md5"), None);
        assert!(
            recorded_header(headers, "x-amz-sdk-checksum-algorithm").is_some_and(|v| v.eq_ignore_ascii_case("CRC32"))
                || recorded_header(headers, "x-amz-checksum-crc32").is_some(),
            "the SDK must announce a CRC32 checksum; headers: {headers:?}"
        );
    }

    /// A target answering the default-retention probe with `lock_answer` and
    /// each PutObject with the next of `put_answers` (then 200). The log
    /// names each request with the integrity headers it carried.
    fn object_lock_probe_client(
        lock_answer: (u16, &'static str),
        put_answers: Vec<(u16, &'static str)>,
    ) -> (TargetClient, Arc<std::sync::Mutex<Vec<String>>>) {
        let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = Arc::clone(&requests);
        let put_answers = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from(put_answers)));
        let client = scripted_target_client(move |request| {
            let uri = request.uri().to_string();
            let is_probe = request.method() == "GET" && uri.contains("object-lock");
            let headers = request.headers();
            let content_md5 = headers.get("content-md5").unwrap_or("none").to_string();
            let sdk_checksum = headers.get("x-amz-sdk-checksum-algorithm").is_some()
                || headers.get("x-amz-trailer").is_some()
                || headers.iter().any(|(name, _)| name.starts_with("x-amz-checksum-"));
            seen.lock()
                .expect("request log lock should not be poisoned")
                .push(if is_probe {
                    "probe".to_string()
                } else {
                    format!("put content-md5={content_md5} sdk-checksum={sdk_checksum}")
                });
            if is_probe {
                return s3_http_response(lock_answer.0, &[], lock_answer.1);
            }
            match put_answers
                .lock()
                .expect("put answers lock should not be poisoned")
                .pop_front()
            {
                Some((status, body)) => s3_http_response(status, &[], body),
                None => s3_http_response(200, &[("etag", "\"8d777f385d3dfec8815d20f7496026dc\"")], ""),
            }
        });
        let client = TargetClient {
            capabilities: TargetCapabilities::default(),
            ..client
        };
        (client, requests)
    }

    const DEFAULT_RETENTION_CONFIGURATION: &str = "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>";
    const PROBE_REFUSED: (u16, &str) = (403, "<Error><Code>AccessDenied</Code><Message>denied</Message></Error>");

    /// Age the cached probe answer past its TTL so the next write re-probes.
    fn expire_default_retention_probe(client: &TargetClient) {
        let mut record = client
            .capabilities
            .default_retention
            .write()
            .unwrap_or_else(|err| err.into_inner());
        if let Some(record) = record.as_mut() {
            record.recorded_at = Instant::now()
                .checked_sub(TARGET_DEFAULT_RETENTION_PROBE_TTL + Duration::from_secs(1))
                .expect("the monotonic clock is past one probe TTL");
        }
    }

    /// The probe answer expires, so a default retention added or removed
    /// later is seen within one TTL.
    #[tokio::test]
    async fn put_object_reprobes_after_the_answer_expires() {
        let (client, requests) = object_lock_probe_client((200, DEFAULT_RETENTION_CONFIGURATION), Vec::new());
        let opts = unlocked_put_options("8d777f385d3dfec8815d20f7496026dc");
        client
            .put_object("target-bucket", "object", 4, ByteStream::from_static(b"data"), &opts)
            .await
            .expect("scripted put_object should succeed");
        expire_default_retention_probe(&client);
        client
            .put_object("target-bucket", "object", 4, ByteStream::from_static(b"data"), &opts)
            .await
            .expect("scripted put_object should succeed");
        let log = request_log(&requests);
        assert_eq!(log.iter().filter(|entry| *entry == "probe").count(), 2, "{log:?}");
    }

    fn request_log(requests: &Arc<std::sync::Mutex<Vec<String>>>) -> Vec<String> {
        requests.lock().expect("request log lock should not be poisoned").clone()
    }

    /// The target bucket is probed once and the answer reused.
    #[tokio::test]
    async fn put_object_probes_the_target_default_retention_once() {
        let (client, requests) = object_lock_probe_client((200, DEFAULT_RETENTION_CONFIGURATION), Vec::new());
        let opts = unlocked_put_options("8d777f385d3dfec8815d20f7496026dc");
        for _ in 0..2 {
            client
                .put_object("target-bucket", "object", 4, ByteStream::from_static(b"data"), &opts)
                .await
                .expect("scripted put_object should succeed");
        }
        assert_eq!(
            request_log(&requests),
            vec![
                "probe".to_string(),
                "put content-md5=jXd/OF09/siBXSD3SWAm3A== sdk-checksum=false".to_string(),
                "put content-md5=jXd/OF09/siBXSD3SWAm3A== sdk-checksum=false".to_string(),
            ]
        );
    }

    /// A target without a default retention keeps the plain payload, Object
    /// Lock enabled or not. One that cannot answer gets only the free
    /// Content-MD5: an SDK checksum would reframe the body as aws-chunked,
    /// which some targets refuse.
    #[tokio::test]
    async fn put_object_integrity_follows_the_probe_answer() {
        let plain_md5 = "8d777f385d3dfec8815d20f7496026dc";
        let multipart_etag = "8d777f385d3dfec8815d20f7496026dc-3";
        for (label, answer, source_etag, expected) in [
            (
                "lock without default retention",
                (
                    200,
                    "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
                ),
                plain_md5,
                "put content-md5=none sdk-checksum=false",
            ),
            (
                "no lock configuration",
                (
                    404,
                    "<Error><Code>ObjectLockConfigurationNotFoundError</Code><Message>none</Message></Error>",
                ),
                plain_md5,
                "put content-md5=none sdk-checksum=false",
            ),
            (
                "probe refused, wire MD5 known",
                PROBE_REFUSED,
                plain_md5,
                "put content-md5=jXd/OF09/siBXSD3SWAm3A== sdk-checksum=false",
            ),
            (
                "probe refused, wire MD5 unknown",
                PROBE_REFUSED,
                multipart_etag,
                "put content-md5=none sdk-checksum=false",
            ),
        ] {
            let (client, requests) = object_lock_probe_client(answer, Vec::new());
            client
                .put_object(
                    "target-bucket",
                    "object",
                    4,
                    ByteStream::from_static(b"data"),
                    &unlocked_put_options(source_etag),
                )
                .await
                .expect("scripted put_object should succeed");
            assert_eq!(request_log(&requests), vec!["probe".to_string(), expected.to_string()], "{label}");
        }
    }

    /// A target that refuses a write for lacking an integrity header locks
    /// uploads whatever the probe said: the next attempt carries one, without
    /// waiting for the probe answer to expire.
    #[tokio::test]
    async fn put_object_learns_the_integrity_rule_from_a_rejection() {
        let (client, requests) = object_lock_probe_client(
            PROBE_REFUSED,
            vec![(
                400,
                "<Error><Code>InvalidRequest</Code><Message>Content-MD5 OR x-amz-checksum- HTTP header is required for Put Object requests with Object Lock parameters</Message></Error>",
            )],
        );
        let opts = unlocked_put_options("8d777f385d3dfec8815d20f7496026dc-3");
        let err = client
            .put_object("target-bucket", "object", 4, ByteStream::from_static(b"data"), &opts)
            .await
            .expect_err("the scripted target refuses the first PUT");
        assert_eq!(err.code.as_deref(), Some("InvalidRequest"));
        client
            .put_object("target-bucket", "object", 4, ByteStream::from_static(b"data"), &opts)
            .await
            .expect("the retried PUT carries an integrity header");
        // A later probe that still goes unanswered must not unlearn it.
        expire_default_retention_probe(&client);
        client
            .put_object("target-bucket", "object", 4, ByteStream::from_static(b"data"), &opts)
            .await
            .expect("a PUT after the probe expired still carries an integrity header");
        assert_eq!(
            request_log(&requests),
            vec![
                "probe".to_string(),
                "put content-md5=none sdk-checksum=false".to_string(),
                "put content-md5=none sdk-checksum=true".to_string(),
                "put content-md5=none sdk-checksum=true".to_string(),
            ]
        );
    }

    #[test]
    fn object_lock_integrity_rejection_matches_only_the_integrity_rule() {
        assert!(is_object_lock_integrity_rejection(
            Some("InvalidRequest"),
            Some("Content-MD5 OR x-amz-checksum- HTTP header is required for Put Part requests with Object Lock parameters")
        ));
        assert!(!is_object_lock_integrity_rejection(
            Some("InvalidRequest"),
            Some("bucket is not versioned")
        ));
        assert!(!is_object_lock_integrity_rejection(
            Some("AccessDenied"),
            Some("Content-MD5 OR x-amz-checksum-")
        ));
        assert!(!is_object_lock_integrity_rejection(None, None));
    }

    /// rustfs#10477: a part carries its Content-MD5 whenever the caller knows
    /// it, whatever the bucket's lock state and without probing it; a
    /// forwarded part checksum already satisfies the rule.
    #[tokio::test]
    async fn put_object_part_carries_a_known_content_md5() {
        let with_md5 = PutObjectPartOptions {
            md5_base64: "jXd/OF09/siBXSD3SWAm3A==".to_string(),
            ..Default::default()
        };
        let mut with_forwarded = with_md5.clone();
        with_forwarded
            .custom_header
            .insert("x-amz-checksum-crc32", HeaderValue::from_static("rfPzYw=="));
        for (label, opts, expected) in [
            ("md5 known", &with_md5, Some("jXd/OF09/siBXSD3SWAm3A==")),
            ("forwarded checksum", &with_forwarded, None),
            ("md5 unknown", &PutObjectPartOptions::default(), None),
        ] {
            let (client, recorded) = header_recording_target_client(Vec::new());
            client
                .put_object_part("target-bucket", "object", "upload", 1, 4, streaming_test_body(b"data"), opts)
                .await
                .expect("recorded put_object_part should succeed");
            let recorded = recorded.lock().expect("recorded header lock should not be poisoned");
            assert_eq!(recorded.len(), 1, "{label}: a part never probes the bucket");
            assert_eq!(recorded_header(&recorded[0], "content-md5"), expected, "{label}");
        }
    }

    #[tokio::test]
    async fn put_object_returns_the_etag_the_target_stored() {
        let (client, _) =
            header_recording_target_client(vec![("etag".to_string(), "\"9a0364b9e99bb480dd25e1f0284c8555\"".to_string())]);
        let response = client
            .put_object(
                "target-bucket",
                "object",
                4,
                ByteStream::from_static(b"data"),
                &PutObjectOptions::default(),
            )
            .await
            .expect("recorded put_object should succeed");
        assert_eq!(response.etag.as_deref(), Some("\"9a0364b9e99bb480dd25e1f0284c8555\""));
    }

    #[tokio::test]
    async fn put_object_withholds_the_etag_under_target_side_kms() {
        let (client, _) = header_recording_target_client(vec![
            ("etag".to_string(), "\"9a0364b9e99bb480dd25e1f0284c8555\"".to_string()),
            ("x-amz-server-side-encryption".to_string(), "aws:kms".to_string()),
        ]);
        let response = client
            .put_object(
                "target-bucket",
                "object",
                4,
                ByteStream::from_static(b"data"),
                &PutObjectOptions::default(),
            )
            .await
            .expect("recorded put_object should succeed");
        assert!(
            response.etag.is_none(),
            "a KMS-encrypted replica's etag is not the content MD5 and must be withheld"
        );
    }

    #[derive(Clone, Debug)]
    struct RecordingAuthConnector {
        signed_requests: Arc<std::sync::Mutex<Vec<(bool, bool)>>>,
    }

    impl SmithyHttpConnector for RecordingAuthConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            let has_expected_token = request.headers().get("x-amz-security-token") == Some("temporary-session-token");
            let has_authorization = request.headers().contains_key("authorization");
            self.signed_requests
                .lock()
                .expect("recorded auth request lock should not be poisoned")
                .push((has_expected_token, has_authorization));
            HttpConnectorFuture::ready(Ok(HttpResponse::new(
                aws_smithy_runtime_api::http::StatusCode::try_from(200_u16).expect("200 should be a valid response status"),
                SdkBody::empty(),
            )))
        }
    }

    fn recording_target_client() -> (TargetClient, Arc<std::sync::Mutex<Vec<String>>>) {
        let request_uris = Arc::new(std::sync::Mutex::new(Vec::new()));
        let connector = SharedHttpConnector::new(RecordingHttpConnector {
            request_uris: Arc::clone(&request_uris),
        });
        let http_client = http_client_fn(move |_settings, _components| connector.clone());
        let client = s3_client_for_test(443, Some(http_client));
        (
            TargetClient {
                source_bucket: "bucket".to_owned(),
                capabilities: TargetCapabilities::without_default_retention(),
                upload_slots: None,
                endpoint: "https://localhost:443".to_string(),
                credentials: None,
                bucket: "target-bucket".to_string(),
                storage_class: String::new(),
                disable_proxy: false,
                arn: "arn:rustfs:replication:us-east-1:target:bucket".to_string(),
                reset_id: String::new(),
                site_peer_deployment_id: String::new(),
                replica_repair_endpoint: None,
                secure: true,
                health_check_duration: Duration::from_secs(5),
                replicate_sync: false,
                client: Arc::new(client),
                timeouts: TargetRequestTimeouts::default(),
            },
            request_uris,
        )
    }

    #[test]
    fn remote_target_sdk_credentials_preserve_temporary_credential_fields() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000);
        let expiration = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000);
        let credentials = Credentials {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            session_token: Some("temporary-session-token".to_string()),
            expiration: Some(jiff::Timestamp::try_from(expiration).expect("test expiration should convert")),
        };

        let sdk_credentials = remote_sdk_credentials(&remote_credentials(&credentials, "account"), now)
            .expect("unexpired temporary credentials should build");

        assert_eq!(sdk_credentials.session_token(), Some("temporary-session-token"));
        assert_eq!(sdk_credentials.expiry(), Some(expiration));
        assert_eq!(sdk_credentials.account_id().map(|id| id.as_str()), Some("account"));
    }

    #[test]
    fn remote_target_sdk_credentials_normalize_go_zero_expiration() {
        let credentials = Credentials {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            session_token: None,
            expiration: Some("0001-01-01T00:00:00Z".parse().expect("Go zero time should parse")),
        };

        let sdk_credentials = remote_sdk_credentials(&remote_credentials(&credentials, ""), SystemTime::now())
            .expect("Go zero expiration should remain compatible with static credentials");

        assert!(sdk_credentials.session_token().is_none());
        assert!(sdk_credentials.expiry().is_none());
    }

    #[test]
    fn remote_target_sdk_credentials_reject_invalid_expiration_boundaries() {
        let expiration = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000);
        let mut credentials = Credentials {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            session_token: None,
            expiration: Some(jiff::Timestamp::try_from(expiration).expect("test expiration should convert")),
        };

        assert_eq!(
            remote_sdk_credentials(&remote_credentials(&credentials, ""), SystemTime::UNIX_EPOCH + Duration::from_secs(1_000))
                .expect_err("expiration without a session token must fail"),
            "remote target credential expiration requires a session token"
        );

        credentials.session_token = Some("temporary-session-token".to_string());
        assert_eq!(
            remote_sdk_credentials(&remote_credentials(&credentials, ""), expiration)
                .expect_err("credentials expire at the exact expiration boundary"),
            EXPIRED_REMOTE_TARGET_CREDENTIALS
        );
    }

    #[test]
    fn remote_target_credentials_provider_fails_closed_after_expiration() {
        let expiration = SystemTime::UNIX_EPOCH + Duration::from_secs(2_000);
        let provider = RemoteTargetCredentialsProvider {
            credentials: SdkCredentials::new(
                "access",
                "secret",
                Some("temporary-session-token".to_string()),
                Some(expiration),
                "test",
            ),
        };

        let before_expiration = expiration - Duration::from_nanos(100);
        assert!(before_expiration < expiration);
        assert!(provider.resolve_at(before_expiration).is_ok());
        let err = provider
            .resolve_at(expiration)
            .expect_err("expired credentials must not be returned");
        assert_eq!(err.source().map(ToString::to_string).as_deref(), Some(EXPIRED_REMOTE_TARGET_CREDENTIALS));
        assert!(!format!("{provider:?}").contains("temporary-session-token"));
        assert!(!format!("{provider:?}").contains("secret"));
    }

    #[test]
    fn target_client_detects_expiration_for_cache_refresh() {
        let expiration: jiff::Timestamp = "2099-01-01T00:00:00Z".parse().expect("expiration should parse");
        let (mut client, _) = recording_target_client();
        client.credentials = Some(Credentials {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            session_token: Some("temporary-session-token".to_string()),
            expiration: Some(expiration),
        });

        assert!(!client.credentials_expired_at("2098-12-31T23:59:59Z".parse().expect("pre-expiration timestamp should parse")));
        assert!(client.credentials_expired_at(expiration));

        client.credentials.as_mut().expect("credentials should exist").expiration =
            Some("0001-01-01T00:00:00Z".parse().expect("Go zero time should parse"));
        assert!(!client.credentials_expired_at(jiff::Timestamp::now()));
    }

    #[tokio::test]
    async fn temporary_credentials_add_security_token_to_sigv4_requests() {
        let signed_requests = Arc::new(std::sync::Mutex::new(Vec::new()));
        let connector = SharedHttpConnector::new(RecordingAuthConnector {
            signed_requests: Arc::clone(&signed_requests),
        });
        let http_client = http_client_fn(move |_settings, _components| connector.clone());
        let credentials = Credentials {
            access_key: "access".to_string(),
            secret_key: "secret".to_string(),
            session_token: Some("temporary-session-token".to_string()),
            expiration: Some("2099-01-01T00:00:00Z".parse().expect("future expiration should parse")),
        };
        let sdk_credentials = remote_sdk_credentials(&remote_credentials(&credentials, ""), SystemTime::now())
            .expect("unexpired temporary credentials should build");
        let client = S3Client::from_conf(
            S3Config::builder()
                .endpoint_url("https://target.example")
                .credentials_provider(SharedCredentialsProvider::new(RemoteTargetCredentialsProvider {
                    credentials: sdk_credentials,
                }))
                .region(SdkRegion::new("us-east-1"))
                .http_client(http_client)
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .build(),
        );

        client
            .head_bucket()
            .bucket("target-bucket")
            .send()
            .await
            .expect("recording connector should accept the signed request");

        assert_eq!(
            signed_requests
                .lock()
                .expect("recorded auth request lock should not be poisoned")
                .as_slice(),
            &[(true, true)],
            "SigV4 request must include both authorization and the session-token header"
        );
    }

    fn spawn_https_server(cert: &rcgen::CertifiedKey<rcgen::KeyPair>, requests: usize) -> (u16, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("test TLS listener should bind");
        let port = listener
            .local_addr()
            .expect("test TLS listener should have an address")
            .port();
        let server_config = rustfs_tls_runtime::server_config_builder()
            .expect("test TLS server provider")
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.cert.der().clone()],
                rustls_pki_types::PrivateKeyDer::try_from(cert.signing_key.serialize_der())
                    .expect("test TLS private key should convert"),
            )
            .expect("test TLS server config should build");

        let handle = std::thread::spawn(move || {
            let server_config = Arc::new(server_config);
            for _ in 0..requests {
                let (stream, _) = listener.accept().expect("test TLS client should connect");
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .expect("test TLS read timeout should configure");
                stream
                    .set_write_timeout(Some(Duration::from_secs(10)))
                    .expect("test TLS write timeout should configure");
                let connection = rustls::ServerConnection::new(server_config.clone()).expect("test TLS connection should build");
                let mut stream = rustls::StreamOwned::new(connection, stream);
                let mut request = [0_u8; 8192];
                if stream.read(&mut request).is_err() {
                    continue;
                }
                stream
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .expect("test TLS response should be written");
                stream.flush().expect("test TLS response should flush");
            }
        });

        (port, handle)
    }

    fn spawn_http_status_server(status: u16) -> (u16, std::sync::mpsc::Sender<()>, std::thread::JoinHandle<usize>) {
        use std::io::{ErrorKind, Read, Write};

        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("test HTTP listener should bind");
        listener
            .set_nonblocking(true)
            .expect("test HTTP listener should be nonblocking");
        let port = listener
            .local_addr()
            .expect("test HTTP listener should have an address")
            .port();
        let (stop, stopped) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let mut requests = 0;
            loop {
                match stopped.try_recv() {
                    Ok(()) | Err(std::sync::mpsc::TryRecvError::Disconnected) => break,
                    Err(std::sync::mpsc::TryRecvError::Empty) => {}
                }
                let (mut stream, _) = match listener.accept() {
                    Ok(connection) => connection,
                    Err(err) if err.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(err) => panic!("test HTTP listener failed: {err}"),
                };
                stream.set_nonblocking(false).expect("test HTTP stream should be blocking");
                stream
                    .set_read_timeout(Some(Duration::from_secs(3)))
                    .expect("test HTTP read timeout should configure");
                let mut request = [0_u8; 8192];
                let bytes_read = stream.read(&mut request).expect("test HTTP request should be read");
                assert!(bytes_read > 0, "test HTTP request should not be empty");
                requests += 1;
                write!(stream, "HTTP/1.1 {status} Test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                    .expect("test HTTP response should be written");
            }
            requests
        });
        (port, stop, handle)
    }

    fn spawn_delayed_http_server() -> (
        u16,
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
        std::thread::JoinHandle<()>,
    ) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind(("127.0.0.1", 0)).expect("test HTTP listener should bind");
        let port = listener
            .local_addr()
            .expect("test HTTP listener should have an address")
            .port();
        let (accepted_tx, accepted_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("test HTTP client should connect");
            let mut request = [0_u8; 8192];
            let bytes_read = stream.read(&mut request).expect("test HTTP request should be read");
            assert!(bytes_read > 0, "test HTTP request should not be empty");
            accepted_tx.send(()).expect("test should wait for request");
            release_rx.recv().expect("test should release response");
            stream
                .write_all(b"HTTP/1.1 500 Test\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .expect("test HTTP response should be written");
        });
        (port, accepted_rx, release_tx, handle)
    }

    fn s3_client_for_test(port: u16, http_client: Option<SharedHttpClient>) -> S3Client {
        s3_client_for_endpoint_test(format!("https://localhost:{port}"), http_client)
    }

    fn s3_client_for_endpoint_test(endpoint: String, http_client: Option<SharedHttpClient>) -> S3Client {
        s3_client_for_endpoint_test_with_checksums(endpoint, http_client, replication_request_checksum_calculation())
    }

    fn s3_client_for_endpoint_test_with_checksums(
        endpoint: String,
        http_client: Option<SharedHttpClient>,
        checksums: RequestChecksumCalculation,
    ) -> S3Client {
        let credentials = SdkCredentials::builder()
            .access_key_id("test-access")
            .secret_access_key("test-secret")
            .provider_name("bucket_target_tls_test")
            .build();
        let mut config = S3Config::builder()
            .endpoint_url(endpoint)
            .credentials_provider(SharedCredentialsProvider::new(credentials))
            .region(SdkRegion::new("us-east-1"))
            .force_path_style(true)
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            // Mirror the production remote-target builder so recorded requests
            // exercise the same checksum/framing behavior (#6853).
            .request_checksum_calculation(checksums);
        if let Some(http_client) = http_client {
            config = config.http_client(http_client);
        }

        S3Client::from_conf(config.build())
    }

    fn target_client_for_test(arn: &str, endpoint: String, client: S3Client) -> Arc<TargetClient> {
        Arc::new(TargetClient {
            source_bucket: "bucket".to_owned(),
            capabilities: TargetCapabilities::without_default_retention(),
            upload_slots: None,
            endpoint,
            credentials: None,
            bucket: "target-bucket".to_string(),
            storage_class: String::new(),
            disable_proxy: false,
            arn: arn.to_string(),
            reset_id: String::new(),
            site_peer_deployment_id: String::new(),
            replica_repair_endpoint: None,
            secure: true,
            health_check_duration: Duration::from_secs(5),
            replicate_sync: false,
            client: Arc::new(client),
            timeouts: TargetRequestTimeouts::default(),
        })
    }

    #[test]
    fn replication_target_versioning_enabled_requires_enabled_status() {
        let enabled = BucketVersioningStatus::Enabled;
        let suspended = BucketVersioningStatus::Suspended;

        assert!(replication_target_versioning_enabled(Some(&enabled)));
        assert!(!replication_target_versioning_enabled(Some(&suspended)));
        assert!(!replication_target_versioning_enabled(None));
    }

    #[test]
    fn remote_endpoint_spec_defaults_only_an_empty_target_region() {
        for (json, expected) in [
            ("{}", "us-east-1"),
            (r#"{"region":""}"#, "us-east-1"),
            (r#"{"region":"eu-west-1"}"#, "eu-west-1"),
            (r#"{"region":" "}"#, " "),
        ] {
            let target: BucketTarget = serde_json::from_str(json).expect("valid bucket target");
            assert_eq!(RemoteS3EndpointSpec::from(&target).region, expected, "{json}");
        }
    }

    // A target persisted before endpoints were normalized may carry a scheme
    // that disagrees with `secure`; the client must dial the scheme that
    // `BucketTarget::url()` and the site-replication derivation report.
    #[test]
    fn endpoint_spec_takes_the_scheme_from_an_explicit_endpoint_prefix() {
        for (endpoint, secure, expected) in [
            ("http://remote.example.com:9000", true, "http://remote.example.com:9000"),
            ("HTTP://remote.example.com:9000", true, "http://remote.example.com:9000"),
            ("https://remote.example.com:9000", false, "https://remote.example.com:9000"),
            ("remote.example.com:9000", true, "https://remote.example.com:9000"),
            ("remote.example.com:9000", false, "http://remote.example.com:9000"),
        ] {
            let target = BucketTarget {
                endpoint: endpoint.to_string(),
                secure,
                ..Default::default()
            };
            let spec = RemoteS3EndpointSpec::from(&target);
            assert_eq!(spec.endpoint_url(), expected, "{endpoint} secure={secure}");
            assert_eq!(spec.secure, expected.starts_with("https://"), "{endpoint} secure={secure}");
            assert_eq!(
                target.url().expect("an origin endpoint should parse").scheme(),
                if spec.secure { "https" } else { "http" },
                "{endpoint} secure={secure}"
            );
        }
    }

    #[test]
    fn remote_endpoint_spec_from_target_keeps_legacy_path_style_and_trust_semantics() {
        for (path, expected) in [
            ("dns", PathStyle::VirtualHost),
            ("OFF", PathStyle::VirtualHost),
            ("false", PathStyle::VirtualHost),
            ("path", PathStyle::Path),
            ("on", PathStyle::Path),
            ("true", PathStyle::Path),
            (" auto ", PathStyle::Auto),
            ("", PathStyle::Auto),
            ("something-else", PathStyle::Path),
        ] {
            assert_eq!(target_path_style(path), expected, "path={path:?}");
        }

        let spec = RemoteS3EndpointSpec::from(&BucketTarget {
            endpoint: "192.168.1.10:9000".to_string(),
            secure: true,
            region: "us-east-1".to_string(),
            ca_cert_pem: "   ".to_string(),
            reset_id: "reset-1".to_string(),
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                session_token: Some("  ".to_string()),
                expiration: Some("0001-01-01T00:00:00Z".parse().expect("Go zero time should parse")),
            }),
            ..Default::default()
        });
        assert_eq!(spec.endpoint_url(), "https://192.168.1.10:9000");
        assert!(spec.ca_cert_pem.is_none(), "whitespace-only CA PEM means unset");
        assert!(spec.connect_timeout.is_none() && spec.read_timeout.is_none());
        assert_eq!(spec.user_agent_suffix, "");
        assert_eq!(
            spec.retry,
            RemoteS3RetryPolicy::Standard { max_attempts: 3 },
            "replication targets keep the SDK's historical three attempts"
        );
        let credentials = spec.credentials.expect("credentials carry over");
        assert_eq!(credentials.account_id, "reset-1");
        assert!(credentials.session_token.is_none(), "blank session token is absent");
        assert!(credentials.expiration.is_none(), "Go zero expiration is absent");
    }

    fn parse_url(raw: &str) -> Url {
        Url::parse(raw).expect("test URL should parse")
    }

    #[test]
    fn replication_endpoint_always_allows_public_and_private() {
        // Public hosts and private-network targets are allowed regardless of the
        // loopback opt-in — replication commonly runs across trusted private infra.
        for allow_loopback in [false, true] {
            assert!(validate_remote_endpoint_inner(&parse_url("https://s3.example.com"), allow_loopback).is_ok());
            assert!(validate_remote_endpoint_inner(&parse_url("http://10.0.0.5:9000"), allow_loopback).is_ok());
            assert!(validate_remote_endpoint_inner(&parse_url("http://192.168.1.20"), allow_loopback).is_ok());
        }
    }

    #[test]
    fn replication_endpoint_rejects_loopback_without_opt_in() {
        // Default (production) behaviour: loopback IP and localhost host both rejected.
        let err = validate_remote_endpoint_inner(&parse_url("http://127.0.0.1:9000"), false)
            .expect_err("loopback IP must be rejected by default");
        assert!(matches!(
            err,
            OutboundUrlError::ForbiddenHost {
                reason: "loopback address",
                ..
            }
        ));
        let err = validate_remote_endpoint_inner(&parse_url("http://localhost:9000"), false)
            .expect_err("localhost must be rejected by default");
        assert!(matches!(
            err,
            OutboundUrlError::ForbiddenHost {
                reason: "loopback host",
                ..
            }
        ));
    }

    #[test]
    fn replication_endpoint_allows_loopback_with_opt_in() {
        // e2e harness / single-host multi-instance: opt-in re-enables loopback in
        // both IP (127.0.0.1, ::1) and hostname (localhost) forms.
        assert!(validate_remote_endpoint_inner(&parse_url("http://127.0.0.1:9000"), true).is_ok());
        assert!(validate_remote_endpoint_inner(&parse_url("http://[::1]:9000"), true).is_ok());
        assert!(validate_remote_endpoint_inner(&parse_url("http://localhost:9000"), true).is_ok());
    }

    #[test]
    fn replication_endpoint_opt_in_does_not_open_other_ssrf_targets() {
        // The loopback opt-in must not widen into link-local / metadata endpoints.
        let err = validate_remote_endpoint_inner(&parse_url("http://169.254.169.254/latest/meta-data"), true)
            .expect_err("metadata endpoint must stay rejected even with loopback opt-in");
        assert!(matches!(
            err,
            OutboundUrlError::ForbiddenHost {
                reason: "metadata endpoint",
                ..
            }
        ));
        let err = validate_remote_endpoint_inner(&parse_url("http://[fe80::1]:9000"), true)
            .expect_err("link-local must stay rejected even with loopback opt-in");
        assert!(matches!(
            err,
            OutboundUrlError::ForbiddenHost {
                reason: "link-local address",
                ..
            }
        ));
    }

    #[test]
    fn remote_target_connection_error_display_redacts_access_key() {
        let err = BucketTargetError::RemoteTargetConnectionErr {
            bucket: "target".to_string(),
            access_key: "sensitive-access-key".to_string(),
            error: "connection refused".to_string(),
        };
        let message = err.to_string();

        assert!(message.contains(REDACTED_CREDENTIAL));
        assert!(!message.contains("sensitive-access-key"));
        assert!(message.contains("connection refused"));
    }

    #[test]
    fn same_replication_service_ignores_resync_and_bandwidth_edits() {
        let base = BucketTarget {
            endpoint: "target.example:9000".to_string(),
            target_bucket: "replica".to_string(),
            secure: true,
            path: "on".to_string(),
            arn: "arn:rustfs:replication:us-east-1:bucket:same".to_string(),
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let resync_edit = BucketTarget {
            reset_id: "reset-1".to_string(),
            bandwidth_limit: 1024,
            ..base.clone()
        };
        assert!(same_replication_service(&resync_edit, &base));
        for moved in [
            BucketTarget {
                endpoint: "other.example:9000".to_string(),
                ..base.clone()
            },
            BucketTarget {
                target_bucket: "other".to_string(),
                ..base.clone()
            },
            BucketTarget {
                secure: false,
                ..base.clone()
            },
            BucketTarget {
                credentials: Some(Credentials {
                    access_key: "rotated".to_string(),
                    ..Default::default()
                }),
                ..base.clone()
            },
        ] {
            assert!(!same_replication_service(&moved, &base));
        }
    }

    fn cache_fixture(arn: &str, identity: &str) -> BucketTarget {
        BucketTarget {
            // The owner comes from the metadata lookup, even on older or inconsistent records.
            source_bucket: "payload-bucket".to_owned(),
            arn: arn.to_owned(),
            endpoint: "replica.invalid:9000".to_owned(),
            target_bucket: "destination".to_owned(),
            region: "us-east-1".to_owned(),
            credentials: Some(Credentials {
                access_key: identity.to_owned(),
                secret_key: "fixture".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn cached_client_lookup_requires_source_bucket_and_arn() {
        let sys = BucketTargetSys::default();
        let arn = "arn:fixture";
        let snapshot = BucketTargets {
            targets: vec![cache_fixture(arn, "first")],
        };
        sys.update_all_targets("source", Some(&snapshot)).await;
        let client = sys.get_remote_target_client("source", arn).await.expect("normal cache hit");
        let direct = sys
            .get_remote_target_client_by_arn("source", arn)
            .await
            .expect("normal direct lookup");
        assert!(Arc::ptr_eq(&client, &direct));
        assert_eq!(client.credentials.as_ref().expect("fixture credentials").access_key, "first");
        assert!(sys.get_remote_target_client_by_arn("source", "other-arn").await.is_none());
        assert!(sys.get_remote_target_client_by_arn("payload-bucket", arn).await.is_none());
        // Hold the absent bucket's reload claim to exercise the miss without a metadata backend.
        let lock = sys.target_update_mutex("payload-bucket").await;
        let _guard = lock.lock().await;
        assert!(sys.get_remote_target_client("payload-bucket", arn).await.is_none());
    }

    #[tokio::test]
    async fn shared_arn_reload_and_removal_preserve_other_source_client_and_state() {
        let sys = BucketTargetSys::default();
        let arn = "arn:shared";
        let first = BucketTargets {
            targets: vec![cache_fixture(arn, "first")],
        };
        let second = BucketTargets {
            targets: vec![cache_fixture(arn, "second")],
        };
        sys.update_all_targets("a", Some(&first)).await;
        sys.update_all_targets("b", Some(&second)).await;
        let a = sys.get_remote_target_client("a", arn).await.expect("a's client");
        let b = sys.get_remote_target_client("b", arn).await.expect("b's client");
        assert_eq!(a.credentials.as_ref().expect("a's identity").access_key, "first");
        assert_eq!(b.credentials.as_ref().expect("b's identity").access_key, "second");
        a.record_version_identity_capability(VersionIdentityCapability::MintsOwn);
        a.record_put_version_id_query_rejected();
        a.record_ssec_passthrough_capability(SsecPassthroughCapability::Supported);
        sys.mark_target_offline(&a).await;
        sys.mark_refresh_in_progress("a", arn).await;
        assert!(!sys.is_reloading_target("b", arn).await);
        assert!(!sys.is_target_offline(&b).await);
        assert_eq!(b.ssec_passthrough_capability(), (SsecPassthroughCapability::Unknown, false));
        assert_eq!(b.version_identity_capability(), VersionIdentityCapability::Unknown);
        assert!(!b.put_version_id_query_rejected());

        sys.update_all_targets("a", Some(&first)).await;
        let rebuilt = sys.get_remote_target_client_by_arn("a", arn).await.expect("rebuilt client");
        assert!(!Arc::ptr_eq(&a, &rebuilt));
        assert!(rebuilt.put_version_id_query_rejected());
        assert_eq!(rebuilt.version_identity_capability(), VersionIdentityCapability::MintsOwn);
        a.record_ssec_passthrough_capability(SsecPassthroughCapability::Supported);
        assert_eq!(rebuilt.ssec_passthrough_capability(), (SsecPassthroughCapability::Unknown, false));
        sys.delete("a").await;
        assert!(sys.get_remote_target_client_by_arn("a", arn).await.is_none());
        let survivor = sys.get_remote_target_client("b", arn).await.expect("b survives a's removal");
        assert!(Arc::ptr_eq(&b, &survivor));
        assert!(!sys.is_target_offline(&survivor).await);
    }

    #[tokio::test]
    async fn failed_client_reload_and_empty_snapshot_only_clear_the_owning_bucket() {
        let sys = BucketTargetSys::default();
        let arn = "arn:shared";
        let mut meta = BucketMetadata::new("a");
        meta.bucket_target_config = Some(BucketTargets {
            targets: vec![cache_fixture(arn, "first")],
        });
        sys.set("a", &meta).await;
        let second = BucketTargets {
            targets: vec![cache_fixture(arn, "second")],
        };
        sys.update_all_targets("b", Some(&second)).await;
        let b = sys
            .get_remote_target_client_by_arn("b", arn)
            .await
            .expect("b's initial client");
        let mut invalid = cache_fixture(arn, "first");
        invalid.credentials = None;
        meta.bucket_target_config = Some(BucketTargets { targets: vec![invalid] });
        sys.set("a", &meta).await;
        assert!(sys.get_remote_target_client("a", arn).await.is_none());
        assert!(Arc::ptr_eq(&b, &sys.get_remote_target_client("b", arn).await.expect("b's cached client")));
        meta.bucket_target_config = None;
        sys.set("a", &meta).await;
        assert!(!sys.arn_remotes_map.read().await.contains_key("a"));
        assert!(Arc::ptr_eq(
            &b,
            &sys.get_remote_target_client_by_arn("b", arn)
                .await
                .expect("b remains published")
        ));
    }

    #[tokio::test]
    async fn ambiguous_arn_within_one_snapshot_has_no_replication_client() {
        let sys = BucketTargetSys::default();
        let arn = "arn:ambiguous";
        let snapshot = BucketTargets {
            targets: vec![cache_fixture(arn, "first"), cache_fixture(arn, "second")],
        };
        sys.update_all_targets("source", Some(&snapshot)).await;
        assert!(sys.get_remote_bucket_target_by_arn("source", arn).await.is_none());
        assert!(sys.get_remote_target_client_by_arn("source", arn).await.is_none());
        assert!(sys.get_remote_target_client("source", arn).await.is_none());
    }

    #[tokio::test]
    async fn update_all_targets_forgets_put_version_id_rejection_when_endpoint_changes() {
        // Editing a target's ARN to point at a different endpoint must not
        // carry over a stale "this remote rejects versionId" verdict from the
        // service it used to point at (rustfs review follow-up on the
        // versionId-on-PUT fix): otherwise a peer that legitimately needs the
        // query silently loses version-id fidelity until the process restarts.
        let sys = BucketTargetSys::default();
        let arn = "arn:rustfs:replication:us-east-1:bucket:versionid";
        let target = |endpoint: &str| BucketTarget {
            arn: arn.to_string(),
            endpoint: endpoint.to_string(),
            target_bucket: "target-bucket".to_string(),
            region: "us-east-1".to_string(),
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                session_token: None,
                expiration: None,
            }),
            ..Default::default()
        };

        sys.update_all_targets(
            "bucket",
            Some(&BucketTargets {
                targets: vec![target("aws-s3.example:9000")],
            }),
        )
        .await;
        let client = sys
            .get_remote_target_client_by_arn("bucket", arn)
            .await
            .expect("published client");
        client.record_put_version_id_query_rejected();
        assert!(client.put_version_id_query_rejected());

        // Same ARN, different endpoint: the update path (not `delete`) is the
        // only thing that runs here, so the reset must come from
        // `update_all_targets_locked` itself.
        sys.update_all_targets(
            "bucket",
            Some(&BucketTargets {
                targets: vec![target("minio-peer.example:9000")],
            }),
        )
        .await;

        assert!(
            !sys.get_remote_target_client_by_arn("bucket", arn)
                .await
                .expect("replacement client")
                .put_version_id_query_rejected(),
            "editing the target to a different endpoint must forget the stale rejection verdict"
        );
    }

    #[test]
    fn resolve_put_api_version_id_omits_query_once_rejected() {
        let version_id = Uuid::new_v4().to_string();
        assert_eq!(resolve_put_api_version_id(&version_id, false), Some(version_id.as_str()));
        assert_eq!(resolve_put_api_version_id(&version_id, true), None);
    }

    #[test]
    fn is_put_version_id_query_rejected_matches_aws_invalid_argument() {
        assert!(is_put_version_id_query_rejected(
            Some("InvalidArgument"),
            Some("This operation does not accept a version-id.")
        ));
        assert!(!is_put_version_id_query_rejected(Some("AccessDenied"), Some("access denied")));
        assert!(!is_put_version_id_query_rejected(Some("InvalidArgument"), Some("bucket name is invalid")));
        assert!(!is_put_version_id_query_rejected(None, None));
    }

    #[tokio::test]
    async fn target_last_online_requires_same_bucket_arn_and_origin() {
        let sys = BucketTargetSys::default();
        let origin = Url::parse("https://remote.example:9443").unwrap();
        let now = OffsetDateTime::now_utc();
        let health = EpHealth {
            endpoint: endpoint_health_key(&origin),
            scheme: origin.scheme().to_string(),
            last_online: Some(now),
            ..EpHealth::default()
        };
        sys.target_h_mutex
            .write()
            .await
            .entry("one".into())
            .or_default()
            .insert("arn:one".into(), health);
        assert_eq!(sys.target_last_online("one", "arn:one", &origin).await, Some(now));
        assert_eq!(sys.target_last_online("other", "arn:one", &origin).await, None);
        assert_eq!(sys.target_last_online("one", "arn:other", &origin).await, None);
        for changed in [
            "http://remote.example:9443",
            "https://remote.example:9444",
            "https://other.example:9443",
        ] {
            assert_eq!(sys.target_last_online("one", "arn:one", &Url::parse(changed).unwrap()).await, None);
        }
    }

    #[test]
    fn endpoint_health_key_preserves_explicit_port() {
        let url = Url::parse("https://remote.example:9443").expect("url should parse");

        assert_eq!(endpoint_health_key(&url), "remote.example:9443");
    }

    #[test]
    fn update_endpoint_health_counts_offline_transitions() {
        let mut health = EpHealth::default();
        let now = OffsetDateTime::now_utc();

        update_endpoint_health(&mut health, false, Duration::from_millis(25), now);
        update_endpoint_health(&mut health, false, Duration::from_millis(25), now);
        update_endpoint_health(&mut health, true, Duration::from_millis(10), now);
        update_endpoint_health(&mut health, false, Duration::from_millis(25), now);

        assert_eq!(health.offline_count, 2);
        assert_eq!(health.offline_duration, Duration::from_millis(75));
        assert_eq!(health.last_online, Some(now));
    }

    /// N2 TTL contract, both flip directions: a recorded verdict is fresh
    /// until [`SSEC_PASSTHROUGH_CAPABILITY_TTL`], then reads as expired; a
    /// re-audit that records the OPPOSITE verdict replaces it as fresh. The
    /// worker gate maps expired verdicts to ProceedWithAudit (pinned in
    /// `replication_target_boundary`), so together this proves an Unsupported
    /// target recovers to Supported through the audit once its verdict ages
    /// out — and a stale Supported one is re-proven rather than trusted.
    #[test]
    fn ssec_passthrough_capability_ttl_expires_and_reaudit_flips_verdict() {
        let (client, _) = header_recording_target_client(Vec::new());
        let expired_age = SSEC_PASSTHROUGH_CAPABILITY_TTL + Duration::from_secs(1);

        assert_eq!(
            client.ssec_passthrough_capability(),
            (SsecPassthroughCapability::Unknown, false),
            "an unrecorded target must read Unknown and never expired"
        );

        client.record_ssec_passthrough_capability(SsecPassthroughCapability::Unsupported);
        assert_eq!(client.ssec_passthrough_capability(), (SsecPassthroughCapability::Unsupported, false));

        client
            .capabilities
            .ssec_passthrough
            .write()
            .expect("capabilities lock")
            .as_mut()
            .expect("recorded verdict")
            .recorded_at -= expired_age;
        assert_eq!(
            client.ssec_passthrough_capability(),
            (SsecPassthroughCapability::Unsupported, true),
            "an aged-out Unsupported verdict must read expired so the gate re-audits"
        );

        // The re-audit against an upgraded target records Supported afresh.
        client.record_ssec_passthrough_capability(SsecPassthroughCapability::Supported);
        assert_eq!(
            client.ssec_passthrough_capability(),
            (SsecPassthroughCapability::Supported, false),
            "a fresh Supported verdict replaces the expired Unsupported one"
        );

        // And the fail-open twin: Supported also ages out.
        client
            .capabilities
            .ssec_passthrough
            .write()
            .expect("capabilities lock")
            .as_mut()
            .expect("recorded verdict")
            .recorded_at -= expired_age;
        assert_eq!(
            client.ssec_passthrough_capability(),
            (SsecPassthroughCapability::Supported, true),
            "an aged-out Supported verdict must read expired so the gate re-proves it"
        );
    }

    #[tokio::test]
    async fn list_targets_applies_health_stats_by_arn_and_preserves_endpoint_port() {
        let sys = BucketTargetSys::default();
        let arn = "arn:rustfs:replication:us-east-1:bucket:id";
        let endpoint = "https://remote.example:9443".to_string();
        let client = target_client_for_test(
            arn,
            endpoint.clone(),
            S3Client::from_conf(
                S3Config::builder()
                    .endpoint_url(endpoint)
                    .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                    .build(),
            ),
        );
        sys.register_test_client(&client).await;
        sys.init_target_health(&client).await;
        sys.mark_target_offline(&client).await;

        sys.targets_map.write().await.insert(
            "bucket".to_string(),
            vec![BucketTarget {
                endpoint: "remote.example:9443".to_string(),
                arn: arn.to_string(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            }],
        );

        let targets = sys.list_targets("", "").await.expect("listing every bucket's targets");

        assert_eq!(targets.len(), 1);
        assert!(!targets[0].online);
        assert_eq!(targets[0].offline_count, 1);
        assert_eq!(sys.target_health_stats().await["bucket"][arn].endpoint, "remote.example:9443");
    }

    #[tokio::test]
    async fn target_health_is_isolated_by_arn_for_shared_endpoint() {
        let sys = BucketTargetSys::default();
        let endpoint = "https://shared.example:9443".to_string();
        let config = || {
            S3Config::builder()
                .endpoint_url(endpoint.clone())
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .build()
        };
        let first = target_client_for_test("arn:first", endpoint.clone(), S3Client::from_conf(config()));
        let second = target_client_for_test("arn:second", endpoint.clone(), S3Client::from_conf(config()));

        sys.register_test_client(&first).await;
        sys.register_test_client(&second).await;
        sys.init_target_health(&first).await;
        sys.init_target_health(&second).await;
        sys.mark_target_offline(&first).await;

        assert!(sys.is_target_offline(&first).await);
        assert!(!sys.is_target_offline(&second).await);
    }

    #[tokio::test]
    async fn stale_client_cannot_change_replacement_health_for_same_arn() {
        let sys = BucketTargetSys::default();
        let arn = "arn:replacement";
        let config = |endpoint: &str| {
            S3Config::builder()
                .endpoint_url(endpoint)
                .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                .build()
        };
        let stale = target_client_for_test(
            arn,
            "https://stale.example:9443".to_string(),
            S3Client::from_conf(config("https://stale.example:9443")),
        );
        let current = target_client_for_test(
            arn,
            "https://current.example:9443".to_string(),
            S3Client::from_conf(config("https://current.example:9443")),
        );
        sys.register_test_client(&current).await;
        sys.init_target_health(&current).await;

        sys.mark_target_offline(&stale).await;

        assert!(sys.is_target_offline(&stale).await);
        assert!(!sys.is_target_offline(&current).await);
    }

    #[tokio::test]
    async fn delete_removes_target_health_by_arn() {
        let sys = BucketTargetSys::default();
        let arn = "arn:delete";
        let endpoint = "https://delete.example:9443".to_string();
        let client = target_client_for_test(
            arn,
            endpoint.clone(),
            S3Client::from_conf(
                S3Config::builder()
                    .endpoint_url(endpoint)
                    .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                    .build(),
            ),
        );
        sys.targets_map.write().await.insert(
            "bucket".to_string(),
            vec![BucketTarget {
                arn: arn.to_string(),
                ..Default::default()
            }],
        );
        sys.init_target_health(&client).await;

        sys.delete("bucket").await;

        assert!(!sys.target_health_stats().await.contains_key("bucket"));
    }

    #[test]
    fn build_remove_object_headers_includes_internal_version_id_for_replication_delete() {
        let version_id = Uuid::new_v4().to_string();
        let headers = build_remove_object_headers(
            Some(version_id.as_str()),
            &RemoveObjectOptions {
                force_delete: false,
                governance_bypass: false,
                replication_delete_marker: true,
                replication_mtime: None,
                replication_status: ReplicationStatusType::Replica,
                replication_request: true,
                replication_validity_check: false,
            },
        );

        assert_eq!(
            rustfs_utils::http::get_header(&headers, SUFFIX_SOURCE_VERSION_ID).as_deref(),
            Some(version_id.as_str()),
            "replication delete requests must preserve the version id in internal headers"
        );
    }

    #[test]
    fn build_remove_object_headers_omits_delete_marker_flag_for_marker_version_purge() {
        let version_id = Uuid::new_v4().to_string();
        let headers = build_remove_object_headers(
            Some(version_id.as_str()),
            &RemoveObjectOptions {
                force_delete: false,
                governance_bypass: false,
                replication_delete_marker: false,
                replication_mtime: None,
                replication_status: ReplicationStatusType::Replica,
                replication_request: true,
                replication_validity_check: false,
            },
        );

        assert!(
            rustfs_utils::http::get_header(&headers, SUFFIX_SOURCE_DELETEMARKER).is_none(),
            "delete-marker version purges must not masquerade as delete-marker creations"
        );
    }

    fn remove_opts(replication_request: bool, replication_delete_marker: bool) -> RemoveObjectOptions {
        RemoveObjectOptions {
            force_delete: false,
            governance_bypass: false,
            replication_delete_marker,
            replication_mtime: None,
            replication_status: ReplicationStatusType::Replica,
            replication_request,
            replication_validity_check: false,
        }
    }

    #[test]
    fn version_purge_sends_versionid_query_param_to_generic_target() {
        // A replication VERSION PURGE (delete_marker=false) must carry the S3
        // `?versionId=` query param so a generic S3 target removes that exact
        // version instead of silently creating a delete marker (backlog#799 B8).
        let vid = Uuid::new_v4().to_string();
        let got = resolve_delete_api_version_id(Some(vid.clone()), &remove_opts(true, false));
        assert_eq!(got.as_deref(), Some(vid.as_str()));
    }

    #[test]
    fn delete_marker_propagation_omits_versionid_query_param() {
        // Propagating a delete-marker CREATION (delete_marker=true): the target
        // must mint its own marker, so no `versionId` query param is sent.
        let vid = Uuid::new_v4().to_string();
        let got = resolve_delete_api_version_id(Some(vid), &remove_opts(true, true));
        assert_eq!(got, None);
    }

    #[test]
    fn non_replication_delete_passes_version_through() {
        let vid = Uuid::new_v4().to_string();
        let got = resolve_delete_api_version_id(Some(vid.clone()), &remove_opts(false, false));
        assert_eq!(got.as_deref(), Some(vid.as_str()));
    }

    #[test]
    fn delete_marker_purge_addresses_exact_version() {
        // Purging a specific delete-marker version on the target
        // (replication_delete_marker_purge_remove_options → delete_marker=false)
        // must target that version, not degenerate to a new marker.
        let vid = Uuid::new_v4().to_string();
        let got = resolve_delete_api_version_id(Some(vid.clone()), &remove_opts(true, false));
        assert_eq!(got.as_deref(), Some(vid.as_str()));
    }

    #[tokio::test]
    async fn remove_object_writes_null_purge_and_omits_marker_creation_version_queries() {
        let (client, request_uris) = recording_target_client();
        client
            .remove_object("target-bucket", "object", Some("null".to_string()), remove_opts(true, false))
            .await
            .expect("explicit null version purge should reach the target client");
        client
            .remove_object("target-bucket", "object", Some(Uuid::new_v4().to_string()), remove_opts(true, true))
            .await
            .expect("delete marker creation should reach the target client");

        let request_uris = request_uris.lock().expect("recorded request lock should not be poisoned");
        assert_eq!(request_uris.len(), 2);
        assert!(
            request_uris[0].contains("versionId=null"),
            "an explicit null purge must be emitted as a target versionId query: {}",
            request_uris[0]
        );
        assert!(
            !request_uris[1].contains("versionId="),
            "delete marker creation must omit the target versionId query: {}",
            request_uris[1]
        );
    }

    /// The worker's convergence HEAD addresses a source null version (nil
    /// UUID) as `versionId=null`, the spelling every S3 target understands,
    /// like the proxy and audit reads do.
    #[tokio::test]
    async fn head_object_addresses_nil_source_version_as_null() {
        let (client, request_uris) = recording_target_client();
        let versioned = Uuid::new_v4().to_string();
        // Only the request URI matters here; the canned empty response may or
        // may not parse as a HEAD result.
        let _ = client
            .head_object("target-bucket", "object", Some(Uuid::nil().to_string()))
            .await;
        let _ = client.head_object("target-bucket", "object", Some(versioned.clone())).await;

        let request_uris = request_uris.lock().expect("recorded request lock should not be poisoned");
        assert_eq!(request_uris.len(), 2);
        assert!(
            request_uris[0].contains("versionId=null") && !request_uris[0].contains(&Uuid::nil().to_string()),
            "a nil source version must be addressed as the null version: {}",
            request_uris[0]
        );
        assert!(
            request_uris[1].contains(&format!("versionId={versioned}")),
            "a concrete source version must pass through unchanged: {}",
            request_uris[1]
        );
    }

    #[derive(Clone, Debug)]
    struct TaggingHeadConnector {
        target_tagging: Option<&'static str>,
        tagging_directives: Arc<std::sync::Mutex<Vec<Option<String>>>>,
    }

    impl SmithyHttpConnector for TaggingHeadConnector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            self.tagging_directives
                .lock()
                .expect("recorded directive lock should not be poisoned")
                .push(request.headers().get(AMZ_TAGGING_DIRECTIVE_LOWER).map(str::to_string));
            let mut response = HttpResponse::new(
                aws_smithy_runtime_api::http::StatusCode::try_from(200_u16).expect("200 should be a valid response status"),
                SdkBody::empty(),
            );
            response.headers_mut().insert("x-amz-meta-owner", "team-a");
            if let Some(tagging) = self.target_tagging {
                response.headers_mut().insert(AMZ_OBJECT_TAGGING_LOWER, tagging);
            }
            HttpConnectorFuture::ready(Ok(response))
        }
    }

    #[tokio::test]
    async fn head_object_requests_and_reports_the_target_tag_set() {
        for target_tagging in [Some("env=prod&team=a"), None] {
            let tagging_directives = Arc::new(std::sync::Mutex::new(Vec::new()));
            let connector = SharedHttpConnector::new(TaggingHeadConnector {
                target_tagging,
                tagging_directives: Arc::clone(&tagging_directives),
            });
            let http_client = http_client_fn(move |_settings, _components| connector.clone());
            let (mut client, _) = recording_target_client();
            client.client = Arc::new(s3_client_for_test(443, Some(http_client)));

            let head = client
                .head_object("target-bucket", "object", None)
                .await
                .expect("canned HEAD should succeed");

            assert_eq!(
                *tagging_directives
                    .lock()
                    .expect("recorded directive lock should not be poisoned"),
                vec![Some("ACCESS".to_string())],
                "the replication HEAD must ask the target for its tag set"
            );
            let metadata = head.metadata.expect("user metadata should be parsed");
            assert_eq!(metadata.get("owner").map(String::as_str), Some("team-a"));
            // Absent means "tags unknown": the comparison then keeps treating a
            // tagged replica as different instead of trusting the count alone.
            assert_eq!(metadata.get(AMZ_OBJECT_TAGGING).map(String::as_str), target_tagging);
        }
    }

    #[tokio::test]
    async fn put_object_sends_source_version_id_query_to_target() {
        // MinIO reads the replicated version only from the `versionId` query
        // parameter (its receive path ignores the x-*-source-version-id
        // headers), so the query must carry the source version: a real UUID
        // as-is, the internal nil-UUID null-version representation as the
        // literal "null", and no query at all when the source object has no
        // version (P0-5 RustFS->MinIO version drift).
        let (client, request_uris) = recording_target_client();
        let version_id = Uuid::new_v4().to_string();
        let nil_version = Uuid::nil().to_string();
        for source_version in [version_id.as_str(), nil_version.as_str(), ""] {
            let mut opts = PutObjectOptions::default();
            opts.internal.source_version_id = source_version.to_string();
            opts.internal.replication_request = true;
            client
                .put_object("target-bucket", "object", 4, ByteStream::from_static(b"data"), &opts)
                .await
                .expect("recorded put_object should succeed");
        }

        let request_uris = request_uris.lock().expect("recorded request lock should not be poisoned");
        assert_eq!(request_uris.len(), 3);
        assert!(
            request_uris[0].contains(&format!("versionId={version_id}")),
            "replication put_object must carry the source version as a versionId query: {}",
            request_uris[0]
        );
        assert!(
            request_uris[1].contains("versionId=null"),
            "a nil-UUID (null) source version must be sent as the literal null: {}",
            request_uris[1]
        );
        assert!(
            !request_uris[2].contains("versionId="),
            "put_object without a source version must omit the versionId query: {}",
            request_uris[2]
        );
    }

    #[tokio::test]
    async fn create_multipart_upload_sends_source_version_id_query_to_target() {
        // The remote version of a multipart replication is decided at initiate
        // time: CreateMultipartUpload must carry the source version in the
        // `versionId` query (CompleteMultipartUpload does not read one).
        let (client, request_uris) = recording_target_client();
        let version_id = Uuid::new_v4().to_string();
        let nil_version = Uuid::nil().to_string();
        for source_version in [version_id.as_str(), nil_version.as_str()] {
            let mut opts = PutObjectOptions::default();
            opts.internal.source_version_id = source_version.to_string();
            opts.internal.replication_request = true;
            let _ = client.create_multipart_upload("target-bucket", "object", &opts).await;
        }

        let request_uris = request_uris.lock().expect("recorded request lock should not be poisoned");
        assert_eq!(request_uris.len(), 2);
        assert!(
            request_uris[0].contains(&format!("versionId={version_id}")),
            "replication create_multipart_upload must carry the source version as a versionId query: {}",
            request_uris[0]
        );
        assert!(
            request_uris[1].contains("versionId=null"),
            "a nil-UUID (null) source version must be sent as the literal null: {}",
            request_uris[1]
        );
    }

    #[test]
    fn put_object_headers_keep_source_version_id_for_legacy_receivers() {
        // Older RustFS receivers have no versionId query support and fall back
        // to the internal source-version-id headers (rolling-upgrade path);
        // the query addition must never remove them.
        let mut opts = PutObjectOptions::default();
        let version_id = Uuid::new_v4().to_string();
        opts.internal.source_version_id = version_id.clone();

        assert_eq!(
            rustfs_utils::http::get_header(&opts.header(), SUFFIX_SOURCE_VERSION_ID).as_deref(),
            Some(version_id.as_str()),
            "replication put requests must keep the internal source-version-id headers"
        );
    }

    #[test]
    fn put_object_headers_include_non_empty_source_etag_only() {
        let mut opts = PutObjectOptions::default();

        assert!(
            rustfs_utils::http::get_header(&opts.header(), SUFFIX_SOURCE_ETAG).is_none(),
            "empty source etag must not be sent to replication targets"
        );

        opts.internal.source_etag = "etag-1".to_string();

        assert_eq!(
            rustfs_utils::http::get_header(&opts.header(), SUFFIX_SOURCE_ETAG).as_deref(),
            Some("etag-1"),
            "replication targets need the source etag for idempotency checks"
        );
    }

    #[test]
    fn put_object_headers_carry_replication_timestamp_headers() {
        // MinIO receivers resolve concurrent tag/retention/legal-hold edits by
        // last-writer-wins on these headers (object-api-options.go parses them
        // as RFC3339); a replica without them loses every conflict resolution.
        let mut opts = PutObjectOptions::default();
        opts.internal.replication_request = true;
        let tagging = OffsetDateTime::from_unix_timestamp(1_700_000_001).expect("valid timestamp");
        let retention = OffsetDateTime::from_unix_timestamp(1_700_000_002).expect("valid timestamp");
        let legalhold = OffsetDateTime::from_unix_timestamp(1_700_000_003).expect("valid timestamp");
        opts.internal.tagging_timestamp = tagging;
        opts.internal.retention_timestamp = retention;
        opts.internal.legalhold_timestamp = legalhold;

        let header = opts.header();
        for (suffix, expected) in [
            ("source-replication-tagging-timestamp", tagging),
            ("source-replication-retention-timestamp", retention),
            ("source-replication-legalhold-timestamp", legalhold),
        ] {
            assert_eq!(
                rustfs_utils::http::get_header(&header, suffix).as_deref(),
                Some(expected.format(&Rfc3339).expect("RFC3339 timestamp").as_str()),
                "replication put requests must carry the {suffix} header"
            );
        }
    }

    #[test]
    fn put_object_headers_carry_user_tags_on_x_amz_tagging() {
        // rustfs/backlog#1953: tag edits replicate through the whole-object
        // transport, so the source tags must travel on x-amz-tagging.
        let mut opts = PutObjectOptions::default();
        opts.user_tags.insert("owner".to_string(), "site a".to_string());
        opts.user_tags.insert("env".to_string(), "prod".to_string());

        let header = opts.header();
        let tagging = header
            .get(AMZ_OBJECT_TAGGING_LOWER)
            .expect("user tags must be transported on x-amz-tagging")
            .to_str()
            .expect("tag header must be ASCII");
        // Deterministic key order; values are form-urlencoded.
        assert_eq!(tagging, "env=prod&owner=site+a");

        assert!(
            PutObjectOptions::default().header().get(AMZ_OBJECT_TAGGING_LOWER).is_none(),
            "a tagless source must not send an empty x-amz-tagging header"
        );
    }

    #[test]
    fn put_object_headers_send_expires_as_http_date() {
        // `Expires` is an HTTP-date on the wire. A RustFS target validates it
        // on PutObject and answers `InvalidArgument` to an RFC 3339 value, so
        // the object could never replicate; a MinIO target dropped the header.
        // Both whole-object PUT and CreateMultipartUpload send this header map.
        let opts = PutObjectOptions {
            expires: time::macros::datetime!(2037-10-21 07:28:00 UTC),
            ..Default::default()
        };
        assert_eq!(
            opts.header().get("Expires").and_then(|value| value.to_str().ok()),
            Some("Wed, 21 Oct 2037 07:28:00 GMT")
        );

        // The literal `GMT` zone is only true for a UTC clock reading.
        let opts = PutObjectOptions {
            expires: time::macros::datetime!(2037-10-21 15:28:00 +08:00),
            ..Default::default()
        };
        assert_eq!(
            opts.header().get("Expires").and_then(|value| value.to_str().ok()),
            Some("Wed, 21 Oct 2037 07:28:00 GMT")
        );

        assert!(
            PutObjectOptions::default().header().get("Expires").is_none(),
            "an object without Expires must not send the header"
        );
    }

    #[test]
    fn put_object_headers_omit_unset_replication_timestamps() {
        // UNIX_EPOCH means "never modified on the source"; sending it would
        // make the receiver treat an unset category as a fresh modification.
        let mut opts = PutObjectOptions::default();
        opts.internal.replication_request = true;
        opts.internal.tagging_timestamp = OffsetDateTime::UNIX_EPOCH;
        opts.internal.retention_timestamp = OffsetDateTime::UNIX_EPOCH;
        opts.internal.legalhold_timestamp = OffsetDateTime::UNIX_EPOCH;

        let header = opts.header();
        for suffix in [
            "source-replication-tagging-timestamp",
            "source-replication-retention-timestamp",
            "source-replication-legalhold-timestamp",
        ] {
            assert!(
                rustfs_utils::http::get_header(&header, suffix).is_none(),
                "unset {suffix} must not be sent to replication targets"
            );
        }
    }

    #[tokio::test]
    async fn upload_slots_are_shared_by_every_client_of_one_endpoint() {
        let target = |endpoint: &str, bucket: &str| BucketTarget {
            endpoint: endpoint.to_string(),
            secure: true,
            skip_tls_verify: true,
            target_bucket: bucket.to_string(),
            region: "us-east-1".to_string(),
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                session_token: None,
                expiration: None,
            }),
            ..Default::default()
        };
        let sys = BucketTargetSys::default();
        temp_env::async_with_vars([(ENV_REPLICATION_MAX_UPLOADS_PER_ENDPOINT, Some("2"))], async {
            let first = sys
                .get_remote_target_client_internal(&target("192.168.1.10:9000", "a"))
                .await
                .expect("first client");
            let second = sys
                .get_remote_target_client_internal(&target("192.168.1.10:9000", "b"))
                .await
                .expect("second client");
            let elsewhere = sys
                .get_remote_target_client_internal(&target("192.168.1.11:9000", "a"))
                .await
                .expect("client of another endpoint");
            let slots = Arc::clone(first.upload_slots.as_ref().expect("uploads are capped"));
            assert_eq!(slots.available(), 2, "the endpoint never gets more than its 2 slots");
            assert!(Arc::ptr_eq(&slots, second.upload_slots.as_ref().expect("capped")));
            assert!(!Arc::ptr_eq(&slots, elsewhere.upload_slots.as_ref().expect("capped")));

            drop(first);
            let rebuilt = sys
                .get_remote_target_client_internal(&target("192.168.1.10:9000", "a"))
                .await
                .expect("rebuilt client");
            assert!(
                Arc::ptr_eq(&slots, rebuilt.upload_slots.as_ref().expect("capped")),
                "a rebuilt client keeps drawing from its endpoint's cap"
            );
        })
        .await;

        for (value, ceiling) in [
            (None, Some(500)),
            (Some("abc"), Some(500)),
            (Some("-1"), Some(500)),
            (Some("7"), Some(7)),
            (Some("0"), None),
        ] {
            temp_env::async_with_vars([(ENV_REPLICATION_MAX_UPLOADS_PER_ENDPOINT, value)], async {
                let client = sys
                    .get_remote_target_client_internal(&target("192.168.1.10:9000", "a"))
                    .await
                    .expect("client");
                assert_eq!(client.upload_slots.as_ref().map(|slots| slots.ceiling()), ceiling, "{value:?}");
            })
            .await;
        }
    }

    #[tokio::test]
    async fn upload_slot_key_ignores_host_case_default_port_and_path() {
        let sys = BucketTargetSys::default();
        let url = |endpoint: &str| Url::parse(endpoint).expect("test endpoint parses");
        let base = sys
            .endpoint_upload_slots(&url("https://s3.example.com"), Some(2))
            .await
            .expect("uploads are capped");
        let same = sys
            .endpoint_upload_slots(&url("https://S3.example.com:443/"), Some(2))
            .await
            .expect("uploads are capped");
        let other_port = sys
            .endpoint_upload_slots(&url("https://s3.example.com:9000"), Some(2))
            .await
            .expect("uploads are capped");
        let other_scheme = sys
            .endpoint_upload_slots(&url("http://s3.example.com"), Some(2))
            .await
            .expect("uploads are capped");
        assert!(Arc::ptr_eq(&base, &same));
        assert!(!Arc::ptr_eq(&base, &other_port));
        assert!(!Arc::ptr_eq(&base, &other_scheme));
        assert!(
            sys.endpoint_upload_slots(&url("https://s3.example.com"), None)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn get_remote_target_client_internal_rejects_loopback_endpoint() {
        let sys = BucketTargetSys::default();
        let err = sys
            .get_remote_target_client_internal(&BucketTarget {
                endpoint: "127.0.0.1:9000".to_string(),
                secure: true,
                target_bucket: "bucket".to_string(),
                region: "us-east-1".to_string(),
                credentials: Some(Credentials {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: None,
                    expiration: None,
                }),
                ..Default::default()
            })
            .await
            .expect_err("loopback endpoint should be rejected");

        assert!(err.to_string().contains("not allowed"));
    }

    #[tokio::test]
    async fn get_remote_target_client_internal_allows_private_ip_endpoint() {
        let sys = BucketTargetSys::default();
        let client = sys
            .get_remote_target_client_internal(&BucketTarget {
                endpoint: "192.168.1.10:9000".to_string(),
                secure: true,
                skip_tls_verify: true,
                target_bucket: "bucket".to_string(),
                region: "us-east-1".to_string(),
                credentials: Some(Credentials {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: None,
                    expiration: None,
                }),
                ..Default::default()
            })
            .await
            .expect("private IP endpoints should be allowed for replication targets");

        assert_eq!(client.endpoint, "https://192.168.1.10:9000");
    }

    #[tokio::test]
    async fn get_remote_target_client_internal_allows_custom_ca_pem() {
        let sys = BucketTargetSys::default();
        let cert = generate_simple_self_signed(vec!["192.168.1.10".to_string()]).expect("certificate should generate");
        let client = sys
            .get_remote_target_client_internal(&BucketTarget {
                endpoint: "192.168.1.10:9000".to_string(),
                secure: true,
                target_bucket: "bucket".to_string(),
                region: "us-east-1".to_string(),
                ca_cert_pem: cert.cert.pem(),
                credentials: Some(Credentials {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: None,
                    expiration: None,
                }),
                ..Default::default()
            })
            .await
            .expect("custom CA PEM should build a target client");

        assert_eq!(client.endpoint, "https://192.168.1.10:9000");
    }

    #[tokio::test]
    async fn target_health_check_rejects_untrusted_self_signed_certificate() {
        let cert = generate_simple_self_signed(vec!["localhost".to_string()]).expect("certificate should generate");
        let (port, server) = spawn_https_server(&cert, 1);
        let target =
            target_client_for_test("arn:default-tls", format!("https://localhost:{port}"), s3_client_for_test(port, None));

        assert!(!BucketTargetSys::check_endpoint_health(&target).await);
        server.join().expect("test TLS server should stop");
    }

    #[tokio::test]
    async fn target_health_check_honors_skip_tls_verify_client() {
        let cert = generate_simple_self_signed(vec!["localhost".to_string()]).expect("certificate should generate");
        let (port, server) = spawn_https_server(&cert, 1);
        let target = target_client_for_test(
            "arn:skip-tls",
            format!("https://localhost:{port}"),
            s3_client_for_test(port, Some(build_insecure_aws_s3_http_client())),
        );

        assert!(BucketTargetSys::check_endpoint_health(&target).await);
        server.join().expect("test TLS server should stop");
    }

    #[tokio::test]
    async fn target_health_check_honors_custom_ca_client() {
        let cert = generate_simple_self_signed(vec!["localhost".to_string()]).expect("certificate should generate");
        let http_client = build_aws_s3_http_client_from_target_ca_pem(&cert.cert.pem())
            .await
            .expect("custom CA client should build");
        let (port, server) = spawn_https_server(&cert, 1);
        let target = target_client_for_test(
            "arn:custom-ca",
            format!("https://localhost:{port}"),
            s3_client_for_test(port, Some(http_client)),
        );

        assert!(BucketTargetSys::check_endpoint_health(&target).await);
        server.join().expect("test TLS server should stop");
    }

    #[tokio::test]
    async fn target_health_check_treats_client_errors_as_online_and_server_errors_as_offline() {
        for (status, expected_online) in [(403, true), (500, false)] {
            let (port, stop, server) = spawn_http_status_server(status);
            let endpoint = format!("http://127.0.0.1:{port}");
            let client = s3_client_for_endpoint_test(endpoint.clone(), None);
            let config = client
                .config()
                .to_builder()
                .retry_config(
                    aws_sdk_s3::config::retry::RetryConfig::standard()
                        .with_max_attempts(2)
                        .with_initial_backoff(Duration::from_millis(1))
                        .with_max_backoff(Duration::from_millis(1)),
                )
                .build();
            let target = target_client_for_test(&format!("arn:http-{status}"), endpoint, S3Client::from_conf(config));

            let online = BucketTargetSys::check_endpoint_health(&target).await;
            stop.send(()).expect("test HTTP server should be running");
            let requests = server.join().expect("test HTTP server should stop");
            assert_eq!(requests, if status == 500 { 2 } else { 1 }, "unexpected probe count for HTTP {status}");
            assert_eq!(online, expected_online, "unexpected health for HTTP {status}");
        }
    }

    #[tokio::test]
    async fn heartbeat_keeps_tls_health_isolated_by_arn_for_shared_endpoint() {
        let sys = BucketTargetSys::default();
        let cert = generate_simple_self_signed(vec!["localhost".to_string()]).expect("certificate should generate");
        let (port, server) = spawn_https_server(&cert, 2);
        let endpoint = format!("https://localhost:{port}");
        let strict_client = s3_client_for_test(port, None);
        // A failed trust check must consume just one of the two fixture connections.
        let strict_config = strict_client
            .config()
            .to_builder()
            .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
            .build();
        let strict = target_client_for_test("arn:strict", endpoint.clone(), S3Client::from_conf(strict_config));
        let insecure = target_client_for_test(
            "arn:insecure",
            endpoint,
            s3_client_for_test(port, Some(build_insecure_aws_s3_http_client())),
        );
        sys.register_test_client(&strict).await;
        sys.register_test_client(&insecure).await;

        sys.heartbeat_once().await;

        assert!(sys.is_target_offline(&strict).await);
        assert!(!sys.is_target_offline(&insecure).await);
        server.join().expect("test TLS server should stop");
    }

    #[tokio::test]
    async fn heartbeat_discards_result_from_replaced_client_with_same_arn() {
        let sys = Arc::new(BucketTargetSys::default());
        let (port, accepted, release, server) = spawn_delayed_http_server();
        let endpoint = format!("http://127.0.0.1:{port}");
        let stale = target_client_for_test("arn:replacement", endpoint.clone(), s3_client_for_endpoint_test(endpoint, None));
        sys.register_test_client(&stale).await;
        let heartbeat_sys = sys.clone();
        let heartbeat = tokio::spawn(async move { heartbeat_sys.heartbeat_once().await });
        accepted.await.expect("heartbeat request should reach test server");

        let replacement_endpoint = "https://replacement.example:9443".to_string();
        let replacement = target_client_for_test(
            "arn:replacement",
            replacement_endpoint.clone(),
            S3Client::from_conf(
                S3Config::builder()
                    .endpoint_url(replacement_endpoint)
                    .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
                    .build(),
            ),
        );
        sys.register_test_client(&replacement).await;
        sys.init_target_health(&replacement).await;
        release.send(()).expect("stale heartbeat response should be released");
        heartbeat.await.expect("heartbeat should finish");

        assert!(!sys.is_target_offline(&replacement).await);
        server.join().expect("test HTTP server should stop");
    }

    #[tokio::test]
    async fn target_update_mutex_reuses_live_lock_and_reclaims_dead_entries() {
        let sys = BucketTargetSys::default();
        let first = sys.target_update_mutex("first").await;
        let same = sys.target_update_mutex("first").await;
        assert!(Arc::ptr_eq(&first, &same));
        drop(first);
        drop(same);

        let _second = sys.target_update_mutex("second").await;
        let mutexes = sys.target_update_mutexes.lock().await;
        assert!(!mutexes.contains_key("first"));
        assert!(mutexes.contains_key("second"));
    }

    #[tokio::test]
    async fn target_refresh_attempt_updates_retry_timestamp_and_error_count() {
        let sys = BucketTargetSys::default();

        sys.mark_refresh_attempt("bucket", "arn:reload").await;
        let last_refresh = sys.arn_remotes_map.read().await["bucket"]["arn:reload"].last_refresh;
        assert!(OffsetDateTime::now_utc() - last_refresh < Duration::from_secs(5));

        sys.inc_arn_errs("bucket", "arn:reload").await;
        sys.inc_arn_errs("bucket", "arn:reload").await;
        sys.inc_arn_errs("peer-bucket", "arn:reload").await;
        let errors = sys.arn_errs_map.read().await;
        assert_eq!(errors["bucket"]["arn:reload"].count, 2);
        assert_eq!(errors["peer-bucket"]["arn:reload"].count, 1);
        drop(errors);

        sys.mark_refresh_in_progress("bucket", "arn:reload").await;
        assert!(sys.is_reloading_target("bucket", "arn:reload").await);
        assert!(!sys.is_reloading_target("peer-bucket", "arn:reload").await);
        sys.mark_refresh_done("bucket", "arn:reload").await;
        assert!(!sys.is_reloading_target("bucket", "arn:reload").await);
        sys.mark_refresh_in_progress("bucket", "arn:reload").await;
        assert!(sys.is_reloading_target("bucket", "arn:reload").await);
    }

    #[tokio::test]
    async fn update_all_targets_publishes_disable_proxy_on_target_client() {
        // The read-proxy selector (replication_proxy::get_proxy_targets) skips
        // targets whose TargetClient carries disable_proxy — the persisted
        // per-target opt-out must survive client publication.
        let sys = BucketTargetSys::default();
        let target = |arn: &str, disable_proxy: bool| BucketTarget {
            arn: arn.to_string(),
            endpoint: "192.168.1.10:9000".to_string(),
            target_bucket: "target-bucket".to_string(),
            region: "us-east-1".to_string(),
            disable_proxy,
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                session_token: None,
                expiration: None,
            }),
            ..Default::default()
        };
        let targets = BucketTargets {
            targets: vec![target("arn:proxied", false), target("arn:opted-out", true)],
        };

        sys.update_all_targets("bucket", Some(&targets)).await;

        let proxied = sys
            .get_remote_target_client("bucket", "arn:proxied")
            .await
            .expect("client should be published");
        assert!(!proxied.disable_proxy);
        let opted_out = sys
            .get_remote_target_client("bucket", "arn:opted-out")
            .await
            .expect("client should be published");
        assert!(opted_out.disable_proxy, "disable_proxy must reach the published TargetClient");
    }

    #[tokio::test]
    async fn update_all_targets_keeps_failed_client_placeholder() {
        let sys = BucketTargetSys::default();
        let target = BucketTarget {
            arn: "arn:expired".to_string(),
            endpoint: "192.168.1.10:9000".to_string(),
            target_bucket: "target-bucket".to_string(),
            region: "us-east-1".to_string(),
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                session_token: Some("temporary-session-token".to_string()),
                expiration: Some("2000-01-01T00:00:00Z".parse().expect("expired timestamp should parse")),
            }),
            ..Default::default()
        };
        let targets = BucketTargets { targets: vec![target] };

        sys.update_all_targets("bucket", Some(&targets)).await;

        let remotes = sys.arn_remotes_map.read().await;
        let placeholder = remotes["bucket"]
            .get("arn:expired")
            .expect("configured target should retain a cache entry");
        assert!(placeholder.client.is_none());
        assert!(OffsetDateTime::now_utc() - placeholder.last_refresh < Duration::from_secs(5));
        drop(remotes);
        assert!(sys.get_remote_target_client("bucket", "arn:expired").await.is_none());
    }

    #[tokio::test]
    async fn credential_rotation_atomically_replaces_published_client() {
        let sys = BucketTargetSys::default();
        let target = |session_token: &str| BucketTarget {
            arn: "arn:rotating".to_string(),
            endpoint: "192.168.1.10:9000".to_string(),
            target_bucket: "target-bucket".to_string(),
            region: "us-east-1".to_string(),
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                session_token: Some(session_token.to_string()),
                expiration: None,
            }),
            ..Default::default()
        };

        sys.update_all_targets(
            "bucket",
            Some(&BucketTargets {
                targets: vec![target("old-session-token")],
            }),
        )
        .await;
        let old_client = sys
            .get_remote_target_client("bucket", "arn:rotating")
            .await
            .expect("initial client should be published");
        old_client.record_put_version_id_query_rejected();
        old_client.record_version_identity_capability(VersionIdentityCapability::MintsOwn);

        sys.update_all_targets(
            "bucket",
            Some(&BucketTargets {
                targets: vec![target("new-session-token")],
            }),
        )
        .await;
        let new_client = sys
            .get_remote_target_client("bucket", "arn:rotating")
            .await
            .expect("rotated client should be published");

        assert!(!Arc::ptr_eq(&old_client, &new_client));
        assert!(!new_client.put_version_id_query_rejected());
        assert_eq!(new_client.version_identity_capability(), VersionIdentityCapability::Unknown);
        assert_eq!(
            old_client.credentials.as_ref().and_then(Credentials::effective_session_token),
            Some("old-session-token")
        );
        assert_eq!(
            new_client.credentials.as_ref().and_then(Credentials::effective_session_token),
            Some("new-session-token")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn target_updates_serialize_client_build_through_publication_per_bucket() {
        let sys = Arc::new(BucketTargetSys::default());
        let started = Arc::new(tokio::sync::Semaphore::new(0));
        let release = Arc::new(tokio::sync::Semaphore::new(0));
        *sys.target_client_build_probe.lock().await = Some(TargetClientBuildProbe {
            arn: "arn:first".to_string(),
            started: started.clone(),
            release: release.clone(),
        });
        let target = |arn: &str| BucketTarget {
            arn: arn.to_string(),
            endpoint: "192.168.1.10:9000".to_string(),
            target_bucket: "target-bucket".to_string(),
            region: "us-east-1".to_string(),
            credentials: Some(Credentials {
                access_key: "access".to_string(),
                secret_key: "secret".to_string(),
                session_token: None,
                expiration: None,
            }),
            ..Default::default()
        };
        let first_targets = BucketTargets {
            targets: vec![target("arn:first")],
        };
        let second_targets = BucketTargets {
            targets: vec![target("arn:second")],
        };
        let first_sys = sys.clone();
        let first = tokio::spawn(async move {
            first_sys.update_all_targets("bucket", Some(&first_targets)).await;
        });
        tokio::time::timeout(Duration::from_secs(2), started.acquire())
            .await
            .expect("first client build should start")
            .expect("first started semaphore should remain open")
            .forget();
        let second_started = Arc::new(tokio::sync::Semaphore::new(0));
        let second_release = Arc::new(tokio::sync::Semaphore::new(0));
        *sys.target_client_build_probe.lock().await = Some(TargetClientBuildProbe {
            arn: "arn:second".to_string(),
            started: second_started.clone(),
            release: second_release.clone(),
        });
        let second_sys = sys.clone();
        let second = tokio::spawn(async move {
            second_sys.update_all_targets("bucket", Some(&second_targets)).await;
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(50), second_started.acquire())
                .await
                .is_err()
        );
        assert!(!sys.targets_map.read().await.contains_key("bucket"));

        release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(2), first)
            .await
            .expect("first target update should not stall")
            .expect("first target update should finish");
        tokio::time::timeout(Duration::from_secs(1), second_started.acquire())
            .await
            .expect("second client build should start after first update publishes")
            .expect("second started semaphore should remain open")
            .forget();
        second_release.add_permits(1);
        tokio::time::timeout(Duration::from_secs(2), second)
            .await
            .expect("second target update should not stall")
            .expect("second target update should finish");
        let targets = sys.targets_map.read().await;
        assert_eq!(targets["bucket"][0].arn, "arn:second");
    }

    #[tokio::test]
    async fn replication_trust_store_composes_system_global_and_target_roots_for_real_tls() {
        let tls_dir = tempfile::tempdir().expect("temporary TLS directory should be created");
        let global_ca =
            generate_simple_self_signed(vec!["localhost".to_string()]).expect("global CA certificate should generate");
        let target_ca =
            generate_simple_self_signed(vec!["localhost".to_string()]).expect("target CA certificate should generate");

        tokio::fs::write(tls_dir.path().join(RUSTFS_CA_CERT), global_ca.cert.pem())
            .await
            .expect("global CA bundle should be written");

        let mut certificate_bundles = load_tls_path_ca_bundles(tls_dir.path(), false).await;
        certificate_bundles.push(target_ca.cert.pem().into_bytes());
        let (trust_store, _) = compose_replication_trust_store(certificate_bundles);
        assert!(
            format!("{trust_store:?}").contains("enable_native_roots: true"),
            "per-target trust must retain the SDK's platform-native roots"
        );
        let http_client = build_aws_s3_http_client_with_trust_store(trust_store).expect("composed TLS client should build");

        let (global_port, global_server) = spawn_https_server(&global_ca, 1);
        s3_client_for_test(global_port, Some(http_client.clone()))
            .head_bucket()
            .bucket("test-bucket")
            .send()
            .await
            .expect("global RUSTFS_TLS_PATH CA should authenticate its TLS server");
        global_server.join().expect("global CA TLS server should finish");

        let (target_port, target_server) = spawn_https_server(&target_ca, 1);
        s3_client_for_test(target_port, Some(http_client))
            .head_bucket()
            .bucket("test-bucket")
            .send()
            .await
            .expect("per-target CA should authenticate its TLS server alongside global roots");
        target_server.join().expect("target CA TLS server should finish");
    }

    #[tokio::test]
    async fn tls_path_leaf_trust_remains_opt_in() {
        let tls_dir = tempfile::tempdir().expect("temporary TLS directory should be created");
        let global_ca =
            generate_simple_self_signed(vec!["global-ca.example".to_string()]).expect("global CA certificate should generate");
        let trusted_leaf =
            generate_simple_self_signed(vec!["leaf.example".to_string()]).expect("trusted leaf certificate should generate");
        tokio::fs::write(tls_dir.path().join(RUSTFS_CA_CERT), global_ca.cert.pem())
            .await
            .expect("global CA bundle should be written");
        tokio::fs::write(tls_dir.path().join(RUSTFS_TLS_CERT), trusted_leaf.cert.pem())
            .await
            .expect("trusted leaf certificate should be written");

        assert_eq!(load_tls_path_ca_bundles(tls_dir.path(), true).await.len(), 2);
        assert_eq!(load_tls_path_ca_bundles(tls_dir.path(), false).await.len(), 1);
    }

    #[tokio::test]
    async fn skip_tls_verify_takes_priority_over_invalid_custom_ca_pem() {
        let client = build_aws_s3_http_client_for_spec(&RemoteS3EndpointSpec::from(&BucketTarget {
            secure: true,
            skip_tls_verify: true,
            ca_cert_pem: "not a pem".to_string(),
            ..Default::default()
        }))
        .await
        .expect("skip verification should bypass custom CA parsing");

        assert!(client.is_some(), "secure targets with skip verification need a custom HTTP client");
    }

    #[tokio::test]
    async fn get_remote_target_client_internal_rejects_invalid_custom_ca_pem() {
        let sys = BucketTargetSys::default();
        let err = sys
            .get_remote_target_client_internal(&BucketTarget {
                endpoint: "192.168.1.10:9000".to_string(),
                secure: true,
                target_bucket: "bucket".to_string(),
                region: "us-east-1".to_string(),
                ca_cert_pem: "not a pem".to_string(),
                credentials: Some(Credentials {
                    access_key: "access".to_string(),
                    secret_key: "secret".to_string(),
                    session_token: None,
                    expiration: None,
                }),
                ..Default::default()
            })
            .await
            .expect_err("invalid custom CA PEM should be rejected");

        assert!(err.to_string().contains("invalid target CA PEM"));
    }

    #[test]
    fn target_ca_rejects_pem_wrapped_invalid_der_before_smithy_builds() {
        let err = validate_target_ca_pem("-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n")
            .expect_err("PEM-wrapped invalid DER must be rejected");

        assert!(err.to_string().contains("invalid target CA PEM"));
        assert!(err.to_string().contains("invalid X.509 certificate"));
    }

    #[tokio::test]
    async fn invalid_global_ca_is_ignored_without_reaching_smithy() {
        let tls_dir = tempfile::tempdir().expect("temporary TLS directory should be created");
        tokio::fs::write(
            tls_dir.path().join(RUSTFS_CA_CERT),
            b"-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n",
        )
        .await
        .expect("invalid global CA fixture should be written");

        assert!(
            load_tls_path_ca_bundles(tls_dir.path(), false).await.is_empty(),
            "invalid global CA must fall back to default roots instead of reaching Smithy's panic path"
        );
    }

    // backlog#806-16 regression tests for the rolling one-minute latency window.

    #[test]
    fn last_minute_latency_averages_only_samples_within_window() {
        let base = Instant::now();
        let mut window = LastMinuteLatency::new();

        // Two samples that will fall outside the 60s window once the fresh
        // sample is added, plus one fresh sample.
        window.add_at(base, Duration::from_millis(100));
        window.add_at(base + Duration::from_secs(10), Duration::from_millis(200));
        // 61s after `base`: both earlier samples are now >60s old relative to
        // the 200ms sample? No — measured against `now`. Add a fresh sample far
        // in the future so the two old samples age out.
        window.add_at(base + Duration::from_secs(61), Duration::from_millis(400));

        // Only the fresh sample survives: 100ms (age 61s) and 200ms (age 51s)
        // vs the fresh one — 51s is still < 60s, so the 200ms sample stays.
        // Assert the window kept exactly the in-window samples.
        assert_eq!(window.get_total().avg, Duration::from_millis(300)); // (200 + 400) / 2
    }

    #[test]
    fn last_minute_latency_drops_all_stale_samples() {
        let base = Instant::now();
        let mut window = LastMinuteLatency::new();

        // Two stale samples, then one sample far enough in the future that both
        // are strictly older than 60s.
        window.add_at(base, Duration::from_millis(100));
        window.add_at(base + Duration::from_secs(5), Duration::from_millis(300));
        window.add_at(base + Duration::from_secs(120), Duration::from_millis(500));

        // Both old samples aged out (>=60s); only the fresh 500ms remains. Under
        // the OLD all-or-nothing bug the result would still have been the last
        // single sample by coincidence, so also verify the mixed-window case below.
        assert_eq!(window.get_total().avg, Duration::from_millis(500));
    }

    #[test]
    fn last_minute_latency_two_fresh_samples_average_both() {
        let base = Instant::now();
        let mut window = LastMinuteLatency::new();

        window.add_at(base, Duration::from_millis(100));
        window.add_at(base + Duration::from_secs(1), Duration::from_millis(300));

        // Both within the window -> average of both. The OLD bug degenerated the
        // window to a single sample after 60s; here samples are close in time so
        // the correct behaviour is a genuine two-sample average.
        assert_eq!(window.get_total().avg, Duration::from_millis(200));
    }

    #[test]
    fn last_minute_latency_empty_window_is_zero() {
        let window = LastMinuteLatency::new();
        assert_eq!(window.get_total().avg, Duration::from_secs(0));
    }

    fn repair_target(bucket: &str, id: &str) -> BucketTarget {
        BucketTarget {
            source_bucket: bucket.to_string(),
            endpoint: "remote.example.com".to_string(),
            target_bucket: "remote".to_string(),
            arn: format!("arn:rustfs:replication:us-east-1:{bucket}:{id}"),
            target_type: BucketTargetType::ReplicationService,
            region: "us-east-1".to_string(),
            ..Default::default()
        }
    }

    #[test]
    fn site_and_bucket_replication_can_register_distinct_destinations_on_one_peer() {
        let site = BucketTarget {
            target_bucket: "source".into(),
            ..repair_target("source", "site")
        };
        let operator = repair_target("source", "archive");
        for (first, second) in [(&site, &operator), (&operator, &site)] {
            let mut targets = vec![first.clone()];
            BucketTargetSys::upsert_target_entry(&mut targets, second, false).expect("register the other destination");
            let mut edited = second.clone();
            edited.bandwidth_limit = 4096;
            BucketTargetSys::upsert_target_entry(&mut targets, &edited, true).expect("update only the selected ARN");
            assert_eq!(targets.len(), 2);
            assert_eq!(targets[0].arn, first.arn);
            assert_eq!(targets[0].bandwidth_limit, first.bandwidth_limit);
            assert_eq!(targets[1].arn, second.arn);
            assert_eq!(targets[1].target_bucket, second.target_bucket);
            assert_eq!(targets[1].bandwidth_limit, 4096);
            let duplicate = BucketTarget {
                arn: "another-arn".into(),
                ..second.clone()
            };
            assert!(matches!(
                BucketTargetSys::upsert_target_entry(&mut targets, &duplicate, false),
                Err(BucketTargetError::BucketRemoteAlreadyExists { .. })
            ));
            assert!(BucketTargetSys::upsert_target_entry(&mut targets, first, false).is_err());
            assert_eq!(targets.len(), 2);
        }
    }

    #[test]
    fn retargeting_to_an_existing_destination_preserves_both_entries_in_either_order() {
        let first = repair_target("source", "first");
        let old = BucketTarget {
            endpoint: "second.example.com".into(),
            ..repair_target("source", "second")
        };
        let edit = BucketTarget {
            endpoint: first.endpoint.clone(),
            ..old.clone()
        };
        for mut targets in [vec![first.clone(), old.clone()], vec![old, first]] {
            let before = serde_json::to_vec(&targets).unwrap();
            assert!(matches!(
                BucketTargetSys::upsert_target_entry(&mut targets, &edit, true),
                Err(BucketTargetError::BucketRemoteAlreadyExists { .. })
            ));
            assert_eq!(serde_json::to_vec(&targets).unwrap(), before);
        }
    }

    #[tokio::test]
    async fn an_unreadable_target_set_refuses_cached_writes() {
        let sys = BucketTargetSys::default();
        let bucket = "targets-repair-opt-in";
        sys.mark_targets_unreadable(bucket).await;
        assert!(matches!(
            sys.targets_base_for_write(bucket).await,
            Err(BucketTargetError::BucketRemoteTargetsUnreadable { .. })
        ));
    }

    #[tokio::test]
    async fn a_readable_target_set_remains_the_write_base() {
        let sys = BucketTargetSys::default();
        let bucket = "targets-repair-readable";
        let existing = repair_target(bucket, "keep");
        sys.targets_map
            .write()
            .await
            .insert(bucket.to_string(), vec![existing.clone()]);
        let base = sys.targets_base_for_write(bucket).await.expect("read targets");
        assert_eq!(base.targets.len(), 1);
        assert_eq!(base.targets[0].arn, existing.arn);
    }

    #[test]
    fn upsert_target_entry_allows_distinct_target_buckets_on_same_endpoint() {
        let bucket = "bkt-bucket-repl";
        let mut site_target = repair_target(bucket, "site-repl");
        site_target.target_bucket = bucket.to_string();

        let mut bucket_repl_target = repair_target(bucket, "bucket-repl");
        bucket_repl_target.target_bucket = "bkt-bucket-repl-replica".to_string();

        let mut targets = vec![site_target];
        BucketTargetSys::upsert_target_entry(&mut targets, &bucket_repl_target, false)
            .expect("distinct target bucket on same endpoint should succeed");
        assert_eq!(targets.len(), 2);

        let mut duplicate_bucket_target = repair_target(bucket, "dup-arn");
        duplicate_bucket_target.target_bucket = "bkt-bucket-repl-replica".to_string();
        let err = BucketTargetSys::upsert_target_entry(&mut targets, &duplicate_bucket_target, false)
            .expect_err("duplicate endpoint + target_bucket should be rejected");
        assert!(matches!(err, BucketTargetError::BucketRemoteAlreadyExists { .. }));
    }

    // Targets stored before endpoints were normalized may carry a scheme; a
    // normalized request for the same destination must still match them.
    #[test]
    fn target_identity_matches_a_stored_scheme_prefixed_endpoint() {
        let bucket = "legacy-scheme";
        let mut stored = repair_target(bucket, "stored");
        stored.endpoint = "https://remote.example.com:9000/".to_string();
        stored.credentials = Some(Credentials {
            access_key: "access".to_string(),
            ..Default::default()
        });
        let mut incoming = repair_target(bucket, "incoming");
        incoming.endpoint = "remote.example.com:9000".to_string();
        incoming.secure = true;
        incoming.credentials = stored.credentials.clone();

        let (arn, exists) = BucketTargetSys::remote_arn_for_targets(std::slice::from_ref(&stored), &incoming, "");
        assert!(exists, "the stored target should be reused");
        assert_eq!(arn, stored.arn);

        let mut targets = vec![stored];
        let err = BucketTargetSys::upsert_target_entry(&mut targets, &incoming, false)
            .expect_err("the same destination should be a duplicate");
        assert!(matches!(err, BucketTargetError::BucketRemoteAlreadyExists { .. }));
    }

    #[tokio::test]
    #[serial_test::serial(scanner_recovery_wake_hook)]
    async fn heartbeat_wakes_scanner_recovery_only_on_offline_to_online_transition() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct RestoreWakeHook(Option<runtime_sources::ScannerRecoveryWakeHook>);
        impl Drop for RestoreWakeHook {
            fn drop(&mut self) {
                runtime_sources::register_scanner_recovery_wake_hook(self.0.take());
            }
        }

        let wakes = Arc::new(AtomicUsize::new(0));
        let wakes_clone = Arc::clone(&wakes);
        let _restore = RestoreWakeHook(runtime_sources::register_scanner_recovery_wake_hook(Some(Arc::new(move || {
            wakes_clone.fetch_add(1, Ordering::SeqCst);
        }))));

        let sys = BucketTargetSys::default();
        let (port, stop, server) = spawn_http_status_server(200);
        let endpoint = format!("http://127.0.0.1:{port}");
        let client = s3_client_for_endpoint_test(endpoint.clone(), None);
        let target = target_client_for_test("arn:recovery-wake", endpoint, client);
        sys.register_test_client(&target).await;

        // Online -> online must not trigger a spurious recovery wake.
        sys.heartbeat_once().await;
        assert!(!sys.is_target_offline(&target).await);
        assert_eq!(wakes.load(Ordering::SeqCst), 0);

        // Transition offline -> online must wake scanner recovery immediately.
        sys.mark_target_offline(&target).await;
        assert!(sys.is_target_offline(&target).await);
        sys.heartbeat_once().await;
        assert!(!sys.is_target_offline(&target).await);
        assert_eq!(wakes.load(Ordering::SeqCst), 1);

        // Subsequent healthy heartbeats stay online -> online without extra wakes.
        sys.heartbeat_once().await;
        assert_eq!(wakes.load(Ordering::SeqCst), 1);

        stop.send(()).expect("test HTTP server should be running");
        let _ = server.join().expect("test HTTP server should stop");
    }

    #[tokio::test]
    async fn heartbeat_shortens_interval_while_any_target_is_offline() {
        assert_eq!(
            BucketTargetSys::next_heartbeat_delay(Duration::from_secs(5), false),
            Duration::from_secs(5)
        );
        assert_eq!(
            BucketTargetSys::next_heartbeat_delay(Duration::from_secs(5), true),
            Duration::from_secs(2)
        );
        assert_eq!(
            BucketTargetSys::next_heartbeat_delay(Duration::from_millis(250), true),
            Duration::from_millis(250)
        );

        let sys = BucketTargetSys::default();
        let (ok_port, ok_stop, ok_server) = spawn_http_status_server(200);
        let ok_endpoint = format!("http://127.0.0.1:{ok_port}");
        let ok_client = s3_client_for_endpoint_test(ok_endpoint.clone(), None);
        let ok_target = target_client_for_test("arn:online-target", ok_endpoint, ok_client);
        sys.register_test_client(&ok_target).await;

        assert!(
            !sys.heartbeat_once().await,
            "all-online targets should keep the normal heartbeat interval"
        );

        let (down_port, down_stop, down_server) = spawn_http_status_server(503);
        let down_endpoint = format!("http://127.0.0.1:{down_port}");
        let down_client = S3Client::from_conf(
            s3_client_for_endpoint_test(down_endpoint.clone(), None)
                .config()
                .to_builder()
                .retry_config(aws_sdk_s3::config::retry::RetryConfig::disabled())
                .build(),
        );
        let down_target = target_client_for_test("arn:offline-target", down_endpoint, down_client);
        sys.register_test_client(&down_target).await;

        assert!(
            sys.heartbeat_once().await,
            "any offline target should switch heartbeat polling to the faster 2s cadence"
        );

        ok_stop.send(()).expect("online test HTTP server should be running");
        down_stop.send(()).expect("offline test HTTP server should be running");
        let _ = ok_server.join().expect("online test HTTP server should stop");
        let _ = down_server.join().expect("offline test HTTP server should stop");
    }

    #[derive(Clone)]
    struct ScriptedS3Connector {
        responder: Arc<dyn Fn(&HttpRequest) -> HttpResponse + Send + Sync>,
    }

    impl std::fmt::Debug for ScriptedS3Connector {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("ScriptedS3Connector").finish_non_exhaustive()
        }
    }

    impl SmithyHttpConnector for ScriptedS3Connector {
        fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
            HttpConnectorFuture::ready(Ok((self.responder)(&request)))
        }
    }

    fn scripted_target_client(responder: impl Fn(&HttpRequest) -> HttpResponse + Send + Sync + 'static) -> TargetClient {
        let connector = SharedHttpConnector::new(ScriptedS3Connector {
            responder: Arc::new(responder),
        });
        let http_client = http_client_fn(move |_settings, _components| connector.clone());
        let client = s3_client_for_endpoint_test("https://localhost:443".to_string(), Some(http_client));
        TargetClient {
            source_bucket: "bucket".to_owned(),
            capabilities: TargetCapabilities::without_default_retention(),
            upload_slots: None,
            endpoint: "https://localhost:443".to_string(),
            credentials: None,
            bucket: "target-bucket".to_string(),
            storage_class: String::new(),
            disable_proxy: false,
            arn: "arn:rustfs:replication:us-east-1:target:bucket".to_string(),
            reset_id: String::new(),
            site_peer_deployment_id: String::new(),
            replica_repair_endpoint: None,
            secure: true,
            health_check_duration: Duration::from_secs(5),
            replicate_sync: false,
            client: Arc::new(client),
            timeouts: TargetRequestTimeouts::default(),
        }
    }

    fn s3_http_response(status: u16, headers: &[(&str, &str)], body: &str) -> HttpResponse {
        let mut response = HttpResponse::new(
            aws_smithy_runtime_api::http::StatusCode::try_from(status).expect("valid HTTP status"),
            SdkBody::from(body.as_bytes().to_vec()),
        );
        for (name, value) in headers {
            response.headers_mut().insert((*name).to_string(), (*value).to_string());
        }
        response
    }

    fn list_versions_xml(version_ids: &[&str]) -> String {
        let versions = version_ids
            .iter()
            .enumerate()
            .map(|(index, id)| {
                format!(
                    "<Version><Key>object</Key><VersionId>{id}</VersionId><IsLatest>{}</IsLatest><LastModified>2026-09-06T10:00:0{index}.000Z</LastModified><ETag>&quot;other-etag&quot;</ETag><Size>8</Size><StorageClass>STANDARD</StorageClass></Version>",
                    index == 0
                )
            })
            .collect::<String>();
        format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListVersionsResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>target-bucket</Name><Prefix>object</Prefix><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{versions}</ListVersionsResult>"
        )
    }

    #[tokio::test]
    async fn replica_with_source_version_unknown_baseline_ignores_unrelated_versions() {
        let source_version = Uuid::new_v4();
        let write_id = Uuid::new_v4();
        let unknown_record = format!("2:{write_id}:unknown");
        let etag = Arc::new(std::sync::Mutex::new("\"unrelated-etag\"".to_string()));
        let sse = Arc::new(std::sync::Mutex::new(Option::<&'static str>::None));
        let listed_versions = Arc::new(std::sync::Mutex::new(vec!["pre-existing".to_string()]));
        let etag_ref = Arc::clone(&etag);
        let sse_ref = Arc::clone(&sse);
        let listed_ref = Arc::clone(&listed_versions);

        let target = scripted_target_client(move |req| {
            let uri = req.uri().to_string();
            if req.method() == "GET" && uri.contains("versions") {
                let ids = listed_ref.lock().expect("listed lock").clone();
                let id_refs: Vec<&str> = ids.iter().map(String::as_str).collect();
                return s3_http_response(200, &[("content-type", "application/xml")], &list_versions_xml(&id_refs));
            }
            assert_eq!(req.method(), "HEAD");
            let current_etag = etag_ref.lock().expect("etag lock").clone();
            let mut headers = vec![
                ("etag", current_etag.as_str()),
                ("content-length", "8"),
                ("x-amz-version-id", "pre-existing"),
            ];
            if let Some(algo) = *sse_ref.lock().expect("sse lock") {
                headers.push(("x-amz-server-side-encryption", algo));
            }
            if uri.contains("versionId=new-kms") {
                headers[2] = ("x-amz-version-id", "new-kms");
            }
            s3_http_response(200, &headers, "")
        });

        let identity = Some(ReplicaIdentity::Etag("source-etag"));
        let unrelated = target
            .replica_with_source_version("object", source_version, identity, Some(&unknown_record), &HashSet::new())
            .await
            .expect("unrelated pre-existing version under unknown baseline must not wedge");
        assert!(unrelated.is_none());

        *etag.lock().expect("etag lock") = "\"source-etag\"".to_string();
        let matching = target
            .replica_with_source_version("object", source_version, identity, Some(&unknown_record), &HashSet::new())
            .await
            .expect_err("matching unmarked version under unknown baseline must remain indeterminate");
        assert!(
            std::error::Error::source(matching.as_ref())
                .and_then(|cause| cause.downcast_ref::<ReplicaOriginIndeterminate>())
                .is_some_and(|cause| matches!(cause, ReplicaOriginIndeterminate::UnmarkedVersion))
        );

        *etag.lock().expect("etag lock") = "\"kms-etag\"".to_string();
        *sse.lock().expect("sse lock") = Some("aws:kms");
        let baseline = target
            .replica_history_before_write("object")
            .await
            .expect("capture pre-existing KMS baseline");
        let baseline_record = format!("2:{write_id}:{baseline}");
        let disowned_only = target
            .replica_with_source_version("object", source_version, identity, Some(&baseline_record), &HashSet::new())
            .await
            .expect("baseline-disowned KMS version must not wedge");
        assert!(disowned_only.is_none());

        listed_versions.lock().expect("listed lock").push("new-kms".to_string());
        let new_unmarked_kms = target
            .replica_with_source_version("object", source_version, identity, Some(&baseline_record), &HashSet::new())
            .await
            .expect_err("new unmarked KMS version after baseline must fail closed");
        assert!(
            std::error::Error::source(new_unmarked_kms.as_ref())
                .and_then(|cause| cause.downcast_ref::<ReplicaOriginIndeterminate>())
                .is_some_and(|cause| matches!(cause, ReplicaOriginIndeterminate::UnmarkedVersion))
        );
    }

    #[tokio::test]
    async fn replica_with_source_version_tolerates_405_on_current_version_head() {
        let source_version = Uuid::new_v4();
        let write_id = Uuid::new_v4();
        let unknown_record = format!("2:{write_id}:unknown");
        let write_id_header = write_id.hyphenated().to_string();
        let include_marker = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let include_marker_ref = Arc::clone(&include_marker);

        let target = scripted_target_client(move |req| {
            let uri = req.uri().to_string();
            if req.method() == "GET" && uri.contains("versions") {
                return s3_http_response(200, &[("content-type", "application/xml")], &list_versions_xml(&["assigned-v1"]));
            }
            assert_eq!(req.method(), "HEAD");
            if !uri.contains("versionId=") {
                return s3_http_response(405, &[("x-amz-delete-marker", "true")], "");
            }
            let mut headers = vec![
                ("etag", "\"other-etag\""),
                ("content-length", "8"),
                ("x-amz-version-id", "assigned-v1"),
            ];
            if include_marker_ref.load(std::sync::atomic::Ordering::SeqCst) {
                headers.push(("x-amz-meta-rustfs-replication-source-version", write_id_header.as_str()));
            }
            s3_http_response(200, &headers, "")
        });

        let identity = Some(ReplicaIdentity::Etag("source-etag"));
        let found = target
            .replica_with_source_version("object", source_version, identity, Some(&unknown_record), &HashSet::new())
            .await
            .expect("405 current-version delete marker must fall through to version listing")
            .expect("marked historical version should be found");
        assert_eq!(found.0, "assigned-v1");

        include_marker.store(false, std::sync::atomic::Ordering::SeqCst);
        let absent = target
            .replica_with_source_version("object", source_version, identity, Some(&unknown_record), &HashSet::new())
            .await
            .expect("405 current-version delete marker with unrelated older version should return Ok(None)");
        assert!(absent.is_none());
    }

    #[tokio::test]
    async fn independent_replica_repair_never_uses_the_data_client_without_a_binding() {
        let target = scripted_target_client(|_| panic!("repair requests need a verified management origin"));
        assert!(matches!(
            target
                .send_replica_metadata_repair(crate::bucket::replication::REPLICA_TAG_REPAIR_PATH, "key", vec![], None)
                .await,
            Err(ReplicaTagRepairError::Unsupported)
        ));
    }

    #[tokio::test]
    async fn registered_site_replica_repair_rejects_lookup_failure_without_data_fallback() {
        use crate::bucket::replication::{AUDITED_REPLICA_REPAIR_PATH, REPLICA_TAG_REPAIR_PATH, SiteReplicaRepairEndpoint};
        use rustfs_madmin::PeerInfo;
        use rustfs_s3_types::{S3Result, s3_error};

        let mut target = scripted_target_client(|_| panic!("failed management lookup must not use the data client"));
        let deployment = Uuid::new_v4();
        target.site_peer_deployment_id = deployment.to_string();
        let resolve = move |peer: PeerInfo| -> BoxFuture<'static, S3Result<Option<SiteReplicaRepairEndpoint>>> {
            assert_eq!(peer.deployment_id, deployment.to_string());
            assert_eq!(peer.endpoint, "https://localhost:443");
            Box::pin(async { Err(s3_error!(PreconditionFailed, "site data endpoint changed")) })
        };
        let configured_target = BucketTarget::default();
        for route in [REPLICA_TAG_REPAIR_PATH, AUDITED_REPLICA_REPAIR_PATH] {
            assert!(matches!(
                target
                    .send_replica_metadata_repair(route, "key", vec![], Some((&configured_target, &resolve)))
                    .await,
                Err(ReplicaTagRepairError::Refused)
            ));
        }
    }

    #[tokio::test]
    async fn registered_site_replica_repair_uses_only_management_tls_settings() {
        use crate::bucket::replication::SiteReplicaRepairEndpoint;
        use rustfs_s3_types::S3Result;

        let mut target = scripted_target_client(|_| panic!("management lookups never use the data client"));
        let deployment = Uuid::new_v4();
        target.site_peer_deployment_id = deployment.to_string();
        let configured_target = BucketTarget {
            credentials: Some(Credentials {
                access_key: "test-access".to_string(),
                secret_key: "test-secret".to_string(),
                ..Default::default()
            }),
            skip_tls_verify: true,
            ca_cert_pem: "invalid data CA".to_string(),
            ..Default::default()
        };
        let cert = generate_simple_self_signed(vec!["admin.example.test".to_string()]).expect("management CA certificate");
        let resolve = |_: rustfs_madmin::PeerInfo| -> BoxFuture<'static, S3Result<Option<SiteReplicaRepairEndpoint>>> {
            let endpoint = SiteReplicaRepairEndpoint {
                origin: "https://admin.example.test:9443".to_string(),
                ca_cert_pem: cert.cert.pem(),
            };
            Box::pin(async { Ok(Some(endpoint)) })
        };
        let (_, actual_deployment) = target
            .site_replica_repair_client(&configured_target, &resolve)
            .await
            .expect("valid management TLS settings")
            .expect("site has a management registration");
        assert_eq!(actual_deployment, deployment);

        let invalid_ca = |_: rustfs_madmin::PeerInfo| -> BoxFuture<'static, S3Result<Option<SiteReplicaRepairEndpoint>>> {
            Box::pin(async {
                Ok(Some(SiteReplicaRepairEndpoint {
                    origin: "https://admin.example.test:9443".to_string(),
                    ca_cert_pem: "invalid management CA".to_string(),
                }))
            })
        };
        assert!(matches!(
            target.site_replica_repair_client(&configured_target, &invalid_ca).await,
            Err(ReplicaTagRepairError::Refused)
        ));
    }

    #[tokio::test]
    async fn site_replica_repair_without_registration_never_contacts_the_data_origin() {
        use crate::bucket::replication::{REPLICA_TAG_REPAIR_PATH, SiteReplicaRepairEndpoint};
        use rustfs_madmin::PeerInfo;
        use rustfs_s3_types::S3Result;

        let mut target = scripted_target_client(|_| panic!("unregistered repair reached the data listener"));
        let deployment = Uuid::new_v4();
        let resolve = move |peer: PeerInfo| -> BoxFuture<'static, S3Result<Option<SiteReplicaRepairEndpoint>>> {
            assert_eq!(peer.deployment_id, deployment.to_string());
            Box::pin(async { Ok(None) })
        };
        let configured_target = BucketTarget::default();
        for deployment_id in [deployment.to_string(), "legacy-deployment".to_owned()] {
            target.site_peer_deployment_id = deployment_id;
            let response = target
                .send_replica_metadata_repair(REPLICA_TAG_REPAIR_PATH, "key", vec![], Some((&configured_target, &resolve)))
                .await;
            assert!(matches!(response, Err(ReplicaTagRepairError::Unsupported)));
        }
    }

    #[test]
    fn replica_tag_repair_sdk_never_sends_the_underlying_put_route() {
        let mut original = HttpRequest::new(aws_smithy_types::body::SdkBody::from(r#"{"key":"candidate"}"#));
        original.set_method("PUT").expect("set initial SDK method");
        original
            .set_uri("https://replication.example/destination/candidate")
            .expect("set initial SDK URI");
        let request = replica_metadata_repair_request(
            original,
            crate::bucket::replication::REPLICA_TAG_REPAIR_PATH,
            "destination",
            Uuid::from_u128(17),
            false,
        )
        .expect("rewrite before signing");
        assert_eq!(request.method(), "POST");
        assert_eq!(
            request.uri(),
            "https://replication.example/rustfs/admin/peer/v5/replicaRepair/tags/destination?destinationDeploymentId=00000000-0000-0000-0000-000000000011"
        );
        assert_eq!(request.body().bytes(), Some(br#"{"key":"candidate"}"#.as_slice()));
    }

    #[test]
    fn guarded_replica_repair_routes_bind_the_destination_deployment() {
        use crate::bucket::replication::{AUDITED_REPLICA_REPAIR_PATH, REPLICA_TAG_REPAIR_PATH};

        let deployment = Uuid::from_u128(17);
        for route in [REPLICA_TAG_REPAIR_PATH, AUDITED_REPLICA_REPAIR_PATH] {
            let mut original = HttpRequest::new(aws_smithy_types::body::SdkBody::from("repair evidence"));
            original.set_method("PUT").expect("initial SDK method");
            original
                .set_uri("https://admin.example/destination/candidate")
                .expect("initial SDK URI");
            let request = replica_metadata_repair_request(original, route, "destination", deployment, false)
                .expect("rewrite before signing");
            assert_eq!(request.method(), "POST");
            assert_eq!(
                request.uri(),
                format!("https://admin.example{route}/destination?destinationDeploymentId={deployment}")
            );
            assert_eq!(request.body().bytes(), Some(b"repair evidence".as_slice()));
        }
    }
}
