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

mod metadata_repair;
mod reads_v5;

pub(super) use metadata_repair::{RepairReplicaMetadataV5Handler, RepairReplicaTagsV5Handler};
pub(super) use reads_v5::legacy_repair::{self, RepairLegacyReplicaMetadataV5Handler};
pub(super) use reads_v5::{
    CreateReplicationDiffV5Handler, GetLegacyReplicaMetadataV5Handler, GetReplicationMetricsV5Handler,
    ListReplicationFailuresV5Handler,
};

use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_scope};
use crate::admin::handlers::bucket_settings_v5::present_value;
use crate::admin::handlers::site_replication::site_replication_peer_deployment_id_for_endpoint;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    AppContext, app_context_from_envelope, current_notification_system_for_context, current_replication_pool_handle,
    current_replication_stats_handle_for_context, current_runtime_port, object_store_from_envelope,
};
use crate::admin::storage_api::bucket::metadata::{BUCKET_TARGETS_FILE, BucketMetadata};
use crate::admin::storage_api::bucket::metadata_sys;
use crate::admin::storage_api::bucket::metadata_sys::get_replication_config;
use crate::admin::storage_api::bucket::replication::REMOTE_TARGET_UNSUPPORTED_FIELDS;
use crate::admin::storage_api::bucket::replication::{BucketStats, ReplicationStatusType};
#[cfg(test)]
use crate::admin::storage_api::bucket::replication::{REMOTE_TARGET_READ_ONLY_HISTORICAL_FIELDS, REMOTE_TARGET_WRITABLE_FIELDS};
use crate::admin::storage_api::bucket::target::{
    ARN, BucketTarget, BucketTargetType, Credentials as TargetCredentials, LatencyStat, duration_from_secs_or_nanos,
};
use crate::admin::storage_api::bucket::target_sys::{BucketTargetError, BucketTargetSys};
use crate::admin::storage_api::bucket::{AdminReplicationConfigExt as _, AdminVersioningConfigExt as _};
use crate::admin::storage_api::contract::bucket::{BucketOperations, BucketOptions};
use crate::admin::storage_api::contract::list::ListOperations as _;
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::runtime::PeerRestClient;
use crate::admin::utils::{extract_query_params, read_compatible_admin_body, read_optional_compatible_admin_body};
use crate::error::ApiError;
use crate::server::ADMIN_PREFIX;
use crate::storage::storage_api::lock_bucket_targets_metadata;
use futures::future::BoxFuture;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue};
use hyper::{Method, StatusCode};
use jiff::Timestamp;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_credentials::Credentials;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::str::FromStr as _;
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;
use tracing::{debug, error, info, warn};
use url::Host;

const SUPPORTED_REMOTE_TARGET_API: &str = "s3v4";

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_REPLICATION: &str = "replication";
const EVENT_ADMIN_REMOTE_TARGET_STATE: &str = "admin_remote_target_state";

/// `set-remote-target?replace-unreadable=true`: the operator's explicit
/// acknowledgement that this bucket's persisted target set cannot be decoded
/// and is to be discarded (rustfs/backlog#2309).
///
/// Without it the refusal from rustfs/rustfs#7172 stands, which is what keeps
/// an unreadable set from being silently rewritten from a partial view. The
/// flag is deliberately absent from `PutBucketReplication`: targets are
/// repaired first, then the rule is set.
const REPLACE_UNREADABLE_TARGETS_PARAM: &str = "replace-unreadable";

fn parse_remote_target_write_modes(uri: &http::Uri) -> S3Result<(bool, bool)> {
    let mut update = None;
    let mut replace_unreadable = None;
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        let mode = match key.as_ref() {
            "update" => &mut update,
            REPLACE_UNREADABLE_TARGETS_PARAM => &mut replace_unreadable,
            _ => continue,
        };
        if mode.is_some() {
            return Err(S3Error::with_message(S3ErrorCode::InvalidRequest, "duplicate remote target write mode"));
        }
        *mode = Some(match value.as_ref() {
            "true" => true,
            "false" => false,
            _ => {
                return Err(S3Error::with_message(
                    S3ErrorCode::InvalidRequest,
                    "remote target write modes must be true or false",
                ));
            }
        });
    }
    let update = update.unwrap_or(false);
    let replace_unreadable = replace_unreadable.unwrap_or(false);
    if update && replace_unreadable {
        return Err(s3_error!(InvalidRequest, "replace-unreadable requires a complete target create request"));
    }
    Ok((update, replace_unreadable))
}

enum RemoteTargetWrite {
    Create { replace_unreadable: bool },
    Update { expected: Vec<u8> },
}

fn persist_remote_target_repair(bucket: &str, target: BucketTarget, incarnation: uuid::Uuid) -> BoxFuture<'_, S3Result<String>> {
    persist_remote_target_write(
        bucket,
        target,
        incarnation,
        RemoteTargetWrite::Create {
            replace_unreadable: true,
        },
    )
}

/// Merge only into the disk snapshot protected by the metadata transaction.
/// An update may reuse remote validation only while that target is unchanged.
fn persist_remote_target_write(
    bucket: &str,
    target: BucketTarget,
    incarnation: uuid::Uuid,
    mode: RemoteTargetWrite,
) -> BoxFuture<'_, S3Result<String>> {
    Box::pin(async move {
        let mut target = target;
        let mut discarded_unreadable = false;
        let mut target_error = None;
        let mut conflict = false;
        let updated = metadata_sys::update_config_with(bucket, BUCKET_TARGETS_FILE, |metadata| {
            if metadata.bucket_incarnation_id != incarnation {
                return Err(StorageError::BucketNotFound(bucket.to_string()));
            }
            if target.target_type == BucketTargetType::ReplicationService
                && !metadata.versioning_config.as_ref().is_some_and(|config| config.enabled())
            {
                target_error = Some(BucketTargetError::BucketReplicationSourceNotVersioned {
                    bucket: bucket.to_string(),
                });
                return Err(StorageError::other("source bucket versioning changed before target write"));
            }
            discarded_unreadable = metadata.bucket_targets_unreadable();
            if discarded_unreadable
                && !matches!(
                    &mode,
                    RemoteTargetWrite::Create {
                        replace_unreadable: true
                    }
                )
            {
                target_error = Some(BucketTargetError::BucketRemoteTargetsUnreadable {
                    bucket: bucket.to_string(),
                });
                return Err(StorageError::other("persisted remote targets cannot be decoded"));
            }
            let mut targets = metadata.bucket_target_config.clone().unwrap_or_default();
            let (update, exists) = match &mode {
                RemoteTargetWrite::Create { .. } => {
                    let (arn, exists) = BucketTargetSys::remote_arn_for_targets(&targets.targets, &target, &target.deployment_id);
                    target.arn = arn;
                    (false, exists)
                }
                RemoteTargetWrite::Update { expected } => {
                    let current = targets.targets.iter().find(|current| current.arn == target.arn);
                    if current
                        .map(serde_json::to_vec)
                        .transpose()
                        .map_err(StorageError::other)?
                        .as_ref()
                        != Some(expected)
                    {
                        conflict = true;
                        return Err(StorageError::other("remote target changed during validation"));
                    }
                    (true, false)
                }
            };
            if target.arn.is_empty() {
                target_error = Some(BucketTargetError::BucketRemoteArnInvalid {
                    bucket: bucket.to_string(),
                });
                return Err(StorageError::other("remote target ARN is empty"));
            }
            if !exists {
                BucketTargetSys::upsert_target_entry(&mut targets.targets, &target, update).map_err(|error| {
                    target_error = Some(error);
                    StorageError::other("remote target merge failed")
                })?;
            }
            serde_json::to_vec(&targets).map_err(StorageError::other)
        })
        .await;
        if conflict {
            return Err(S3Error::with_message(
                S3ErrorCode::OperationAborted,
                "remote target changed during validation; retry the request",
            ));
        }
        if let Some(error) = target_error {
            return Err(map_bucket_target_error(error));
        }
        updated.map_err(ApiError::from)?;

        // Persistence also publishes the fresh target set under the transaction
        // guard. Publishing another snapshot here could undo a concurrent repair.
        if discarded_unreadable {
            warn!(
                event = EVENT_ADMIN_REMOTE_TARGET_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                action = "set_remote_target",
                result = "unreadable_targets_replaced",
                bucket = %bucket,
                arn = %target.arn,
                "admin remote target state"
            );
        }
        Ok(target.arn)
    })
}

/// Field groups a `set-remote-target?update=true` request may modify, mirroring
/// MinIO's `TargetUpdateType` / `GetTargetUpdateOps` query contract: the update
/// overlays only the requested groups onto the stored target, so a client can
/// e.g. flip sync mode without knowing or re-sending the target credentials.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum TargetUpdateOp {
    /// Connection group: credentials plus endpoint, target bucket, and TLS settings.
    Credentials,
    Sync,
    /// Per-target read-proxy opt-out (`disableProxy`).
    Proxy,
    /// TLS verification setting (`skipTlsVerify` / madmin-go v4 `insecureTLS`).
    Tls,
    /// The interval `healthCheckDuration` records for the target.
    HealthCheck,
    Bandwidth,
    Path,
}

fn parse_remote_target_update_ops(queries: &HashMap<String, String>) -> S3Result<Vec<TargetUpdateOp>> {
    const SUPPORTED_OPS: &[(&str, TargetUpdateOp)] = &[
        ("creds", TargetUpdateOp::Credentials),
        ("sync", TargetUpdateOp::Sync),
        ("proxy", TargetUpdateOp::Proxy),
        ("tls", TargetUpdateOp::Tls),
        ("healthcheck", TargetUpdateOp::HealthCheck),
        ("bandwidth", TargetUpdateOp::Bandwidth),
        ("path", TargetUpdateOp::Path),
    ];
    // Present in the MinIO wire contract, but they drive target fields this
    // version rejects as unsupported — fail loudly instead of silently ignoring.
    const UNSUPPORTED_OPS: &[&str] = &["edge", "edgeSyncBeforeExpiry"];

    for key in UNSUPPORTED_OPS {
        if queries.get(*key).is_some_and(|value| value == "true") {
            return Err(s3_error!(
                InvalidRequest,
                "remote target update op {key} is not supported by this RustFS version"
            ));
        }
    }
    Ok(SUPPORTED_OPS
        .iter()
        .filter(|(key, _)| queries.get(*key).is_some_and(|value| value == "true"))
        .map(|(_, op)| *op)
        .collect())
}

fn site_endpoint_for(endpoint: &str, secure: bool) -> String {
    rustfs_site_replication::bucket_target_endpoint_parts(secure, endpoint)
}

/// A site-replication peer's bucket target follows the site topology: the
/// operator never knows the site replicator's credentials, and the endpoint is
/// rewritten by a site-replication edit. Reject a connection update on such a
/// target instead of acknowledging it and keeping the stored values, and name
/// the evidence that made the target peer-owned.
fn reject_site_replication_peer_connection_update(
    target: &BucketTarget,
    matched_peer_deployment_id: Option<&str>,
) -> S3Result<()> {
    let stored_deployment_id = target.deployment_id.trim();
    let evidence = if !stored_deployment_id.is_empty() {
        format!("it records site-replication peer deployment id {stored_deployment_id}")
    } else if let Some(deployment_id) = matched_peer_deployment_id {
        format!("its endpoint {} is site-replication peer {deployment_id}", target.endpoint)
    } else {
        return Ok(());
    };
    Err(S3Error::with_message(
        S3ErrorCode::InvalidRequest,
        format!(
            "cannot change the connection settings of remote target {}: {evidence}; \
             update the peer endpoint with a site-replication edit instead",
            target.arn
        ),
    ))
}

async fn ensure_not_site_replication_peer_connection_update(target: &BucketTarget) -> S3Result<()> {
    let matched_peer_deployment_id = if target.deployment_id.trim().is_empty() {
        match site_replication_peer_deployment_id_for_endpoint(&site_endpoint_for(&target.endpoint, true)).await {
            Some(deployment_id) => Some(deployment_id),
            None => site_replication_peer_deployment_id_for_endpoint(&site_endpoint_for(&target.endpoint, false)).await,
        }
    } else {
        None
    };
    reject_site_replication_peer_connection_update(target, matched_peer_deployment_id.as_deref())
}

async fn apply_remote_target_update(
    target: &mut BucketTarget,
    remote_target: &BucketTarget,
    update_ops: &[TargetUpdateOp],
) -> S3Result<()> {
    // Check ownership once against the stored target. The credentials update
    // can itself install a peer deployment ID before the TLS operation.
    if update_ops.contains(&TargetUpdateOp::Credentials) || update_ops.contains(&TargetUpdateOp::Tls) {
        ensure_not_site_replication_peer_connection_update(target).await?;
    }
    for op in update_ops {
        match op {
            TargetUpdateOp::Credentials => {
                target.credentials = remote_target.credentials.clone();
                target.endpoint = remote_target.endpoint.clone();
                target.secure = remote_target.secure;
                target.target_bucket = remote_target.target_bucket.clone();
                target.skip_tls_verify = remote_target.skip_tls_verify;
                target.ca_cert_pem = remote_target.ca_cert_pem.clone();
                target.deployment_id = remote_target.deployment_id.clone();
                target.replica_repair_endpoint = None;
            }
            TargetUpdateOp::Sync => target.replication_sync = remote_target.replication_sync,
            TargetUpdateOp::Proxy => target.disable_proxy = remote_target.disable_proxy,
            TargetUpdateOp::Tls => target.skip_tls_verify = remote_target.skip_tls_verify,
            // Recorded and listed, as on create. Like MinIO, which
            // keeps this value on the target and probes every target
            // on one fixed interval, the heartbeat does not read it.
            TargetUpdateOp::HealthCheck => target.health_check_duration = remote_target.health_check_duration,
            TargetUpdateOp::Bandwidth => target.bandwidth_limit = remote_target.bandwidth_limit,
            TargetUpdateOp::Path => {
                if target.path != remote_target.path {
                    target.replica_repair_endpoint = None;
                }
                target.path = remote_target.path.clone();
            }
        }
    }
    if update_ops.contains(&TargetUpdateOp::Tls) {
        validate_remote_target_tls_settings(target)?;
    }
    Ok(())
}

/// MinIO's error code for a locked source bucket whose replication destination
/// has no Object Lock; clients written against MinIO match on it.
const REPLICATION_DESTINATION_MISSING_LOCK_CODE: &str = "ReplicationDestinationMissingLockError";

pub(super) fn map_bucket_target_error(err: BucketTargetError) -> S3Error {
    match err {
        BucketTargetError::BucketRemoteTargetObjectLockNotEnabled { bucket } => {
            let mut error = S3Error::with_message(
                S3ErrorCode::Custom(REPLICATION_DESTINATION_MISSING_LOCK_CODE.into()),
                format!("The replication destination bucket does not have object locking enabled: {bucket}"),
            );
            error.set_status_code(StatusCode::BAD_REQUEST);
            error
        }
        BucketTargetError::BucketRemoteTargetNotFound { .. }
        | BucketTargetError::BucketRemoteArnTypeInvalid { .. }
        | BucketTargetError::BucketRemoteAlreadyExists { .. }
        | BucketTargetError::BucketRemoteArnInvalid { .. }
        | BucketTargetError::RemoteTargetConnectionErr { .. }
        | BucketTargetError::BucketReplicationSourceNotVersioned { .. }
        | BucketTargetError::BucketRemoteTargetNotVersioned { .. }
        | BucketTargetError::BucketRemoteRemoveDisallowed { .. } => {
            S3Error::with_message(S3ErrorCode::InvalidRequest, err.to_string())
        }
        // A stored target configuration this node cannot decode is a
        // server-side data fault, not a bad request (rustfs/backlog#2282).
        BucketTargetError::BucketRemoteTargetsUnreadable { .. } => {
            S3Error::with_message(S3ErrorCode::InternalError, err.to_string())
        }
        BucketTargetError::Io(io_err) => S3Error::with_message(S3ErrorCode::InternalError, io_err.to_string()),
    }
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RemoteTargetCredentialsRequest {
    #[serde(rename = "accessKey", default)]
    access_key: String,
    // madmin's BucketTarget::Clone() strips the secret before mc round-trips a
    // target, so a non-creds `mc replicate update` body carries accessKey
    // without secretKey; validate_connection_fields still rejects that shape
    // for create and creds updates.
    #[serde(rename = "secretKey", default)]
    secret_key: String,
    #[serde(alias = "sessionToken", default)]
    session_token: Option<String>,
    #[serde(default)]
    expiration: Option<Timestamp>,
}

impl From<RemoteTargetCredentialsRequest> for TargetCredentials {
    fn from(value: RemoteTargetCredentialsRequest) -> Self {
        Self {
            access_key: value.access_key,
            secret_key: value.secret_key,
            session_token: value.session_token,
            expiration: value.expiration,
        }
    }
}

#[derive(Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
struct RemoteTargetRequest {
    #[serde(rename = "sourcebucket", default)]
    source_bucket: String,
    #[serde(default)]
    endpoint: String,
    // Defaulted so a partial `update=true` body can omit credentials (or, as mc
    // does, send accessKey without the secret); the create path and creds
    // updates still reject incomplete ones.
    #[serde(default)]
    credentials: RemoteTargetCredentialsRequest,
    #[serde(rename = "targetbucket", default)]
    target_bucket: String,
    #[serde(default)]
    secure: bool,
    #[serde(default)]
    path: String,
    #[serde(default)]
    api: String,
    #[serde(default)]
    arn: String,
    #[serde(rename = "type")]
    target_type: BucketTargetType,
    #[serde(default)]
    region: String,
    // The extra aliases accept madmin's JSON tags so mc bodies deserialize.
    #[serde(alias = "bandwidth", alias = "bandwidthlimit", default)]
    bandwidth_limit: i64,
    #[serde(rename = "replicationSync", default)]
    replication_sync: bool,
    #[serde(alias = "storageclass", default)]
    storage_class: String,
    #[serde(rename = "skipTlsVerify", default, deserialize_with = "present_value")]
    skip_tls_verify: Option<bool>,
    #[serde(rename = "insecureTLS", default, deserialize_with = "present_value")]
    insecure_tls: Option<bool>,
    #[serde(rename = "caCertPem", default)]
    ca_cert_pem: String,
    #[serde(rename = "healthCheckDuration", default)]
    health_check_duration: u64,
    #[serde(rename = "disableProxy", default)]
    disable_proxy: bool,
    #[serde(rename = "resetBeforeDate", with = "time::serde::rfc3339::option", default)]
    reset_before_date: Option<OffsetDateTime>,
    #[serde(alias = "resetID", default)]
    reset_id: String,
    #[serde(rename = "totalDowntime", default)]
    total_downtime: u64,
    #[serde(rename = "lastOnline", with = "time::serde::rfc3339::option", default)]
    last_online: Option<OffsetDateTime>,
    #[serde(rename = "isOnline", default)]
    online: bool,
    // Accepted so mc's round-tripped runtime latency still deserializes under
    // deny_unknown_fields, but deliberately unread: it is never persisted.
    #[serde(rename = "latency", default)]
    _latency: LatencyStat,
    #[serde(alias = "deploymentID", default)]
    deployment_id: String,
    #[serde(default)]
    edge: bool,
    #[serde(rename = "edgeSyncBeforeExpiry", default)]
    edge_sync_before_expiry: bool,
    #[serde(rename = "offlineCount", default)]
    offline_count: u64,
}

impl<'de> Deserialize<'de> for RemoteTargetRequest {
    fn deserialize<D: serde::Deserializer<'de>>(decoder: D) -> Result<Self, D::Error> {
        // A client can echo both fields from list-remote-targets. Never guess which value wins.
        let request = Self::deserialize(decoder)?;
        if let (Some(legacy), Some(v4)) = (request.skip_tls_verify, request.insecure_tls)
            && legacy != v4
        {
            return Err(serde::de::Error::custom("conflicting skipTlsVerify and insecureTLS"));
        }
        Ok(request)
    }
}

impl RemoteTargetRequest {
    /// Connection-group requirements: enforced on create and on `creds` updates,
    /// where the endpoint/credentials in the body replace the stored ones.
    fn validate_connection_fields(&self) -> S3Result<()> {
        if self.endpoint.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "endpoint is required"));
        }

        if self.target_bucket.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "targetbucket is required"));
        }

        if self.credentials.access_key.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "credentials.accessKey is required"));
        }

        if self.credentials.secret_key.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "credentials.secretKey is required"));
        }

        Ok(())
    }

    fn into_bucket_target(self) -> S3Result<BucketTarget> {
        self.validate_connection_fields()?;
        self.into_bucket_target_common(true)
    }

    /// Partial-update parse: only the field groups named by `ops` are validated;
    /// everything else may be absent from the body (MinIO clients omit it).
    fn into_update_bucket_target(self, ops: &[TargetUpdateOp]) -> S3Result<BucketTarget> {
        if self.arn.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "arn is required for update"));
        }
        let replacing_credentials = ops.contains(&TargetUpdateOp::Credentials);
        if replacing_credentials {
            self.validate_connection_fields()?;
        }
        self.into_bucket_target_common(replacing_credentials)
    }

    fn into_bucket_target_common(self, validate_credentials: bool) -> S3Result<BucketTarget> {
        if !self.target_type.is_valid() {
            return Err(s3_error!(InvalidRequest, "type is invalid"));
        }

        if !self.api.is_empty() && self.api != SUPPORTED_REMOTE_TARGET_API {
            return Err(s3_error!(
                InvalidRequest,
                "remote target field api value is not supported by this RustFS version"
            ));
        }

        for (unsupported, configured) in REMOTE_TARGET_UNSUPPORTED_FIELDS
            .iter()
            .copied()
            .zip([self.edge, self.edge_sync_before_expiry])
        {
            if configured {
                return Err(s3_error!(
                    InvalidRequest,
                    "remote target field {unsupported} is not supported by this RustFS version"
                ));
            }
        }

        let mut credentials = TargetCredentials::from(self.credentials);
        credentials.expiration = credentials.effective_expiration();
        if validate_credentials && credentials.expiration.is_some() && credentials.effective_session_token().is_none() {
            return Err(s3_error!(InvalidRequest, "credentials.expiration requires credentials.session_token"));
        }
        if validate_credentials
            && credentials
                .expiration
                .is_some_and(|expiration| expiration <= Timestamp::now())
        {
            return Err(s3_error!(InvalidRequest, "credentials.expiration must be in the future"));
        }

        Ok(BucketTarget {
            source_bucket: self.source_bucket,
            endpoint: self.endpoint,
            credentials: Some(credentials),
            target_bucket: self.target_bucket,
            secure: self.secure,
            path: self.path,
            api: self.api,
            arn: self.arn,
            target_type: self.target_type,
            region: self.region,
            bandwidth_limit: self.bandwidth_limit,
            replication_sync: self.replication_sync,
            storage_class: self.storage_class,
            skip_tls_verify: self.skip_tls_verify.or(self.insecure_tls).unwrap_or_default(),
            ca_cert_pem: self.ca_cert_pem,
            // madmin/mc encode these Go `time.Duration` fields as nanoseconds;
            // legacy RustFS clients sent seconds. Accepted for mc compatibility;
            // the per-target health-check interval is not yet applied — the
            // heartbeat keeps its global env-configured interval.
            health_check_duration: duration_from_secs_or_nanos(self.health_check_duration),
            disable_proxy: self.disable_proxy,
            reset_before_date: self.reset_before_date,
            reset_id: self.reset_id,
            total_downtime: duration_from_secs_or_nanos(self.total_downtime),
            last_online: self.last_online,
            online: self.online,
            // Latency is a server-measured runtime stat that mc echoes back
            // from list-remote-targets (Go time.Duration nanoseconds), while
            // the persisted format is milliseconds — never store the client
            // value.
            latency: LatencyStat::default(),
            deployment_id: self.deployment_id,
            replica_repair_endpoint: None,
            edge: self.edge,
            edge_sync_before_expiry: self.edge_sync_before_expiry,
            offline_count: self.offline_count,
        })
    }
}

/// Admin-response encoding of a remote target: the persisted bucket-targets
/// format keeps `healthCheckDuration`/`totalDowntime` in seconds and the
/// `latency` stats in milliseconds, but madmin decodes all of them as Go
/// `time.Duration` (nanoseconds) — and it looks the fields up under its own
/// JSON tags (`bandwidthlimit`, `storageclass`, `resetID`, `deploymentID`,
/// `credentials.sessionToken` — madmin-go v3.0.109 `bucket-targets.go`), not
/// the persisted snake_case keys. Re-encode just those fields here without
/// touching the persistence wire format.
fn remote_target_admin_json(target: &BucketTarget) -> Result<serde_json::Value, serde_json::Error> {
    fn go_duration_nanos(duration: Duration) -> serde_json::Value {
        // Saturate instead of truncating: >u64::MAX nanoseconds (~584 years)
        // is unrepresentable for a Go time.Duration reader anyway.
        u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX).into()
    }

    fn rename_key(value: &mut serde_json::Value, from: &str, to: &str) {
        if let Some(moved) = value.as_object_mut().and_then(|object| object.remove(from)) {
            value[to] = moved;
        }
    }

    let mut value = serde_json::to_value(target)?;
    // Console reads skipTlsVerify, while madmin-go v4 only reads insecureTLS.
    value["insecureTLS"] = target.skip_tls_verify.into();
    value["healthCheckDuration"] = go_duration_nanos(target.health_check_duration);
    value["totalDowntime"] = go_duration_nanos(target.total_downtime);
    value["latency"] = serde_json::json!({
        "curr": go_duration_nanos(target.latency.curr),
        "avg": go_duration_nanos(target.latency.avg),
        "max": go_duration_nanos(target.latency.max),
    });
    rename_key(&mut value, "bandwidth_limit", "bandwidthlimit");
    rename_key(&mut value, "storage_class", "storageclass");
    rename_key(&mut value, "reset_id", "resetID");
    rename_key(&mut value, "deployment_id", "deploymentID");
    rename_key(&mut value["credentials"], "session_token", "sessionToken");
    Ok(value)
}

pub(super) fn validate_remote_target_tls_settings(remote_target: &BucketTarget) -> S3Result<()> {
    let has_custom_ca = !remote_target.ca_cert_pem.trim().is_empty();
    // TLS-only updates can see legacy endpoints whose explicit scheme overrides `secure`.
    let secure = if remote_target.endpoint.contains("://") {
        remote_target
            .url()
            .map_err(|err| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid target url: {err}")))?
            .scheme()
            == "https"
    } else {
        remote_target.secure
    };

    if !secure && remote_target.skip_tls_verify {
        return Err(s3_error!(InvalidRequest, "skipTlsVerify requires an HTTPS remote target"));
    }

    if !secure && has_custom_ca {
        return Err(s3_error!(InvalidRequest, "caCertPem requires an HTTPS remote target"));
    }

    if remote_target.skip_tls_verify && has_custom_ca {
        return Err(s3_error!(InvalidRequest, "skipTlsVerify and caCertPem cannot be enabled together"));
    }

    Ok(())
}

pub fn register_replication_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/list-remote-targets").as_str(),
        AdminOperation(&ListRemoteTargetHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/replicationmetrics").as_str(),
        AdminOperation(&GetReplicationMetricsHandler {}),
    )?;

    r.insert(
        Method::PUT,
        format!("{}{}", ADMIN_PREFIX, "/v3/set-remote-target").as_str(),
        AdminOperation(&SetRemoteTargetHandler {}),
    )?;

    r.insert(
        Method::DELETE,
        format!("{}{}", ADMIN_PREFIX, "/v3/remove-remote-target").as_str(),
        AdminOperation(&RemoveRemoteTargetHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/replication/diff").as_str(),
        AdminOperation(&ReplicationDiffHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/replication/mrf").as_str(),
        AdminOperation(&ReplicationMrfHandler {}),
    )?;

    metadata_repair::register_routes(r)?;
    Ok(())
}

fn validate_replication_admin_request_with_bucket<'a>(
    req: &'a AdminRequest,
    action: AdminAction,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<Credentials>> {
    authorize_admin_envelope_with_scope(req.envelope(), vec![Action::AdminAction(action)], AdminResourceScope::bucket(bucket))
}

pub(crate) fn cluster_replication_stats(bucket: &str, context: Option<Arc<AppContext>>) -> BoxFuture<'_, BucketStats> {
    Box::pin(async move {
        let Some(stats) = current_replication_stats_handle_for_context(context.clone()) else {
            return BucketStats::default();
        };

        let local = stats.get_latest_replication_stats(bucket).await;
        let Some(notification_system) = current_notification_system_for_context(context.as_deref()) else {
            return local;
        };

        let (peers, expected_node_count) = unique_replication_peers(&notification_system.peer_clients);
        let peer_results = futures_util::future::join_all(peers.into_iter().map(|peer| peer.get_bucket_stats(bucket))).await;
        let mut snapshots = Vec::with_capacity(peer_results.len().saturating_add(1));
        snapshots.push(local);
        snapshots.extend(peer_results.into_iter().filter_map(Result::ok));

        stats
            .aggregate_bucket_replication_stats(bucket, snapshots, expected_node_count)
            .await
    })
}

/// Reload the bucket's metadata on every peer so a follow-up
/// `put-bucket-replication` on another node does not read a stale target.
///
/// Best effort, like every S3 bucket-config write path
/// (`app::bucket_usecase::notify_bucket_metadata_reload`): the target is
/// already persisted and live on this node, and the 15-minute refresh closes
/// the gap, so a peer that cannot be reached must not turn a completed write
/// into a failed request.
fn notify_remote_target_metadata_reload<'a>(
    bucket: &'a str,
    context: Option<Arc<AppContext>>,
    action: &'static str,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let Some(notification_system) = current_notification_system_for_context(context.as_deref()) else {
            return;
        };
        if let Err(err) = notification_system.load_bucket_metadata(bucket).await {
            warn!(
                event = EVENT_ADMIN_REMOTE_TARGET_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                action = action,
                result = "peer_metadata_reload_failed",
                bucket = %bucket,
                error = ?err,
                "admin remote target state"
            );
        }
    })
}

fn unique_replication_peers(peer_clients: &[Option<PeerRestClient>]) -> (Vec<&PeerRestClient>, u32) {
    let mut seen_grid_hosts = HashSet::new();
    let peers: Vec<_> = peer_clients
        .iter()
        .filter_map(|peer| peer.as_ref())
        .filter(|peer| seen_grid_hosts.insert(peer.grid_host.clone()))
        .collect();
    let unavailable_slots = peer_clients.iter().filter(|peer| peer.is_none()).count();
    let expected_node_count = u32::try_from(peers.len().saturating_add(unavailable_slots).saturating_add(1)).unwrap_or(u32::MAX);
    (peers, expected_node_count)
}

//awscurl --service s3 --region us-east-1 --access_key rustfsadmin --secret_key rustfsadmin "http://:9000/rustfs/admin/v3/replicationmetrics?bucket=1"
pub struct GetReplicationMetricsHandler {}

#[async_trait::async_trait]
impl Operation for GetReplicationMetricsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let queries = extract_query_params(req.uri());
        validate_replication_admin_request_with_bucket(
            &req,
            AdminAction::GetReplicationMetricsAction,
            queries.get("bucket").map(String::as_str).unwrap_or(""),
        )
        .await?;
        let Some(bucket) = queries.get("bucket").filter(|bucket| !bucket.is_empty()).cloned() else {
            return Err(s3_error!(InvalidRequest, "bucket is required"));
        };

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };

        store
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .map_err(ApiError::from)?;

        if let Err(err) = get_replication_config(&bucket).await {
            if err == StorageError::ConfigNotFound {
                info!("replication configuration not found for bucket '{}'", bucket);
                return Err(S3Error::with_message(
                    S3ErrorCode::ReplicationConfigurationNotFoundError,
                    "replication not found".to_string(),
                ));
            }
            error!("get_replication_config unexpected error: {:?}", err);
            return Err(ApiError::from(err).into());
        }

        let bucket_stats = cluster_replication_stats(&bucket, app_context_from_envelope(req.envelope())).await;

        // Same minio-go `replication.Metrics` wire shape as
        // `?replication-metrics` — the internal snake_case stats are the peer
        // RPC wire format and must not leak here.
        let data = serde_json::to_vec(&crate::admin::replication_metrics_wire::MetricsWire::from(
            &bucket_stats.replication_stats,
        ))
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "serialize failed"))?;
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), headers))
    }
}

pub struct SetRemoteTargetHandler {}

#[async_trait::async_trait]
impl Operation for SetRemoteTargetHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let queries = extract_query_params(req.uri());
        let cred = validate_replication_admin_request_with_bucket(
            &req,
            AdminAction::SetBucketTargetAction,
            queries.get("bucket").map(String::as_str).unwrap_or(""),
        )
        .await?;
        let app_context = app_context_from_envelope(req.envelope());

        let Some(bucket) = queries.get("bucket") else {
            return Err(s3_error!(InvalidRequest, "bucket is required"));
        };

        let (update, replace_unreadable) = parse_remote_target_write_modes(req.uri())?;

        warn!("set remote target, bucket: {}, update: {}", bucket, update);

        if bucket.is_empty() {
            return Err(s3_error!(InvalidRequest, "bucket is required"));
        }

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };

        store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .map_err(ApiError::from)?;

        let body =
            match read_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, req.uri().path(), &cred.secret_key)
                .await
            {
                Ok(body) => body,
                Err(e) => {
                    warn!("get body failed, e: {:?}", e);
                    return Err(e);
                }
            };

        let request = serde_json::from_slice::<RemoteTargetRequest>(&body).map_err(|e| {
            error!("Failed to parse remote target request body: {}", e);
            S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid remote target request: {e}"))
        })?;

        let update_ops = if update {
            parse_remote_target_update_ops(&queries)?
        } else {
            Vec::new()
        };
        let replacing_connection = !update || update_ops.contains(&TargetUpdateOp::Credentials);

        let mut remote_target = if update {
            request.into_update_bucket_target(&update_ops)?
        } else {
            request.into_bucket_target()?
        };

        // Endpoint, TLS, and credential fields from the body only take effect on
        // create or a `creds` update; a partial update body may omit them.
        if replacing_connection {
            // Normalize first: an explicit scheme on the endpoint sets `secure`,
            // and the TLS settings must be checked against that value.
            let target_url = remote_target
                .normalize_endpoint()
                .map_err(|err| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid target url: {err}")))?;
            validate_remote_target_tls_settings(&remote_target)?;

            let same_target = rustfs_utils::net::is_local_host(
                target_url.host().unwrap_or(Host::Domain("localhost")),
                target_url.port().unwrap_or(80),
                current_runtime_port(),
            )
            .unwrap_or_default();

            if same_target && bucket == &remote_target.target_bucket {
                return Err(S3Error::with_message(S3ErrorCode::IncorrectEndpoint, "Same target".to_string()));
            }

            if update {
                // Never trust a body-supplied deployment id on update: it is a
                // peer-identity anchor, so derive it from the new endpoint's peer
                // lookup below (empty when the endpoint is not a peer).
                remote_target.deployment_id = String::new();
            }
            let site_endpoint = site_endpoint_for(&remote_target.endpoint, remote_target.secure);
            if let Some(deployment_id) = site_replication_peer_deployment_id_for_endpoint(&site_endpoint).await {
                remote_target.deployment_id = deployment_id;
            }
        }
        remote_target.source_bucket = bucket.clone();

        let bucket_target_sys = BucketTargetSys::get();

        if replace_unreadable {
            // Validate the complete replacement before acquiring the metadata
            // transaction; remote I/O must not extend the cluster-wide lock.
            let incarnation = metadata_sys::capture_bucket_metadata_incarnation(bucket)
                .await
                .map_err(ApiError::from)?;
            bucket_target_sys
                .validate_target(bucket, &remote_target)
                .await
                .map_err(map_bucket_target_error)?;
            // Match ordinary writers: local targets lock, then lifecycle and
            // cluster metadata transaction guards acquired by the repair.
            let _targets_guard = lock_bucket_targets_metadata(bucket).await;
            let arn = persist_remote_target_repair(bucket, remote_target, incarnation).await?;
            let arn_str = serde_json::to_string(&arn).map_err(|_| s3_error!(InternalError, "Failed to serialize target ARN"))?;
            return Ok(AdminResponse::new(StatusCode::OK, Body::from(arn_str)));
        }

        let incarnation = metadata_sys::capture_bucket_metadata_incarnation(bucket)
            .await
            .map_err(ApiError::from)?;
        // Preserve create idempotency even when an existing destination is
        // offline, but decide it from disk under the same transaction as writers.
        let metadata = {
            let transaction_guard = metadata_sys::acquire_bucket_metadata_transaction_lock_for_incarnation(bucket, incarnation)
                .await
                .map_err(ApiError::from)?;
            let metadata = metadata_sys::get_config_from_disk(bucket).await.map_err(ApiError::from)?;
            transaction_guard.checked_bucket_incarnation().map_err(ApiError::from)?;
            if metadata.bucket_incarnation_id != incarnation {
                return Err(ApiError::from(StorageError::BucketNotFound(bucket.to_string())).into());
            }
            if metadata.bucket_targets_unreadable() {
                return Err(map_bucket_target_error(BucketTargetError::BucketRemoteTargetsUnreadable {
                    bucket: bucket.to_string(),
                }));
            }
            if !update {
                let targets = metadata
                    .bucket_target_config
                    .as_ref()
                    .map(|targets| targets.targets.as_slice())
                    .unwrap_or_default();
                let (arn, exists) =
                    BucketTargetSys::remote_arn_for_targets(targets, &remote_target, &remote_target.deployment_id);
                if exists && !arn.is_empty() {
                    let body = serde_json::to_string(&arn)
                        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "Failed to serialize target ARN"))?;
                    return Ok(AdminResponse::new(StatusCode::OK, Body::from(body)));
                }
            }
            metadata
        };
        let mut mode = RemoteTargetWrite::Create {
            replace_unreadable: false,
        };
        if update {
            if remote_target.arn.is_empty() {
                return Err(S3Error::with_message(S3ErrorCode::InvalidRequest, "ARN is empty"));
            }
            let Some(mut target) = metadata
                .bucket_target_config
                .unwrap_or_default()
                .targets
                .into_iter()
                .find(|target| target.arn == remote_target.arn)
            else {
                return Err(S3Error::with_message(S3ErrorCode::InvalidRequest, "Target not found"));
            };
            mode = RemoteTargetWrite::Update {
                expected: serde_json::to_vec(&target)
                    .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "Failed to serialize target"))?,
            };

            apply_remote_target_update(&mut target, &remote_target, &update_ops).await?;

            warn!(
                bucket = %bucket,
                arn = %target.arn,
                endpoint = %target.endpoint,
                secure = target.secure,
                skip_tls_verify = target.skip_tls_verify,
                has_custom_ca = !target.ca_cert_pem.trim().is_empty(),
                ops = ?update_ops,
                "update remote target"
            );
            remote_target = target;
        }

        // Neither the process-local target lock nor the cluster metadata
        // transaction may be held while the remote endpoint is responding.
        bucket_target_sys
            .validate_target(bucket, &remote_target)
            .await
            .map_err(map_bucket_target_error)?;
        let _targets_guard = lock_bucket_targets_metadata(bucket).await;
        let arn = persist_remote_target_write(bucket, remote_target, incarnation, mode).await?;
        drop(_targets_guard);
        notify_remote_target_metadata_reload(bucket, app_context, "set_remote_target").await;
        let arn_str = serde_json::to_string(&arn)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "Failed to serialize target ARN"))?;

        // MinIO-compatible clients encrypt the request payload for this endpoint,
        // but they parse the success response directly as plain JSON string ARN.
        Ok(AdminResponse::new(StatusCode::OK, Body::from(arn_str)))
    }
}

pub struct ListRemoteTargetHandler {}

#[async_trait::async_trait]
impl Operation for ListRemoteTargetHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let queries = extract_query_params(req.uri());
        validate_replication_admin_request_with_bucket(
            &req,
            AdminAction::GetBucketTargetAction,
            queries.get("bucket").map(String::as_str).unwrap_or(""),
        )
        .await?;

        if let Some(bucket) = queries.get("bucket") {
            if bucket.is_empty() {
                error!("bucket parameter is empty");
                return Err(s3_error!(InvalidRequest, "bucket is required"));
            }

            let Some(store) = object_store_from_envelope(req.envelope()) else {
                return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not initialized".to_string()));
            };

            store
                .get_bucket_info(bucket, &BucketOptions::default())
                .await
                .map_err(ApiError::from)?;

            let sys = BucketTargetSys::get();
            // An unreadable targets configuration must not be reported as an
            // empty target list (rustfs/backlog#2282).
            let targets = sys.list_targets(bucket, "").await.map_err(|e| {
                error!("list remote targets failed: {}", e);
                map_bucket_target_error(e)
            })?;

            let targets: Vec<_> = targets
                .iter()
                .map(|target| remote_target_admin_json(&target.redacted_credentials()))
                .collect::<Result<_, _>>()
                .map_err(|e| {
                    error!("Serialization error: {}", e);
                    S3Error::with_message(S3ErrorCode::InternalError, "Failed to serialize targets".to_string())
                })?;
            let json_targets = serde_json::to_vec(&targets).map_err(|e| {
                error!("Serialization error: {}", e);
                S3Error::with_message(S3ErrorCode::InternalError, "Failed to serialize targets".to_string())
            })?;

            let mut header = HeaderMap::new();
            header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

            return Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(json_targets), header));
        }

        let targets: Vec<BucketTarget> = Vec::new();

        let json_targets = serde_json::to_vec(&targets).map_err(|e| {
            error!("Serialization error: {}", e);
            S3Error::with_message(S3ErrorCode::InternalError, "Failed to serialize targets".to_string())
        })?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(json_targets), header))
    }
}

pub struct RemoveRemoteTargetHandler {}

#[async_trait::async_trait]
impl Operation for RemoveRemoteTargetHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let queries = extract_query_params(req.uri());
        validate_replication_admin_request_with_bucket(
            &req,
            AdminAction::SetBucketTargetAction,
            queries.get("bucket").map(String::as_str).unwrap_or(""),
        )
        .await?;
        let app_context = app_context_from_envelope(req.envelope());

        debug!("remove remote target called");
        let Some(bucket) = queries.get("bucket") else {
            return Err(s3_error!(InvalidRequest, "bucket is required"));
        };
        if bucket.is_empty() {
            return Err(s3_error!(InvalidRequest, "bucket is required"));
        }

        let Some(arn_str) = queries.get("arn") else {
            return Err(s3_error!(InvalidRequest, "arn is required"));
        };
        if arn_str.is_empty() {
            return Err(s3_error!(InvalidRequest, "arn is required"));
        };

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not initialized".to_string()));
        };

        store
            .get_bucket_info(bucket, &BucketOptions::default())
            .await
            .map_err(ApiError::from)?;

        remove_remote_target(bucket, arn_str, app_context, |_| Ok(())).await?;
        Ok(AdminResponse::new(StatusCode::NO_CONTENT, Body::from("".to_string())))
    }
}

pub(super) async fn remove_remote_target(
    bucket: &str,
    arn_str: &str,
    app_context: Option<Arc<AppContext>>,
    check: impl FnOnce(&BucketMetadata) -> S3Result<()> + Send,
) -> S3Result<()> {
    let arn = ARN::from_str(arn_str).map_err(|_| {
        map_bucket_target_error(BucketTargetError::BucketRemoteArnInvalid {
            bucket: bucket.to_string(),
        })
    })?;
    let incarnation = metadata_sys::capture_bucket_metadata_incarnation(bucket)
        .await
        .map_err(ApiError::from)?;
    let targets_guard = lock_bucket_targets_metadata(bucket).await;
    // Match resync start: local targets -> lifecycle -> metadata transaction
    // -> resync admission -> resync status CAS. Keep the transaction through
    // cancellation and target persistence so another start cannot interleave.
    let transaction_guard = metadata_sys::acquire_bucket_metadata_transaction_lock_for_incarnation(bucket, incarnation)
        .await
        .map_err(ApiError::from)?;
    let metadata = metadata_sys::get_config_from_disk(bucket).await.map_err(ApiError::from)?;
    if metadata.bucket_targets_unreadable() {
        return Err(map_bucket_target_error(BucketTargetError::BucketRemoteTargetsUnreadable {
            bucket: bucket.to_string(),
        }));
    }
    check(&metadata)?;
    if arn.arn_type == BucketTargetType::ReplicationService {
        if !metadata.replication_config_xml.is_empty() && metadata.replication_config.is_none() {
            return Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                "persisted replication rules cannot be decoded",
            ));
        }
        if metadata.replication_config.as_ref().is_some_and(|config| {
            config
                .filter_all_replication_target_arns()
                .iter()
                .any(|target| target == arn_str)
        }) {
            return Err(map_bucket_target_error(BucketTargetError::BucketRemoteRemoveDisallowed {
                bucket: bucket.to_string(),
            }));
        }
    }
    let mut targets = metadata.bucket_target_config.unwrap_or_default();
    let previous_len = targets.targets.len();
    targets.targets.retain(|target| target.arn != arn_str);
    if targets.targets.len() == previous_len {
        return Err(map_bucket_target_error(BucketTargetError::BucketRemoteTargetNotFound {
            bucket: bucket.to_string(),
        }));
    }
    let json_targets = serde_json::to_vec(&targets)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "Failed to serialize targets"))?;
    let notification_bucket = bucket;
    let bucket = bucket.to_owned();
    let arn = arn_str.to_owned();
    // The pool cancellation owns a detached task. Both outer guards must
    // outlive it, even when the HTTP future is dropped while awaiting it.
    tokio::spawn(async move {
        let _targets_guard = targets_guard;
        #[cfg(test)]
        target_repair_tests::pause_target_removal(&bucket).await;
        transaction_guard.checked_bucket_incarnation().map_err(ApiError::from)?;
        cancel_active_resync_intent(&bucket, &arn).await?;
        metadata_sys::update_bucket_targets_under_transaction_lock(&transaction_guard, &bucket, json_targets)
            .await
            .map_err(ApiError::from)?;
        Ok::<(), S3Error>(())
    })
    .await
    .map_err(|error| {
        S3Error::with_message(S3ErrorCode::InternalError, format!("remote target removal task failed: {error}"))
    })??;

    notify_remote_target_metadata_reload(notification_bucket, app_context, "remove_remote_target").await;
    Ok(())
}

/// Cancel a pending/started resync intent recorded for `arn` before the target
/// is removed. Without this the intent outlives its target in `resync.bin`, and
/// every later startup reconcile finds an accepted intent with no target to
/// bind it to. The pool reloads and rewrites the status under the bucket
/// admission lock so other nodes' intents are never clobbered. Buckets with no
/// resync history are a no-op.
fn cancel_active_resync_intent<'a>(bucket: &'a str, arn: &'a str) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let Some(pool) = current_replication_pool_handle() else {
            return Ok(());
        };
        let canceled = pool
            .cancel_bucket_resync_for_removed_target(bucket, arn)
            .await
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("Failed to cancel resync: {e}")))?;
        if let Some(opts) = canceled {
            info!(
                event = "replication_resync_intent_canceled",
                component = "admin",
                subsystem = "replication",
                result = "canceled",
                bucket,
                arn,
                resync_id = %opts.resync_id,
                "canceled active resync intent for removed remote target"
            );
        }
        Ok(())
    })
}

/// Upper bound on the number of object versions scanned per `POST
/// /v3/replication/diff` request. RustFS has no persisted per-object
/// replication-diff index, so the diff is computed by scanning object versions
/// on demand. Cap the work so a single admin call cannot walk an arbitrarily
/// large bucket. When the scan is truncated, `is_truncated` is set on the
/// response so clients know the diff is partial.
const REPLICATION_DIFF_MAX_SCAN: usize = 10_000;

/// Number of object versions requested per `list_object_versions` page while
/// computing a replication diff.
const REPLICATION_DIFF_PAGE_SIZE: i32 = 1_000;

/// A single object version whose replication is not yet complete, reported by
/// `POST /v3/replication/diff`. Field names are the exact json tags of
/// madmin-go `DiffInfo` (replication-api.go), which `mc replicate diff`
/// decodes one JSON document at a time from the response body. `Size` is a
/// RustFS extension key with no madmin counterpart; Go decoders ignore
/// unknown keys.
#[derive(Debug, Serialize)]
struct ReplicationDiffEntry {
    #[serde(rename = "object")]
    object: String,
    #[serde(rename = "versionId", skip_serializing_if = "Option::is_none")]
    version_id: Option<String>,
    #[serde(rename = "Size")]
    size: i64,
    #[serde(rename = "deletemarker")]
    is_delete_marker: bool,
    #[serde(rename = "rStatus")]
    replication_status: String,
    #[serde(rename = "lastModified", skip_serializing_if = "Option::is_none")]
    last_modified: Option<String>,
}

/// Aggregate response body for `POST /v3/replication/diff?aggregate=true`.
///
/// This shell is a deliberate RustFS extension: madmin streams bare
/// `DiffInfo` documents with no envelope (see [`render_replication_diff`]),
/// so the scan-coverage metadata (`is_truncated`, `scanned_versions`) is only
/// representable in this opt-in aggregate shape. `entries` lists object
/// versions with a `PENDING` or `FAILED` replication status. `is_truncated`
/// indicates the on-demand scan hit [`REPLICATION_DIFF_MAX_SCAN`] before
/// reaching the end of the bucket, so the diff is partial and should be
/// re-run with a narrower prefix.
#[derive(Debug, Serialize)]
struct ReplicationDiffResponse {
    #[serde(rename = "Entries")]
    entries: Vec<ReplicationDiffEntry>,
    #[serde(rename = "IsTruncated")]
    is_truncated: bool,
    #[serde(rename = "ScannedVersions")]
    scanned_versions: usize,
}

/// Render the diff scan result as a response body.
///
/// Default (madmin-compatible) mode emits one `DiffInfo` JSON document per
/// line with no envelope — madmin's `BucketReplicationDiff` reads the body
/// with a `json.Decoder` loop, so any envelope object would decode as a
/// single entry with an empty `object` (a phantom row in `mc replicate
/// diff`). Scan-truncation info is not representable in that stream and is
/// reported via the tracing event in the handler instead.
///
/// `aggregate=true` (RustFS extension) keeps the enveloped shape including
/// `IsTruncated`/`ScannedVersions`.
fn render_replication_diff(
    entries: Vec<ReplicationDiffEntry>,
    is_truncated: bool,
    scanned_versions: usize,
    aggregate: bool,
) -> Result<Vec<u8>, serde_json::Error> {
    if aggregate {
        return serde_json::to_vec(&ReplicationDiffResponse {
            entries,
            is_truncated,
            scanned_versions,
        });
    }

    let mut data = Vec::new();
    for entry in &entries {
        serde_json::to_writer(&mut data, entry)?;
        data.push(b'\n');
    }
    Ok(data)
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplicationDiffRequest {
    #[serde(default)]
    prefix: String,
}

/// `POST /v3/replication/diff`
///
/// Computes, on demand, the set of object versions in a bucket whose replication
/// is still `PENDING` or has `FAILED`. RustFS stores the replication status on
/// each object version (`x-amz-replication-status`) but has no pre-built diff
/// index, so this handler scans object versions (bounded by
/// [`REPLICATION_DIFF_MAX_SCAN`]) and returns the not-yet-replicated versions.
///
/// The bucket must exist and have a replication configuration, matching MinIO's
/// behavior of returning `ReplicationConfigurationNotFoundError` otherwise.
pub struct ReplicationDiffHandler {}

#[async_trait::async_trait]
impl Operation for ReplicationDiffHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let queries = extract_query_params(req.uri());
        let cred = validate_replication_admin_request_with_bucket(
            &req,
            AdminAction::ReplicationDiff,
            queries.get("bucket").map(String::as_str).unwrap_or(""),
        )
        .await?;
        let Some(bucket) = queries.get("bucket").filter(|b| !b.is_empty()).cloned() else {
            return Err(s3_error!(InvalidRequest, "bucket is required"));
        };

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };

        store
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .map_err(ApiError::from)?;

        // A replication diff is only meaningful for a bucket that is configured
        // for replication; mirror MinIO's not-found semantics otherwise.
        if let Err(err) = get_replication_config(&bucket).await {
            if err == StorageError::ConfigNotFound {
                return Err(S3Error::with_message(
                    S3ErrorCode::ReplicationConfigurationNotFoundError,
                    "replication configuration not found".to_string(),
                ));
            }
            return Err(ApiError::from(err).into());
        }

        // Optional prefix can be supplied either as a query parameter (MinIO
        // clients, which send no body) or, for RustFS clients, as a small JSON
        // body.
        let mut prefix = queries.get("prefix").cloned().unwrap_or_default();
        let body =
            read_optional_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, req.uri().path(), &cred.secret_key)
                .await?;
        if prefix.is_empty() && !body.trim_ascii().is_empty() {
            match serde_json::from_slice::<ReplicationDiffRequest>(&body) {
                Ok(parsed) => prefix = parsed.prefix,
                Err(e) => return Err(s3_error!(InvalidRequest, "invalid replication diff request body: {e}")),
            }
        }

        let mut entries: Vec<ReplicationDiffEntry> = Vec::new();
        let mut scanned_versions: usize = 0;
        let mut marker: Option<String> = None;
        let mut version_marker: Option<String> = None;
        let mut is_truncated = false;

        'scan: loop {
            let listing = store
                .clone()
                .list_object_versions(&bucket, &prefix, marker.clone(), version_marker.clone(), None, REPLICATION_DIFF_PAGE_SIZE)
                .await
                .map_err(ApiError::from)?;

            for object in &listing.objects {
                scanned_versions += 1;

                if matches!(object.replication_status, ReplicationStatusType::Pending | ReplicationStatusType::Failed) {
                    entries.push(ReplicationDiffEntry {
                        object: object.name.clone(),
                        version_id: object.version_id.map(|v| v.to_string()),
                        size: object.size,
                        is_delete_marker: object.delete_marker,
                        replication_status: object.replication_status.as_str().to_string(),
                        last_modified: object
                            .mod_time
                            .and_then(|t| t.format(&time::format_description::well_known::Rfc3339).ok()),
                    });
                }

                if scanned_versions >= REPLICATION_DIFF_MAX_SCAN {
                    // We stopped early; the diff is partial.
                    is_truncated =
                        listing.is_truncated || listing.next_marker.is_some() || listing.next_version_idmarker.is_some();
                    break 'scan;
                }
            }

            if !listing.is_truncated {
                break;
            }
            marker = listing.next_marker;
            version_marker = listing.next_version_idmarker;
            if marker.is_none() && version_marker.is_none() {
                break;
            }
        }

        debug!(
            bucket = %bucket,
            prefix = %prefix,
            scanned = scanned_versions,
            pending_or_failed = entries.len(),
            truncated = is_truncated,
            "computed replication diff"
        );
        let aggregate = queries.get("aggregate").map(String::as_str) == Some("true");
        if is_truncated && !aggregate {
            // The madmin stream has no envelope to carry truncation info, so
            // surface the partial-scan condition here instead.
            tracing::warn!(
                bucket = %bucket,
                prefix = %prefix,
                scanned = scanned_versions,
                max_scan = REPLICATION_DIFF_MAX_SCAN,
                "replication diff scan truncated; stream response is partial — re-run with a narrower prefix or use aggregate=true"
            );
        }

        let data = render_replication_diff(entries, is_truncated, scanned_versions, aggregate)
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize failed: {e}")))?;
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        // The madmin stream has no envelope to carry truncation info; a
        // truncated scan would otherwise be indistinguishable from a complete
        // one (an empty diff on a >MAX_SCAN bucket reads as "healthy"). Signal
        // it out-of-band so RustFS-aware clients can detect the partial scan;
        // madmin/mc ignore unknown headers.
        if is_truncated {
            headers.insert("x-rustfs-replication-diff-truncated", HeaderValue::from_static("true"));
        }
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), headers))
    }
}

/// Failed-replication totals for one remote target (ARN), summarised from the
/// runtime replication statistics.
#[derive(Debug, Serialize)]
struct MrfTargetBacklog {
    #[serde(rename = "ARN")]
    arn: String,
    #[serde(rename = "FailedCount")]
    failed_count: i64,
    #[serde(rename = "FailedSize")]
    failed_size: i64,
    #[serde(rename = "DurableCount")]
    durable_count: i64,
    #[serde(rename = "DurableSize")]
    durable_size: i64,
    #[serde(rename = "ObservationScope")]
    observation_scope: &'static str,
}

/// Response body for `GET /v3/replication/mrf`.
///
/// Runtime failed/queued totals and the durable MRF recovery backlog are kept
/// separate because older persisted MRF entries do not contain a target ARN.
#[derive(Debug, Serialize)]
struct MrfResponse {
    #[serde(rename = "Bucket")]
    bucket: String,
    #[serde(rename = "Targets")]
    targets: Vec<MrfTargetBacklog>,
    #[serde(rename = "TotalFailedCount")]
    total_failed_count: i64,
    #[serde(rename = "TotalFailedSize")]
    total_failed_size: i64,
    #[serde(rename = "QueuedCount")]
    queued_count: i64,
    #[serde(rename = "QueuedSize")]
    queued_size: i64,
    #[serde(rename = "PerObjectEntriesAvailable")]
    per_object_entries_available: bool,
    #[serde(rename = "RuntimeStatsAvailable")]
    runtime_stats_available: bool,
    #[serde(rename = "ClusterComplete")]
    cluster_complete: bool,
    #[serde(rename = "ObservedNodeCount")]
    observed_node_count: u32,
    #[serde(rename = "ExpectedNodeCount")]
    expected_node_count: u32,
    #[serde(rename = "DurableBacklogAvailable")]
    durable_backlog_available: bool,
    #[serde(rename = "DurableCount")]
    durable_count: i64,
    #[serde(rename = "DurableSize")]
    durable_size: i64,
    #[serde(rename = "PerTargetDurableEntriesAvailable")]
    per_target_durable_entries_available: bool,
    #[serde(rename = "Head405Retries")]
    head405_retries: u64,
}

fn build_mrf_response(
    bucket: String,
    bucket_stats: &BucketStats,
    durable: &crate::admin::storage_api::replication::DurableMrfBacklog,
) -> MrfResponse {
    let observation_scope = if bucket_stats.replication_stats.cluster_complete {
        "cluster_aggregated"
    } else {
        "partial_cluster"
    };
    let mut targets: Vec<MrfTargetBacklog> = Vec::with_capacity(bucket_stats.replication_stats.stats.len());
    let mut targets_by_arn: HashMap<String, usize> = HashMap::with_capacity(bucket_stats.replication_stats.stats.len());
    let mut total_failed_count: i64 = 0;
    let mut total_failed_size: i64 = 0;
    for (arn, stat) in &bucket_stats.replication_stats.stats {
        total_failed_count = total_failed_count.saturating_add(stat.failed.count);
        total_failed_size = total_failed_size.saturating_add(stat.failed.size);
        targets_by_arn.insert(arn.clone(), targets.len());
        targets.push(MrfTargetBacklog {
            arn: arn.clone(),
            failed_count: stat.failed.count,
            failed_size: stat.failed.size,
            durable_count: 0,
            durable_size: 0,
            observation_scope,
        });
    }

    let queued = &bucket_stats.replication_stats.q_stat.curr;
    let (durable_count, durable_size, missing_target_arns) = if durable.available {
        durable.entries.iter().filter(|entry| entry.bucket == bucket).fold(
            (0i64, 0i64, false),
            |(count, size, missing_target_arns), entry| {
                let mut missing_target_arns = missing_target_arns;
                for target_arn in &entry.target_arns {
                    if target_arn.is_empty() {
                        continue;
                    }
                    let index = if let Some(index) = targets_by_arn.get(target_arn).copied() {
                        index
                    } else {
                        targets_by_arn.insert(target_arn.clone(), targets.len());
                        targets.push(MrfTargetBacklog {
                            arn: target_arn.clone(),
                            failed_count: 0,
                            failed_size: 0,
                            durable_count: 0,
                            durable_size: 0,
                            observation_scope,
                        });
                        targets.len() - 1
                    };
                    targets[index].durable_count = targets[index].durable_count.saturating_add(1);
                    targets[index].durable_size = targets[index].durable_size.saturating_add(entry.size);
                }
                if entry.target_arns.is_empty() {
                    missing_target_arns = true;
                }
                (count.saturating_add(1), size.saturating_add(entry.size), missing_target_arns)
            },
        )
    } else {
        (0, 0, false)
    };
    targets.sort_by(|a, b| a.arn.cmp(&b.arn));

    MrfResponse {
        bucket,
        targets,
        total_failed_count,
        total_failed_size,
        queued_count: queued.count,
        queued_size: queued.bytes,
        // The default (non-aggregate) response mode streams the durable
        // backlog per object, so the enumerable API exists whenever the
        // backlog is readable.
        per_object_entries_available: durable.available,
        runtime_stats_available: bucket_stats.replication_stats.provider_available,
        cluster_complete: bucket_stats.replication_stats.cluster_complete,
        observed_node_count: bucket_stats.replication_stats.observed_node_count,
        expected_node_count: bucket_stats.replication_stats.expected_node_count,
        durable_backlog_available: durable.available,
        durable_count,
        durable_size,
        per_target_durable_entries_available: durable.available && !missing_target_arns,
        head405_retries: bucket_stats.replication_stats.head405_retries,
    }
}

/// One durable MRF backlog entry rendered for the default (madmin-compatible)
/// stream. Field names are the exact json tags of madmin-go `ReplicationMRF`
/// (replication-api.go), which `mc replicate backlog` decodes one JSON
/// document at a time. `Size` and `TargetARNs` are RustFS extension keys with
/// no madmin counterpart; Go decoders ignore unknown keys.
#[derive(Debug, Serialize)]
struct MrfEntryDocument {
    /// The durable backlog is a cluster-shared ledger with no per-node
    /// attribution, so the madmin `nodeName` tag is always empty.
    #[serde(rename = "nodeName")]
    node_name: String,
    #[serde(rename = "bucket")]
    bucket: String,
    #[serde(rename = "object")]
    object: String,
    #[serde(rename = "versionId")]
    version_id: String,
    #[serde(rename = "retryCount")]
    retry_count: i32,
    #[serde(rename = "Size")]
    size: i64,
    #[serde(rename = "TargetARNs", skip_serializing_if = "Vec::is_empty")]
    target_arns: Vec<String>,
}

/// Upper bound on the number of documents one stream response emits. The
/// durable ledger is not bounded by the in-memory pending cap (recovery can
/// persist far larger generations), and the body is buffered before send, so
/// an unbounded read could stage hundreds of MB per request. The handler
/// rejects a response beyond this bound instead of returning a partial 200.
const REPLICATION_MRF_MAX_STREAM_ENTRIES: usize = 10_000;

/// Project the durable backlog into madmin `ReplicationMRF` documents,
/// scoped to `bucket` when it is non-empty (madmin allows an empty bucket to
/// mean "across all buckets"), bounded by
/// [`REPLICATION_MRF_MAX_STREAM_ENTRIES`]. Returns the documents and whether
/// the backlog was truncated.
fn mrf_entry_documents(
    bucket: &str,
    durable: &crate::admin::storage_api::replication::DurableMrfBacklog,
) -> (Vec<MrfEntryDocument>, bool) {
    let mut documents = Vec::new();
    let mut truncated = false;
    for entry in durable
        .entries
        .iter()
        .filter(|entry| bucket.is_empty() || entry.bucket == bucket)
    {
        if documents.len() >= REPLICATION_MRF_MAX_STREAM_ENTRIES {
            truncated = true;
            break;
        }
        documents.push(MrfEntryDocument {
            node_name: String::new(),
            bucket: entry.bucket.clone(),
            object: entry.object.clone(),
            // Delete-marker purge entries track the marker version separately;
            // fall back to it so those rows still carry a version identity.
            // The nil UUID is RustFS's in-memory null-version sentinel and
            // must leave as the S3 wire token, not a zero UUID.
            version_id: entry
                .version_id
                .or(entry.delete_marker_version_id)
                .map(|v| {
                    if v.is_nil() {
                        rustfs_filemeta::NULL_VERSION_ID.to_string()
                    } else {
                        v.to_string()
                    }
                })
                .unwrap_or_default(),
            retry_count: entry.retry_count,
            size: entry.size,
            target_arns: entry.target_arns.clone(),
        });
    }
    (documents, truncated)
}

/// Render the MRF backlog as a response body.
///
/// Default (madmin-compatible) mode emits one `ReplicationMRF` JSON document
/// per line with no envelope — madmin's `BucketReplicationMRF` reads the body
/// with a `json.Decoder` loop, so an envelope object would decode as a single
/// entry whose `"Bucket"` key case-insensitively matches
/// `ReplicationMRF.Bucket` (a phantom row in `mc replicate backlog`), and an
/// empty backlog must render an empty body so the loop ends on io.EOF with
/// zero rows.
///
/// `aggregate=true` (RustFS extension) keeps the enveloped counter shape;
/// backlog-source health (`RuntimeStatsAvailable`/`DurableBacklogAvailable`)
/// is only representable there — an unreadable ledger fails the stream
/// request outright in the handler (madmin only decodes the body of a 200,
/// so an empty stream would read as a healthy zero-row backlog).
fn render_mrf_backlog(
    response: &MrfResponse,
    durable: &crate::admin::storage_api::replication::DurableMrfBacklog,
    aggregate: bool,
) -> Result<(Vec<u8>, bool), serde_json::Error> {
    if aggregate {
        return Ok((serde_json::to_vec(response)?, false));
    }

    let (documents, truncated) = mrf_entry_documents(&response.bucket, durable);
    let mut data = Vec::new();
    for entry in documents {
        serde_json::to_writer(&mut data, &entry)?;
        data.push(b'\n');
    }
    Ok((data, truncated))
}

fn ensure_complete_mrf_stream(truncated: bool) -> S3Result<()> {
    if truncated {
        return Err(S3Error::with_message(
            S3ErrorCode::ServiceUnavailable,
            "durable MRF backlog exceeds the stream limit; narrow the bucket scope or drain the backlog".to_string(),
        ));
    }
    Ok(())
}

/// `GET /v3/replication/mrf`
///
/// Reports the failed-replication backlog (MinIO's MRF concept) for a bucket.
///
/// The default response is a madmin-compatible stream of `ReplicationMRF`
/// documents built from the durable backlog ledger (in-memory failures that
/// have not been flushed yet — the persister runs every few seconds — are not
/// visible). `?aggregate=true` (RustFS extension) returns the enveloped
/// runtime + durable counter shape instead; `PerTargetDurableEntriesAvailable`
/// is false there when the durable backlog includes older entries that cannot
/// be attributed to a target.
///
/// The madmin `node` parameter is accepted but has no filtering effect: the
/// durable ledger is cluster-shared with no per-node attribution, so every
/// node serves the same (complete) backlog.
///
/// Authorization: the stream requires `admin:ReplicationDiff` (it enumerates
/// object names and version ids, MinIO parity); `?aggregate=true` carries no
/// object identities and requires only `admin:GetReplicationMetrics`.
pub struct ReplicationMrfHandler {}

#[async_trait::async_trait]
impl Operation for ReplicationMrfHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let queries = extract_query_params(req.uri());
        let aggregate = queries.get("aggregate").map(String::as_str) == Some("true");
        // The default stream enumerates object names and version ids, which
        // a metrics-only principal must not see; gate it on the same action
        // MinIO uses for this endpoint. The aggregate counters carry no
        // object identities and keep the metrics action.
        let action = if aggregate {
            AdminAction::GetReplicationMetricsAction
        } else {
            AdminAction::ReplicationDiff
        };
        validate_replication_admin_request_with_bucket(&req, action, queries.get("bucket").map(String::as_str).unwrap_or(""))
            .await?;
        let Some(bucket) = queries.get("bucket").filter(|b| !b.is_empty()).cloned() else {
            return Err(s3_error!(InvalidRequest, "bucket is required"));
        };

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };

        store
            .get_bucket_info(&bucket, &BucketOptions::default())
            .await
            .map_err(ApiError::from)?;

        if let Err(err) = get_replication_config(&bucket).await {
            if err == StorageError::ConfigNotFound {
                return Err(S3Error::with_message(
                    S3ErrorCode::ReplicationConfigurationNotFoundError,
                    "replication configuration not found".to_string(),
                ));
            }
            return Err(ApiError::from(err).into());
        }

        if let Some(node) = queries.get("node").filter(|node| !node.is_empty() && node.as_str() != "all") {
            // The durable backlog ledger is cluster-shared with no per-node
            // attribution, so a node-scoped request still sees the complete
            // (superset) backlog.
            debug!(node = %node, "replication mrf node filter has no effect on the cluster-shared backlog");
        }

        let durable = crate::admin::storage_api::replication::read_durable_mrf_backlog(store).await;
        let bucket_stats = cluster_replication_stats(&bucket, app_context_from_envelope(req.envelope())).await;
        let response = build_mrf_response(bucket, &bucket_stats, &durable);

        if !durable.available && !aggregate {
            // The madmin stream has no envelope to carry source health, and
            // madmin only decodes the body of a 200 — an empty stream would
            // read as a clean, healthy zero-row backlog. Fail loudly instead;
            // aggregate mode still reports the availability fields.
            tracing::warn!(
                bucket = %response.bucket,
                "durable MRF backlog is unreadable; failing the stream request — use aggregate=true to see source health"
            );
            return Err(S3Error::with_message(
                S3ErrorCode::ServiceUnavailable,
                "durable MRF backlog is unreadable; retry, or use aggregate=true for source health".to_string(),
            ));
        }

        let (data, truncated) = render_mrf_backlog(&response, &durable, aggregate)
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize failed: {e}")))?;
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        if truncated {
            tracing::warn!(
                event = "replication_mrf_stream_rejected",
                component = "admin",
                subsystem = "replication",
                result = "rejected",
                bucket = %response.bucket,
                max_entries = REPLICATION_MRF_MAX_STREAM_ENTRIES,
                "replication mrf stream exceeds the response limit"
            );
        }
        ensure_complete_mrf_stream(truncated)?;
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), headers))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        REMOTE_TARGET_READ_ONLY_HISTORICAL_FIELDS, REMOTE_TARGET_UNSUPPORTED_FIELDS, REMOTE_TARGET_WRITABLE_FIELDS,
        RemoteTargetCredentialsRequest, RemoteTargetRequest, ReplicationDiffEntry, SUPPORTED_REMOTE_TARGET_API, TargetUpdateOp,
        build_mrf_response, extract_query_params, parse_remote_target_update_ops, reject_site_replication_peer_connection_update,
        render_mrf_backlog, render_replication_diff, unique_replication_peers, validate_remote_target_tls_settings,
    };
    use crate::admin::storage_api::bucket::target::{BucketTarget, Credentials as TargetCredentials, LatencyStat};
    use crate::admin::storage_api::replication::{BucketStats, DurableMrfBacklog, MrfOpKind, MrfReplicateEntry};
    use http::Uri;

    fn valid_remote_target_request() -> serde_json::Value {
        serde_json::json!({
            "endpoint": "192.168.1.10:9000",
            "credentials": {
                "accessKey": "access",
                "secretKey": "secret"
            },
            "targetbucket": "target",
            "secure": true,
            "type": "replication"
        })
    }

    /// Verbatim `encoding/json` marshal of the madmin-go v3.0.109 `BucketTarget`
    /// that `mc replicate add` builds (path=auto, api=s3v4, 60s healthcheck).
    /// Field presence follows Go `omitempty` semantics against the v3.0.109 tags:
    /// zero strings (`sessionToken`, `arn`, `region`, `storageclass`, `resetID`,
    /// `deploymentID`) and the zero `bandwidthlimit` int are elided; untagged
    /// fields (`sourcebucket`, `secure`, `type`, `replicationSync`,
    /// `disableProxy`, `totalDowntime`, `lastOnline`, `isOnline`, `latency`,
    /// `edge`, `edgeSyncBeforeExpiry`, `offlineCount`) always appear; and
    /// `omitempty` never elides a struct, so the zero `time.Time` fields
    /// (`credentials.expiration`, `resetBeforeDate`) still appear as
    /// `0001-01-01T00:00:00Z`.
    const MADMIN_REPLICATE_ADD_BODY: &str = r#"{"sourcebucket":"","endpoint":"192.168.1.10:9000","credentials":{"accessKey":"access","secretKey":"secret","expiration":"0001-01-01T00:00:00Z"},"targetbucket":"target","secure":false,"path":"auto","api":"s3v4","type":"replication","replicationSync":false,"healthCheckDuration":60000000000,"disableProxy":false,"resetBeforeDate":"0001-01-01T00:00:00Z","totalDowntime":0,"lastOnline":"0001-01-01T00:00:00Z","isOnline":false,"latency":{"curr":0,"avg":0,"max":0},"edge":false,"edgeSyncBeforeExpiry":false,"offlineCount":0}"#;

    /// Verbatim marshal of the same target after `mc replicate update --sync`:
    /// mc lists remote targets (latency reported in Go `time.Duration`
    /// nanoseconds), `BucketTarget::Clone()` strips only the secret key, and the
    /// mutated clone round-trips every other stored field — including the
    /// nanosecond latency echo — back to set-remote-target.
    const MADMIN_REPLICATE_UPDATE_BODY: &str = r#"{"sourcebucket":"src","endpoint":"192.168.1.10:9000","credentials":{"accessKey":"access","expiration":"0001-01-01T00:00:00Z"},"targetbucket":"target","secure":false,"path":"auto","api":"s3v4","arn":"arn:rustfs:replication:us-east-1:dep:target","type":"replication","replicationSync":true,"healthCheckDuration":60000000000,"disableProxy":false,"resetBeforeDate":"0001-01-01T00:00:00Z","totalDowntime":0,"lastOnline":"0001-01-01T00:00:00Z","isOnline":true,"latency":{"curr":60000000000,"avg":45000000000,"max":90000000000},"edge":false,"edgeSyncBeforeExpiry":false,"offlineCount":0}"#;

    fn query_map(pairs: &[(&str, &str)]) -> std::collections::HashMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn remote_target_writes_notify_peer_metadata_caches() {
        let source = include_str!("replication.rs");
        for (start, end) in [
            ("impl Operation for SetRemoteTargetHandler", "pub struct ListRemoteTargetHandler"),
            ("impl Operation for RemoveRemoteTargetHandler", "fn cancel_active_resync_intent"),
        ] {
            let body = source
                .split(start)
                .nth(1)
                .and_then(|rest| rest.split(end).next())
                .expect(start);
            assert!(
                body.contains("notify_remote_target_metadata_reload"),
                "{start} must notify every node before returning success"
            );
        }
    }

    #[test]
    fn update_ops_parse_minio_query_contract() {
        let ops = parse_remote_target_update_ops(&query_map(&[
            ("update", "true"),
            ("creds", "true"),
            ("sync", "true"),
            ("proxy", "true"),
            ("tls", "true"),
            ("healthcheck", "true"),
            ("bandwidth", "true"),
            ("path", "true"),
        ]))
        .expect("supported ops should parse");
        assert_eq!(
            ops,
            vec![
                TargetUpdateOp::Credentials,
                TargetUpdateOp::Sync,
                TargetUpdateOp::Proxy,
                TargetUpdateOp::Tls,
                TargetUpdateOp::HealthCheck,
                TargetUpdateOp::Bandwidth,
                TargetUpdateOp::Path
            ]
        );

        assert!(
            parse_remote_target_update_ops(&query_map(&[("update", "true")]))
                .expect("no ops should parse")
                .is_empty()
        );

        for unsupported in ["edge", "edgeSyncBeforeExpiry"] {
            let err = parse_remote_target_update_ops(&query_map(&[("update", "true"), (unsupported, "true")]))
                .expect_err("unsupported op must be rejected");
            assert!(err.to_string().contains("not supported"), "unexpected error: {err}");
        }
    }

    #[test]
    fn healthcheck_update_takes_the_interval_mc_sends_and_reports_it_back() {
        // `mc replicate update --healthcheck-seconds 30` sends
        // `?update=true&healthcheck=true` and the interval as Go nanoseconds.
        let ops = parse_remote_target_update_ops(&query_map(&[("update", "true"), ("healthcheck", "true")]))
            .expect("the healthcheck op is part of the MinIO update contract");
        assert_eq!(ops, vec![TargetUpdateOp::HealthCheck]);

        let mut body: serde_json::Value =
            serde_json::from_str(MADMIN_REPLICATE_UPDATE_BODY).expect("mc replicate update body should parse");
        body["healthCheckDuration"] = serde_json::json!(30_000_000_000u64);
        let update = serde_json::from_value::<RemoteTargetRequest>(body)
            .expect("mc replicate update body should deserialize")
            .into_update_bucket_target(&ops)
            .expect("a healthcheck-only update must not require credentials");

        assert_eq!(update.health_check_duration, std::time::Duration::from_secs(30));
        let listed = super::remote_target_admin_json(&update).expect("admin response should serialize");
        assert_eq!(listed["healthCheckDuration"], 30_000_000_000u64);
    }

    #[test]
    fn update_body_without_creds_op_may_omit_credentials() {
        let body = serde_json::json!({
            "arn": "arn:rustfs:replication:us-east-1:dep:target",
            "type": "replication",
            "replicationSync": true
        });
        let request: RemoteTargetRequest = serde_json::from_value(body).expect("partial update body should deserialize");
        let target = request
            .into_update_bucket_target(&[TargetUpdateOp::Sync])
            .expect("sync-only update must not require credentials");
        assert!(target.replication_sync);

        // The same partial body must stay rejected when it claims a creds update.
        let body = serde_json::json!({
            "arn": "arn:rustfs:replication:us-east-1:dep:target",
            "type": "replication"
        });
        let request: RemoteTargetRequest = serde_json::from_value(body).expect("body should deserialize");
        let err = request
            .into_update_bucket_target(&[TargetUpdateOp::Credentials])
            .expect_err("creds update requires connection fields");
        assert!(err.to_string().contains("endpoint is required"), "unexpected error: {err}");
    }

    #[test]
    fn update_body_accepts_mc_wire_shape() {
        // What `mc replicate update --sync` actually sends: a madmin
        // BucketTarget round-trip with the secret stripped by Clone() and
        // madmin's own JSON tags (bandwidthlimit, deploymentID, ...).
        let body = serde_json::json!({
            "sourcebucket": "src",
            "endpoint": "192.168.1.10:9000",
            "credentials": { "accessKey": "access" },
            "targetbucket": "target",
            "secure": false,
            "path": "auto",
            "api": "s3v4",
            "arn": "arn:rustfs:replication:us-east-1:dep:target",
            "type": "replication",
            "bandwidthlimit": 1073741824i64,
            "replicationSync": true,
            "totalDowntime": 0,
            "lastOnline": "2024-01-01T00:00:00Z",
            "isOnline": true,
            "latency": { "curr": 0, "avg": 0, "max": 0 },
            "deploymentID": "dep",
            "edge": false,
            "edgeSyncBeforeExpiry": false,
            "offlineCount": 0
        });
        let request: RemoteTargetRequest = serde_json::from_value(body).expect("mc-shaped body should deserialize");
        let target = request
            .into_update_bucket_target(&[TargetUpdateOp::Sync, TargetUpdateOp::Bandwidth])
            .expect("non-creds update must not require the stripped secret");
        assert!(target.replication_sync);
        assert_eq!(target.bandwidth_limit, 1073741824);
    }

    #[test]
    fn update_body_requires_arn() {
        let body = serde_json::json!({
            "type": "replication",
            "replicationSync": true
        });
        let request: RemoteTargetRequest = serde_json::from_value(body).expect("body should deserialize");
        let err = request
            .into_update_bucket_target(&[TargetUpdateOp::Sync])
            .expect_err("update without arn must fail");
        assert!(err.to_string().contains("arn is required"), "unexpected error: {err}");
    }

    #[test]
    fn cluster_peer_plan_deduplicates_nodes_and_counts_unavailable_slots() {
        let peer = crate::admin::storage_api::runtime::PeerRestClient::new(
            rustfs_utils::XHost::try_from("127.0.0.1:9000".to_string()).expect("peer host should parse"),
            "node-a.example.com:9001".to_string(),
        );
        let slots = vec![Some(peer.clone()), Some(peer), None];

        let (peers, expected_node_count) = unique_replication_peers(&slots);

        assert_eq!(peers.len(), 1);
        assert_eq!(peers[0].grid_host, "node-a.example.com:9001");
        assert_eq!(expected_node_count, 3);
    }

    #[test]
    fn mrf_response_keeps_runtime_and_durable_truth_separate() {
        let mut stats = BucketStats::default();
        stats.replication_stats.provider_available = true;
        stats.replication_stats.cluster_complete = false;
        stats.replication_stats.observed_node_count = 2;
        stats.replication_stats.expected_node_count = 3;
        let target = stats.replication_stats.stats.entry("arn-a".to_string()).or_default();
        target.failed.count = 3;
        target.failed.size = 900;
        stats
            .replication_stats
            .q_stat
            .curr
            .now_count
            .store(4, std::sync::atomic::Ordering::Relaxed);
        stats
            .replication_stats
            .q_stat
            .curr
            .now_bytes
            .store(1200, std::sync::atomic::Ordering::Relaxed);
        stats.replication_stats.q_stat = stats.replication_stats.q_stat.snapshot();
        let durable = DurableMrfBacklog {
            available: true,
            entries: vec![
                MrfReplicateEntry {
                    bucket: "bucket-a".to_string(),
                    object: "object-a".to_string(),
                    version_id: None,
                    retry_count: 0,
                    size: 250,
                    op: MrfOpKind::Object,
                    force_delete: false,
                    delete_marker_version_id: None,
                    delete_marker: false,
                    delete_marker_mtime: None,
                    target_arns: vec!["arn-a".to_string(), "arn-durable-only".to_string()],
                    ..Default::default()
                },
                MrfReplicateEntry {
                    bucket: "other-bucket".to_string(),
                    object: "object-b".to_string(),
                    version_id: None,
                    retry_count: 0,
                    size: 999,
                    op: MrfOpKind::Object,
                    force_delete: false,
                    delete_marker_version_id: None,
                    delete_marker: false,
                    delete_marker_mtime: None,
                    target_arns: Vec::new(),
                    ..Default::default()
                },
            ],
        };

        let response = build_mrf_response("bucket-a".to_string(), &stats, &durable);
        let json = serde_json::to_value(response).expect("MRF response should serialize");

        assert_eq!(json["TotalFailedCount"], 3);
        assert_eq!(json["TotalFailedSize"], 900);
        assert_eq!(json["QueuedCount"], 4);
        assert_eq!(json["QueuedSize"], 1200);
        assert_eq!(json["DurableCount"], 1);
        assert_eq!(json["DurableSize"], 250);
        assert_eq!(json["RuntimeStatsAvailable"], true);
        assert_eq!(json["ClusterComplete"], false);
        assert_eq!(json["Targets"][0]["ObservationScope"], "partial_cluster");
        // The bare stream enumerates the durable backlog per object, so a
        // readable backlog advertises the enumerable API.
        assert_eq!(json["PerObjectEntriesAvailable"], true);
        assert_eq!(json["PerTargetDurableEntriesAvailable"], true);

        let targets = json["Targets"].as_array().expect("targets should serialize as an array");
        let target_a = targets
            .iter()
            .find(|target| target["ARN"] == "arn-a")
            .expect("runtime target should remain present");
        assert_eq!(target_a["FailedCount"], 3);
        assert_eq!(target_a["FailedSize"], 900);
        assert_eq!(target_a["DurableCount"], 1);
        assert_eq!(target_a["DurableSize"], 250);
        let target_durable_only = targets
            .iter()
            .find(|target| target["ARN"] == "arn-durable-only")
            .expect("durable-only target should be surfaced");
        assert_eq!(target_durable_only["FailedCount"], 0);
        assert_eq!(target_durable_only["FailedSize"], 0);
        assert_eq!(target_durable_only["DurableCount"], 1);
        assert_eq!(target_durable_only["DurableSize"], 250);
    }

    #[test]
    fn mrf_response_keeps_legacy_durable_entries_bucket_only() {
        let mut stats = BucketStats::default();
        stats.replication_stats.provider_available = true;
        stats.replication_stats.cluster_complete = true;
        stats.replication_stats.observed_node_count = 1;
        stats.replication_stats.expected_node_count = 1;
        let durable = DurableMrfBacklog {
            available: true,
            entries: vec![MrfReplicateEntry {
                bucket: "bucket-a".to_string(),
                object: "legacy-object".to_string(),
                version_id: None,
                retry_count: 0,
                size: 250,
                op: MrfOpKind::Object,
                force_delete: false,
                delete_marker_version_id: None,
                delete_marker: false,
                delete_marker_mtime: None,
                target_arns: Vec::new(),
                ..Default::default()
            }],
        };

        let response = build_mrf_response("bucket-a".to_string(), &stats, &durable);
        let json = serde_json::to_value(response).expect("MRF response should serialize");

        assert_eq!(json["DurableBacklogAvailable"], true);
        assert_eq!(json["DurableCount"], 1);
        assert_eq!(json["DurableSize"], 250);
        assert_eq!(json["PerTargetDurableEntriesAvailable"], false);
        assert_eq!(
            json["Targets"]
                .as_array()
                .expect("targets should serialize as an array")
                .len(),
            0
        );
    }

    #[test]
    fn mrf_response_distinguishes_unavailable_sources_from_valid_zero() {
        let unavailable = build_mrf_response("bucket-a".to_string(), &BucketStats::default(), &DurableMrfBacklog::default());
        let unavailable_json = serde_json::to_value(unavailable).expect("unavailable response should serialize");
        assert_eq!(unavailable_json["RuntimeStatsAvailable"], false);
        assert_eq!(unavailable_json["DurableBacklogAvailable"], false);

        let mut valid_empty_stats = BucketStats::default();
        valid_empty_stats.replication_stats.provider_available = true;
        valid_empty_stats.replication_stats.cluster_complete = true;
        valid_empty_stats.replication_stats.observed_node_count = 1;
        valid_empty_stats.replication_stats.expected_node_count = 1;
        let valid_empty = build_mrf_response(
            "bucket-a".to_string(),
            &valid_empty_stats,
            &DurableMrfBacklog {
                available: true,
                entries: Vec::new(),
            },
        );
        let valid_empty_json = serde_json::to_value(valid_empty).expect("valid empty response should serialize");
        assert_eq!(valid_empty_json["RuntimeStatsAvailable"], true);
        assert_eq!(valid_empty_json["DurableBacklogAvailable"], true);
        assert_eq!(valid_empty_json["TotalFailedCount"], 0);
        assert_eq!(valid_empty_json["DurableCount"], 0);
        assert_eq!(valid_empty_json["PerTargetDurableEntriesAvailable"], true);
        assert_eq!(valid_empty_json["Head405Retries"], 0);
    }

    #[test]
    fn mrf_response_serializes_head405_retries_separately_from_total_failed() {
        let mut stats = BucketStats::default();
        stats.replication_stats.provider_available = true;
        stats.replication_stats.cluster_complete = true;
        stats.replication_stats.observed_node_count = 1;
        stats.replication_stats.expected_node_count = 1;
        let target = stats.replication_stats.stats.entry("arn-a".to_string()).or_default();
        target.failed.count = 9;
        target.failed.size = 900;

        let zero_405 = build_mrf_response("bucket-a".to_string(), &stats, &DurableMrfBacklog::default());
        let zero_json = serde_json::to_value(zero_405).expect("MRF response should serialize");
        assert_eq!(zero_json["TotalFailedCount"], 9);
        assert_eq!(zero_json["Head405Retries"], 0);

        stats.replication_stats.head405_retries = 4;
        let nonzero_405 = build_mrf_response("bucket-a".to_string(), &stats, &DurableMrfBacklog::default());
        let nonzero_json = serde_json::to_value(nonzero_405).expect("MRF response should serialize");
        assert_eq!(nonzero_json["TotalFailedCount"], 9);
        assert_eq!(nonzero_json["Head405Retries"], 4);
    }

    fn sample_durable_backlog() -> DurableMrfBacklog {
        DurableMrfBacklog {
            available: true,
            entries: vec![
                MrfReplicateEntry {
                    bucket: "bucket-a".to_string(),
                    object: "object-a".to_string(),
                    version_id: Some(uuid::Uuid::from_u128(7)),
                    retry_count: 2,
                    size: 250,
                    op: MrfOpKind::Object,
                    target_arns: vec!["arn-a".to_string()],
                    ..Default::default()
                },
                MrfReplicateEntry {
                    bucket: "other-bucket".to_string(),
                    object: "object-b".to_string(),
                    version_id: None,
                    retry_count: 0,
                    size: 999,
                    op: MrfOpKind::Object,
                    target_arns: Vec::new(),
                    ..Default::default()
                },
            ],
        }
    }

    /// madmin's `BucketReplicationMRF` decodes the body one `ReplicationMRF`
    /// JSON document at a time; the default response must therefore be a bare
    /// document stream with madmin's exact json tags, not an envelope.
    #[test]
    fn mrf_stream_renders_bare_madmin_documents() {
        let durable = sample_durable_backlog();
        let response = build_mrf_response("bucket-a".to_string(), &BucketStats::default(), &durable);

        let (body, _) = render_mrf_backlog(&response, &durable, false).expect("stream body should serialize");
        let text = String::from_utf8(body).expect("body should be utf-8");
        let lines: Vec<&str> = text.lines().filter(|line| !line.trim().is_empty()).collect();

        // Only the entry matching the requested bucket is streamed.
        assert_eq!(lines.len(), 1, "expected one MRF document, got: {text}");
        let doc: serde_json::Value = serde_json::from_str(lines[0]).expect("each line should be a JSON document");
        assert_eq!(doc["bucket"], "bucket-a");
        assert_eq!(doc["object"], "object-a");
        assert_eq!(doc["versionId"], uuid::Uuid::from_u128(7).to_string());
        assert_eq!(doc["retryCount"], 2);
        // madmin `ReplicationMRF` has a `nodeName` tag; the durable backlog is
        // cluster-shared, so RustFS reports an empty node name.
        assert_eq!(doc["nodeName"], "");
        // The envelope keys must not leak into the stream: a `"Bucket"` key
        // would case-insensitively populate `ReplicationMRF.Bucket` and render
        // a phantom row in `mc replicate backlog`.
        assert!(doc.get("Bucket").is_none());
        assert!(doc.get("Targets").is_none());
    }

    /// An empty backlog must produce an empty body: madmin's decoder loop then
    /// terminates on io.EOF with zero rows instead of one phantom row.
    #[test]
    fn mrf_stream_renders_empty_body_for_no_entries() {
        let durable = DurableMrfBacklog {
            available: true,
            entries: Vec::new(),
        };
        let response = build_mrf_response("bucket-a".to_string(), &BucketStats::default(), &durable);

        let (body, _) = render_mrf_backlog(&response, &durable, false).expect("stream body should serialize");
        assert!(
            body.is_empty(),
            "empty backlog must serialize to an empty body, got: {}",
            String::from_utf8_lossy(&body)
        );
    }

    /// `?aggregate=true` (RustFS extension) keeps the enveloped counter shape.
    #[test]
    fn mrf_aggregate_envelope_retains_counters() {
        let durable = sample_durable_backlog();
        let response = build_mrf_response("bucket-a".to_string(), &BucketStats::default(), &durable);

        let (body, _) = render_mrf_backlog(&response, &durable, true).expect("aggregate body should serialize");
        let json: serde_json::Value = serde_json::from_slice(&body).expect("aggregate body should be one JSON object");
        assert_eq!(json["Bucket"], "bucket-a");
        assert_eq!(json["DurableCount"], 1);
        assert_eq!(json["DurableBacklogAvailable"], true);
        // The bare stream is an enumerable per-object API, so the aggregate
        // shell now truthfully advertises it whenever the backlog is readable.
        assert_eq!(json["PerObjectEntriesAvailable"], true);
    }

    /// The nil UUID is RustFS's in-memory null-version sentinel; the wire
    /// token is `null`, never the zero UUID (second review round).
    #[test]
    fn mrf_stream_maps_nil_version_to_null_token() {
        let durable = DurableMrfBacklog {
            available: true,
            entries: vec![MrfReplicateEntry {
                bucket: "bucket-a".to_string(),
                object: "null-version-object".to_string(),
                version_id: Some(uuid::Uuid::nil()),
                retry_count: 1,
                size: 10,
                op: MrfOpKind::Object,
                ..Default::default()
            }],
        };
        let response = build_mrf_response("bucket-a".to_string(), &BucketStats::default(), &durable);

        let (body, truncated) = render_mrf_backlog(&response, &durable, false).expect("stream body should serialize");
        assert!(!truncated);
        let doc: serde_json::Value =
            serde_json::from_str(String::from_utf8(body).expect("utf-8").lines().next().expect("one line"))
                .expect("line should be a JSON document");
        assert_eq!(doc["versionId"], "null");
    }

    /// The durable ledger is not bounded by the in-memory pending cap; the
    /// stream must stop at the documented bound and signal truncation
    /// (second review round).
    #[test]
    fn mrf_stream_truncates_at_the_documented_bound() {
        let entries = (0..super::REPLICATION_MRF_MAX_STREAM_ENTRIES + 1)
            .map(|index| MrfReplicateEntry {
                bucket: "bucket-a".to_string(),
                object: format!("object-{index}"),
                retry_count: 1,
                op: MrfOpKind::Object,
                ..Default::default()
            })
            .collect();
        let durable = DurableMrfBacklog {
            available: true,
            entries,
        };
        let response = build_mrf_response("bucket-a".to_string(), &BucketStats::default(), &durable);

        let (body, truncated) = render_mrf_backlog(&response, &durable, false).expect("stream body should serialize");
        assert!(truncated, "one entry past the bound must signal truncation");
        assert_eq!(
            String::from_utf8(body).expect("utf-8").lines().count(),
            super::REPLICATION_MRF_MAX_STREAM_ENTRIES
        );
        let error = super::ensure_complete_mrf_stream(truncated).expect_err("partial streams must not return 200");
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
    }

    #[test]
    fn test_extract_query_params_decodes_percent_encoded_values() {
        let uri: Uri = "/rustfs/admin/v3/list-remote-targets?bucket=foo%2Fbar&flag=a+b"
            .parse()
            .expect("uri should parse");
        let params = extract_query_params(&uri);

        assert_eq!(params.get("bucket"), Some(&"foo/bar".to_string()));
        assert_eq!(params.get("flag"), Some(&"a b".to_string()));
    }

    #[tokio::test]
    async fn tls_only_update_uses_legacy_endpoint_scheme_without_rewriting_connection() {
        let update = BucketTarget {
            skip_tls_verify: true,
            ..Default::default()
        };
        for (endpoint, secure) in [("https://remote.example:9000", false), ("http://remote.example:9000", true)] {
            let mut stored = BucketTarget {
                endpoint: endpoint.into(),
                secure,
                ..Default::default()
            };
            let result = super::apply_remote_target_update(&mut stored, &update, &[TargetUpdateOp::Tls]).await;
            if endpoint.starts_with("https://") {
                result.expect("the stored HTTPS origin permits a TLS update");
                assert!(stored.skip_tls_verify);
            } else {
                let err = result.expect_err("the stored HTTP origin forbids insecure TLS");
                assert!(err.to_string().contains("skipTlsVerify requires an HTTPS remote target"));
            }
            assert_eq!(stored.endpoint, endpoint);
            assert_eq!(stored.secure, secure);
        }
    }

    #[tokio::test]
    async fn combined_credentials_and_tls_check_only_the_stored_peer_identity() {
        let mut stored = BucketTarget {
            endpoint: "ordinary.example:9000".into(),
            ..Default::default()
        };
        let replacement = BucketTarget {
            endpoint: "peer.example:9000".into(),
            deployment_id: "peer-b".into(),
            secure: true,
            skip_tls_verify: true,
            ..Default::default()
        };
        let ops = [TargetUpdateOp::Credentials, TargetUpdateOp::Tls];
        super::apply_remote_target_update(&mut stored, &replacement, &ops)
            .await
            .expect("ordinary target can become a peer");
        assert_eq!(stored.deployment_id, "peer-b");
        assert!(stored.skip_tls_verify);

        for changes in [&ops[..], &[TargetUpdateOp::Tls][..], &[TargetUpdateOp::Credentials][..]] {
            let err = super::apply_remote_target_update(&mut stored, &BucketTarget::default(), changes)
                .await
                .expect_err("stored peer must remain protected");
            assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
            assert_eq!(stored.deployment_id, "peer-b");
            assert!(stored.skip_tls_verify);
        }
    }

    #[test]
    fn peer_connection_update_rejects_target_recording_a_peer_deployment_id() {
        let err = reject_site_replication_peer_connection_update(
            &BucketTarget {
                arn: "arn:rustfs:replication::peer-b:bucket".to_string(),
                endpoint: "10.0.0.2:9000".to_string(),
                deployment_id: "peer-b".to_string(),
                ..Default::default()
            },
            None,
        )
        .expect_err("a target recording a peer deployment id must not take a connection update");

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        let message = err.message().unwrap_or_default();
        assert!(message.contains("arn:rustfs:replication::peer-b:bucket"), "{message}");
        assert!(message.contains("deployment id peer-b"), "{message}");
        assert!(message.contains("site-replication edit"), "{message}");
    }

    #[test]
    fn peer_connection_update_rejects_target_whose_endpoint_is_a_peer() {
        let err = reject_site_replication_peer_connection_update(
            &BucketTarget {
                arn: "arn:rustfs:replication::peer-c:bucket".to_string(),
                endpoint: "10.0.0.3:9000".to_string(),
                ..Default::default()
            },
            Some("peer-c"),
        )
        .expect_err("a target whose endpoint is a peer must not take a connection update");

        let message = err.message().unwrap_or_default();
        assert!(message.contains("endpoint 10.0.0.3:9000 is site-replication peer peer-c"), "{message}");
    }

    #[test]
    fn peer_connection_update_allows_ordinary_targets() {
        reject_site_replication_peer_connection_update(
            &BucketTarget {
                arn: "arn:rustfs:replication::external:bucket".to_string(),
                endpoint: "s3.example.com".to_string(),
                deployment_id: "  ".to_string(),
                ..Default::default()
            },
            None,
        )
        .expect("a target outside the site topology accepts connection updates");
    }

    #[test]
    fn validate_remote_target_tls_settings_rejects_insecure_tls_for_http_targets() {
        let err = validate_remote_target_tls_settings(&BucketTarget {
            secure: false,
            skip_tls_verify: true,
            ..Default::default()
        })
        .expect_err("HTTP targets must reject skipTlsVerify");

        assert!(err.to_string().contains("skipTlsVerify requires an HTTPS remote target"));
    }

    #[test]
    fn validate_remote_target_tls_settings_rejects_custom_ca_for_http_targets() {
        let err = validate_remote_target_tls_settings(&BucketTarget {
            secure: false,
            ca_cert_pem: "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n".to_string(),
            ..Default::default()
        })
        .expect_err("HTTP targets must reject custom CA PEM");

        assert!(err.to_string().contains("caCertPem requires an HTTPS remote target"));
    }

    #[test]
    fn validate_remote_target_tls_settings_rejects_insecure_and_custom_ca_combination() {
        let err = validate_remote_target_tls_settings(&BucketTarget {
            secure: true,
            skip_tls_verify: true,
            ca_cert_pem: "-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n".to_string(),
            ..Default::default()
        })
        .expect_err("custom CA and insecure TLS must be mutually exclusive");

        assert!(
            err.to_string()
                .contains("skipTlsVerify and caCertPem cannot be enabled together")
        );
    }

    #[test]
    fn validate_remote_target_tls_settings_allows_https_insecure_without_custom_ca() {
        validate_remote_target_tls_settings(&BucketTarget {
            secure: true,
            skip_tls_verify: true,
            ..Default::default()
        })
        .expect("HTTPS targets should allow skipTlsVerify when no custom CA is configured");
    }

    #[test]
    fn remote_target_request_rejects_unknown_fields() {
        let mut request = valid_remote_target_request();
        request["unexpected"] = serde_json::json!(true);

        let err = match serde_json::from_value::<RemoteTargetRequest>(request) {
            Ok(_) => panic!("remote target request should reject unknown fields"),
            Err(err) => err,
        };

        assert!(err.to_string().contains("unknown field"));
    }

    #[test]
    fn remote_target_request_rejects_missing_credentials() {
        // Credentials may be absent at the serde layer (partial update bodies omit
        // them), but the create path must still reject their absence.
        let mut request = valid_remote_target_request();
        request
            .as_object_mut()
            .expect("request should be an object")
            .remove("credentials");

        let request: RemoteTargetRequest = serde_json::from_value(request).expect("body without credentials should deserialize");
        let err = request
            .into_bucket_target()
            .expect_err("create without credentials must fail");
        assert!(err.to_string().contains("credentials.accessKey is required"), "unexpected error: {err}");
    }

    #[test]
    fn remote_target_request_rejects_empty_secret_key() {
        let mut request = valid_remote_target_request();
        request["credentials"]["secretKey"] = serde_json::json!("");
        let request: RemoteTargetRequest =
            serde_json::from_value(request).expect("request should deserialize before semantic validation");

        let err = match request.into_bucket_target() {
            Ok(_) => panic!("empty secret key should fail semantic validation"),
            Err(err) => err,
        };

        assert!(err.to_string().contains("credentials.secretKey is required"));
    }

    #[test]
    fn remote_target_credentials_expiration_json_remains_rfc3339() {
        let credentials: RemoteTargetCredentialsRequest = serde_json::from_value(serde_json::json!({
            "accessKey": "access",
            "secretKey": "secret",
            "expiration": "2026-01-01T00:00:00Z"
        }))
        .expect("credentials expiration should deserialize from RFC3339 JSON");
        let credentials = crate::admin::storage_api::bucket::target::Credentials::from(credentials);
        let expiration = credentials.expiration.expect("expiration should be preserved");

        assert_eq!(
            serde_json::to_value(expiration).expect("expiration should serialize to JSON"),
            serde_json::json!("2026-01-01T00:00:00Z")
        );
    }

    #[test]
    fn remote_target_request_rejects_unimplemented_fields() {
        for (field, value) in [
            ("api", serde_json::json!("s3v2")),
            ("edge", serde_json::json!(true)),
            ("edgeSyncBeforeExpiry", serde_json::json!(true)),
        ] {
            let mut request = valid_remote_target_request();
            request[field] = value;
            let request: RemoteTargetRequest =
                serde_json::from_value(request).expect("unsupported field should still deserialize");
            let err = request
                .into_bucket_target()
                .expect_err("unimplemented remote target fields must not be persisted");

            assert!(err.to_string().contains(field));
            assert!(err.to_string().contains("not supported by this RustFS version"));
        }
    }

    #[test]
    fn remote_target_request_accepts_temporary_credentials() {
        let mut request = valid_remote_target_request();
        request["credentials"]["sessionToken"] = serde_json::json!("session-token");
        request["credentials"]["expiration"] = serde_json::json!("2099-01-01T00:00:00Z");

        let target = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("temporary credentials should deserialize")
            .into_bucket_target()
            .expect("unexpired temporary credentials should be accepted");
        let credentials = target.credentials.expect("credentials should be preserved");

        assert_eq!(credentials.session_token.as_deref(), Some("session-token"));
        assert_eq!(
            serde_json::to_value(credentials.expiration.expect("expiration should be preserved"))
                .expect("expiration should serialize"),
            serde_json::json!("2099-01-01T00:00:00Z")
        );
        for field in ["credentials.sessionToken", "credentials.expiration"] {
            assert!(REMOTE_TARGET_WRITABLE_FIELDS.contains(&field));
        }
    }

    #[test]
    fn remote_target_request_accepts_session_token_without_expiration() {
        let mut request = valid_remote_target_request();
        request["credentials"]["session_token"] = serde_json::json!("session-token");

        let target = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("temporary credentials should deserialize")
            .into_bucket_target()
            .expect("a session token without a reported expiration should remain compatible");

        assert_eq!(
            target
                .credentials
                .as_ref()
                .and_then(|credentials| credentials.session_token.as_deref()),
            Some("session-token")
        );
        assert!(target.credentials.and_then(|credentials| credentials.expiration).is_none());
    }

    #[test]
    fn remote_target_request_rejects_expiration_without_session_token() {
        let mut request = valid_remote_target_request();
        request["credentials"]["expiration"] = serde_json::json!("2099-01-01T00:00:00Z");

        let err = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("request should deserialize")
            .into_bucket_target()
            .expect_err("an expiring credential bundle requires a session token");

        assert!(
            err.to_string()
                .contains("credentials.expiration requires credentials.session_token")
        );
    }

    #[test]
    fn remote_target_request_rejects_expired_temporary_credentials_without_leaking_secrets() {
        let mut request = valid_remote_target_request();
        request["credentials"]["secretKey"] = serde_json::json!("secret-must-not-leak");
        request["credentials"]["sessionToken"] = serde_json::json!("session-token-must-not-leak");
        request["credentials"]["expiration"] = serde_json::json!("2000-01-01T00:00:00Z");

        let err = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("request should deserialize")
            .into_bucket_target()
            .expect_err("expired credentials must fail before persistence");
        let message = err.to_string();

        assert!(message.contains("credentials.expiration must be in the future"));
        assert!(!message.contains("secret-must-not-leak"));
        assert!(!message.contains("session-token-must-not-leak"));
    }

    #[test]
    fn remote_target_request_accepts_real_madmin_add_marshal() {
        let request: RemoteTargetRequest =
            serde_json::from_str(MADMIN_REPLICATE_ADD_BODY).expect("real mc replicate add body should deserialize");
        let target = request
            .into_bucket_target()
            .expect("real mc replicate add body must be accepted");

        assert_eq!(target.endpoint, "192.168.1.10:9000");
        assert_eq!(target.target_bucket, "target");
        assert_eq!(target.health_check_duration, std::time::Duration::from_secs(60));
        let credentials = target.credentials.expect("credentials should be present");
        assert_eq!(credentials.access_key, "access");
        assert_eq!(credentials.secret_key, "secret");
        assert!(
            credentials.expiration.is_none(),
            "Go zero-value expiration is an unset sentinel and must not be persisted"
        );
    }

    #[test]
    fn remote_target_request_accepts_madmin_v4_insecure_tls() {
        // madmin-go v4 BucketTarget has an untagged `InsecureTLS bool `json:"insecureTLS"``
        // field (no `omitempty`), so Terraform/OpenTofu providers and newer mc
        // clients always send `"insecureTLS":false` or `"insecureTLS":true`.
        let v4_http_create = r#"{"sourcebucket":"","endpoint":"192.168.1.10:9000","credentials":{"accessKey":"access","secretKey":"secret","expiration":"0001-01-01T00:00:00Z"},"targetbucket":"target","secure":false,"path":"auto","api":"s3v4","type":"replication","replicationSync":false,"healthCheckDuration":60000000000,"disableProxy":false,"resetBeforeDate":"0001-01-01T00:00:00Z","totalDowntime":0,"lastOnline":"0001-01-01T00:00:00Z","isOnline":false,"latency":{"curr":0,"avg":0,"max":0},"edge":false,"edgeSyncBeforeExpiry":false,"offlineCount":0,"insecureTLS":false}"#;
        let target = serde_json::from_str::<RemoteTargetRequest>(v4_http_create)
            .expect("madmin-go v4 BucketTarget with insecureTLS=false must deserialize")
            .into_bucket_target()
            .expect("madmin-go v4 create payload must pass semantic validation");
        validate_remote_target_tls_settings(&target).expect("insecureTLS=false on HTTP target must pass TLS validation");
        assert!(!target.skip_tls_verify);

        let mut https_request = valid_remote_target_request();
        https_request["insecureTLS"] = serde_json::json!(true);
        let https_target = serde_json::from_value::<RemoteTargetRequest>(https_request)
            .expect("madmin-go v4 insecureTLS=true should deserialize")
            .into_bucket_target()
            .expect("HTTPS target with insecureTLS=true should convert");
        validate_remote_target_tls_settings(&https_target).expect("HTTPS target with insecureTLS=true must pass TLS validation");
        assert!(https_target.skip_tls_verify);

        let mut http_insecure_request = valid_remote_target_request();
        http_insecure_request["secure"] = serde_json::json!(false);
        http_insecure_request["insecureTLS"] = serde_json::json!(true);
        let http_insecure_target = serde_json::from_value::<RemoteTargetRequest>(http_insecure_request)
            .expect("insecureTLS=true should deserialize before TLS validation")
            .into_bucket_target()
            .expect("target conversion precedes TLS validation");
        let err = validate_remote_target_tls_settings(&http_insecure_target)
            .expect_err("HTTP target must still reject insecureTLS=true");
        assert!(err.to_string().contains("skipTlsVerify requires an HTTPS remote target"));

        // Reject ambiguous payloads that specify both field names at once.
        let mut conflicting = valid_remote_target_request();
        conflicting["skipTlsVerify"] = serde_json::json!(true);
        conflicting["insecureTLS"] = serde_json::json!(false);
        assert!(
            serde_json::from_value::<RemoteTargetRequest>(conflicting).is_err(),
            "conflicting skipTlsVerify and insecureTLS keys must be rejected"
        );

        // madmin-go v4 `UpdateRemoteTarget(..., InsecureTLSUpdateType)` sends `?update=true&tls=true`.
        let update_body = serde_json::json!({
            "arn": "arn:rustfs:replication:us-east-1:dep:target",
            "type": "replication",
            "insecureTLS": true
        });
        let updated = serde_json::from_value::<RemoteTargetRequest>(update_body)
            .expect("tls-only update body should deserialize")
            .into_update_bucket_target(&[TargetUpdateOp::Tls])
            .expect("tls-only update must not require credentials");
        assert!(updated.skip_tls_verify);
    }

    #[test]
    fn remote_target_request_accepts_go_zero_time_expiration_offset_forms() {
        // Go marshals the zero time.Time as 0001-01-01T00:00:00Z, but a body
        // that re-encoded the same instant with an offset is equally "unset".
        for expiration in ["0001-01-01T00:00:00Z", "0001-01-01T08:00:00+08:00"] {
            let mut request = valid_remote_target_request();
            request["credentials"]["expiration"] = serde_json::json!(expiration);
            let request: RemoteTargetRequest = serde_json::from_value(request).expect("request should deserialize");
            request
                .into_bucket_target()
                .unwrap_or_else(|err| panic!("zero-value expiration {expiration} must be accepted: {err}"));
        }
    }

    #[test]
    fn remote_target_update_accepts_madmin_clone_round_trip() {
        let request: RemoteTargetRequest =
            serde_json::from_str(MADMIN_REPLICATE_UPDATE_BODY).expect("mc replicate update body should deserialize");
        let target = request
            .into_update_bucket_target(&[TargetUpdateOp::Sync])
            .expect("mc replicate update round-trip body must be accepted");

        assert!(target.replication_sync);
        assert_eq!(
            target.latency.curr,
            std::time::Duration::ZERO,
            "nanosecond latency echoed back by mc must not be persisted as milliseconds"
        );
    }

    #[tokio::test]
    async fn madmin_v4_credential_rotation_preserves_listed_tls_setting() {
        #[derive(serde::Deserialize)]
        struct V4Target {
            #[serde(rename = "insecureTLS", default)]
            insecure_tls: bool,
        }

        for insecure in [true, false] {
            let mut create = valid_remote_target_request();
            create["insecureTLS"] = insecure.into();
            let mut stored = serde_json::from_value::<RemoteTargetRequest>(create)
                .expect("decode v4 create")
                .into_bucket_target()
                .expect("create HTTPS target");
            stored.arn = "arn:rustfs:replication:us-east-1:dep:target".into();
            validate_remote_target_tls_settings(&stored).expect("valid initial TLS settings");
            let listed = super::remote_target_admin_json(&stored.redacted_credentials()).expect("list target");
            assert_eq!(listed["skipTlsVerify"], insecure);
            let v4: V4Target = serde_json::from_value(listed.clone()).expect("read v4 list response");
            let mut rotation = valid_remote_target_request();
            rotation["arn"] = listed["arn"].clone();
            rotation["credentials"]["secretKey"] = "rotated".into();
            rotation["insecureTLS"] = v4.insecure_tls.into();
            let ops = [TargetUpdateOp::Credentials];
            let update = serde_json::from_value::<RemoteTargetRequest>(rotation)
                .expect("decode v4 credentials update")
                .into_update_bucket_target(&ops)
                .expect("validate replacement credentials");
            super::apply_remote_target_update(&mut stored, &update, &ops)
                .await
                .expect("rotate credentials");
            assert_eq!(stored.skip_tls_verify, insecure);
            assert_eq!(stored.credentials.as_ref().expect("rotated credentials").secret_key, "rotated");
            assert_eq!(listed["insecureTLS"], insecure);
            assert!(
                serde_json::to_value(&stored)
                    .expect("persist target")
                    .get("insecureTLS")
                    .is_none()
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn remote_target_tls_flags_must_be_unambiguous(
            legacy: bool,
            v4: bool,
            invalid in proptest::sample::select(vec![serde_json::Value::Null, 1.into(), "true".into(), serde_json::json!([])]),
        ) {
            let mut body = valid_remote_target_request();
            body["skipTlsVerify"] = legacy.into();
            body["insecureTLS"] = v4.into();
            let decoded = serde_json::from_value::<RemoteTargetRequest>(body);
            proptest::prop_assert_eq!(decoded.is_ok(), legacy == v4);
            if let Ok(request) = decoded {
                proptest::prop_assert_eq!(request.into_bucket_target().expect("matching TLS fields").skip_tls_verify, legacy);
            }
            for key in ["skipTlsVerify", "insecureTLS"] {
                let mut malformed = valid_remote_target_request();
                malformed[key] = invalid.clone();
                proptest::prop_assert!(serde_json::from_value::<RemoteTargetRequest>(malformed).is_err());
            }
        }
    }

    #[test]
    fn non_credential_update_accepts_redacted_temporary_credential_round_trip() {
        // list-remote-targets redacts both the secret and session token but
        // intentionally retains the non-secret expiration. mc echoes that
        // shape on a sync-only update; the credentials group is not applied.
        let body = serde_json::json!({
            "endpoint": "192.168.1.10:9000",
            "credentials": {
                "accessKey": "access",
                "expiration": "2099-01-01T00:00:00Z"
            },
            "targetbucket": "target",
            "arn": "arn:rustfs:replication:us-east-1:dep:target",
            "type": "replication",
            "replicationSync": true
        });

        let target = serde_json::from_value::<RemoteTargetRequest>(body)
            .expect("redacted mc round-trip should deserialize")
            .into_update_bucket_target(&[TargetUpdateOp::Sync])
            .expect("a sync-only update must ignore the redacted credential group");

        assert!(target.replication_sync);
        assert!(target.credentials.and_then(|credentials| credentials.expiration).is_some());
    }

    #[test]
    fn remote_target_request_ignores_client_supplied_latency() {
        // Latency is a server-measured runtime stat; mc echoes the
        // list-remote-targets nanosecond values back on update, while the
        // request parser historically read them as milliseconds (1e6 blow-up).
        let mut request = valid_remote_target_request();
        request["latency"] = serde_json::json!({
            "curr": 60_000_000_000u64,
            "avg": 45_000_000_000u64,
            "max": 90_000_000_000u64
        });

        let target = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("request should deserialize")
            .into_bucket_target()
            .expect("request should pass semantic validation");

        assert_eq!(target.latency.curr, std::time::Duration::ZERO);
        assert_eq!(target.latency.avg, std::time::Duration::ZERO);
        assert_eq!(target.latency.max, std::time::Duration::ZERO);
    }

    #[test]
    fn remote_target_request_accepts_static_credentials_and_supported_api() {
        let mut request = valid_remote_target_request();
        request["api"] = serde_json::json!("s3v4");
        request["secure"] = serde_json::json!(true);
        request["caCertPem"] = serde_json::json!("-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n");
        request["credentials"]["session_token"] = serde_json::json!("");

        let target = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("supported remote target request should deserialize")
            .into_bucket_target()
            .expect("static credentials, SigV4 and custom CA should remain supported");

        assert_eq!(target.api, SUPPORTED_REMOTE_TARGET_API);
        assert_eq!(
            target
                .credentials
                .as_ref()
                .and_then(|credentials| credentials.session_token.as_deref()),
            Some("")
        );
        assert!(!target.ca_cert_pem.is_empty());
    }

    #[test]
    fn remote_target_request_accepts_go_duration_wire_values() {
        // `mc replicate add` defaults `--healthcheck-seconds` to 60; madmin
        // serializes Go `time.Duration` fields as nanosecond integers.
        let mut request = valid_remote_target_request();
        request["healthCheckDuration"] = serde_json::json!(60_000_000_000u64);
        request["totalDowntime"] = serde_json::json!(90_000_000_000u64);

        let target = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("madmin-shaped request should deserialize")
            .into_bucket_target()
            .expect("mc default healthCheckDuration must be accepted");

        assert_eq!(target.health_check_duration, std::time::Duration::from_secs(60));
        assert_eq!(target.total_downtime, std::time::Duration::from_secs(90));
    }

    #[test]
    fn remote_target_request_accepts_legacy_seconds_health_check() {
        // Older RustFS clients sent these duration fields as plain seconds.
        let mut request = valid_remote_target_request();
        request["healthCheckDuration"] = serde_json::json!(60);

        let target = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("request should deserialize")
            .into_bucket_target()
            .expect("legacy seconds healthCheckDuration must be accepted");

        assert_eq!(target.health_check_duration, std::time::Duration::from_secs(60));
    }

    #[test]
    fn list_remote_targets_response_encodes_go_durations_as_nanoseconds() {
        // madmin (and therefore mc) decode healthCheckDuration/totalDowntime
        // as Go time.Duration nanoseconds; the persisted format stays seconds.
        let target = BucketTarget {
            endpoint: "192.168.1.10:9000".to_string(),
            target_bucket: "target".to_string(),
            health_check_duration: std::time::Duration::from_secs(60),
            total_downtime: std::time::Duration::from_secs(90),
            latency: LatencyStat {
                curr: std::time::Duration::from_millis(12),
                avg: std::time::Duration::from_millis(34),
                max: std::time::Duration::from_millis(250),
            },
            ..Default::default()
        };

        let value = super::remote_target_admin_json(&target).expect("admin response should serialize");

        assert_eq!(value["healthCheckDuration"], 60_000_000_000u64);
        assert_eq!(value["totalDowntime"], 90_000_000_000u64);
        assert_eq!(value["latency"]["curr"], 12_000_000u64);
        assert_eq!(value["latency"]["avg"], 34_000_000u64);
        assert_eq!(value["latency"]["max"], 250_000_000u64);
        // Persistence keeps seconds/milliseconds: the response path must not
        // leak into it.
        let persisted = serde_json::to_value(&target).expect("persisted form should serialize");
        assert_eq!(persisted["healthCheckDuration"], 60);
        assert_eq!(persisted["totalDowntime"], 90);
        assert_eq!(persisted["latency"]["curr"], 12);
        assert_eq!(persisted["latency"]["avg"], 34);
        assert_eq!(persisted["latency"]["max"], 250);
    }

    #[test]
    fn list_remote_targets_response_uses_madmin_key_names() {
        // madmin-go v3.0.109 BucketTarget JSON tags are `bandwidthlimit`,
        // `storageclass`, `resetID`, `deploymentID`, and
        // `credentials.sessionToken` (backlog#1951); the persisted snake_case
        // keys decode to zero values in mc, blanking the bandwidth and
        // reset-id columns of `mc replicate ls`.
        let target = BucketTarget {
            endpoint: "192.168.1.10:9000".to_string(),
            target_bucket: "target".to_string(),
            credentials: Some(TargetCredentials {
                access_key: "access".to_string(),
                secret_key: String::new(),
                session_token: Some("session-token".to_string()),
                expiration: None,
            }),
            bandwidth_limit: 107_374_182_400,
            storage_class: "STANDARD".to_string(),
            reset_id: "reset-123".to_string(),
            deployment_id: "deploy-456".to_string(),
            ..Default::default()
        };

        let value = super::remote_target_admin_json(&target).expect("admin response should serialize");

        assert_eq!(value["bandwidthlimit"], 107_374_182_400i64);
        assert_eq!(value["storageclass"], "STANDARD");
        assert_eq!(value["resetID"], "reset-123");
        assert_eq!(value["deploymentID"], "deploy-456");
        assert_eq!(value["credentials"]["sessionToken"], "session-token");
        // The madmin keys replace the snake_case ones rather than duplicating
        // them next to each other.
        for stale in ["bandwidth_limit", "bandwidth", "storage_class", "reset_id", "deployment_id"] {
            assert!(value.get(stale).is_none(), "admin response must not carry `{stale}`");
        }
        assert!(value["credentials"].get("session_token").is_none());
    }

    /// Decode-side mirror of madmin-go v3.0.109 `BucketTarget`/`Credentials`
    /// (`bucket-targets.go`): the exact `json:"..."` tags mc's `encoding/json`
    /// looks fields up under. Unknown keys are ignored like Go does, and a
    /// missing key leaves the Go zero value, which is exactly how a misnamed
    /// key turns into a blank column in `mc replicate ls`.
    #[derive(Debug, Default, serde::Deserialize)]
    #[serde(default)]
    struct MadminBucketTarget {
        sourcebucket: String,
        endpoint: String,
        credentials: Option<MadminCredentials>,
        targetbucket: String,
        arn: String,
        bandwidthlimit: i64,
        #[serde(rename = "replicationSync")]
        replication_sync: bool,
        storageclass: String,
        #[serde(rename = "healthCheckDuration")]
        health_check_duration: i64,
        #[serde(rename = "resetID")]
        reset_id: String,
        #[serde(rename = "totalDowntime")]
        total_downtime: i64,
        #[serde(rename = "deploymentID")]
        deployment_id: String,
    }

    #[derive(Debug, Default, serde::Deserialize)]
    #[serde(default)]
    struct MadminCredentials {
        #[serde(rename = "accessKey")]
        access_key: String,
        #[serde(rename = "secretKey")]
        secret_key: String,
        #[serde(rename = "sessionToken")]
        session_token: String,
    }

    #[test]
    fn list_remote_targets_response_decodes_through_madmin_tags() {
        // Regression for the review on backlog#1951: the response must decode
        // a nonzero bandwidth limit through madmin's `bandwidthlimit` tag (not
        // `bandwidth`, which Go would silently drop as an unknown key).
        let target = BucketTarget {
            source_bucket: "src".to_string(),
            endpoint: "192.168.1.10:9000".to_string(),
            target_bucket: "target".to_string(),
            arn: "arn:rustfs:replication:us-east-1:dep:target".to_string(),
            credentials: Some(TargetCredentials {
                access_key: "access".to_string(),
                secret_key: String::new(),
                session_token: Some("session-token".to_string()),
                expiration: None,
            }),
            bandwidth_limit: 1_073_741_824,
            replication_sync: true,
            storage_class: "STANDARD".to_string(),
            health_check_duration: std::time::Duration::from_secs(60),
            reset_id: "reset-123".to_string(),
            total_downtime: std::time::Duration::from_secs(90),
            deployment_id: "deploy-456".to_string(),
            ..Default::default()
        };

        let wire = serde_json::to_string(&super::remote_target_admin_json(&target).expect("admin response should serialize"))
            .expect("admin response should encode");
        let decoded: MadminBucketTarget = serde_json::from_str(&wire).expect("madmin-shaped decode must succeed");

        assert_eq!(decoded.bandwidthlimit, 1_073_741_824, "mc must see the nonzero bandwidth limit");
        assert_eq!(decoded.sourcebucket, "src");
        assert_eq!(decoded.endpoint, "192.168.1.10:9000");
        assert_eq!(decoded.targetbucket, "target");
        assert_eq!(decoded.arn, "arn:rustfs:replication:us-east-1:dep:target");
        assert!(decoded.replication_sync);
        assert_eq!(decoded.storageclass, "STANDARD");
        assert_eq!(decoded.health_check_duration, 60_000_000_000);
        assert_eq!(decoded.reset_id, "reset-123");
        assert_eq!(decoded.total_downtime, 90_000_000_000);
        assert_eq!(decoded.deployment_id, "deploy-456");
        let credentials = decoded.credentials.expect("credentials must decode");
        assert_eq!(credentials.access_key, "access");
        assert_eq!(credentials.secret_key, "");
        assert_eq!(credentials.session_token, "session-token");
    }

    #[test]
    fn remote_target_admin_json_latency_round_trips_through_go_duration() {
        // Round trip: a madmin reader decodes the latency values as Go
        // time.Duration nanoseconds — decoding must recover the exact
        // durations the server reported.
        let target = BucketTarget {
            latency: LatencyStat {
                curr: std::time::Duration::from_micros(1_500),
                avg: std::time::Duration::from_millis(87),
                max: std::time::Duration::from_secs(2),
            },
            ..Default::default()
        };

        let value = super::remote_target_admin_json(&target).expect("admin response should serialize");

        for (field, expected) in [
            ("curr", target.latency.curr),
            ("avg", target.latency.avg),
            ("max", target.latency.max),
        ] {
            let nanos = value["latency"][field].as_u64().expect("latency field must be a u64");
            assert_eq!(std::time::Duration::from_nanos(nanos), expected, "latency.{field} must round-trip");
        }
    }

    #[test]
    fn remote_target_health_check_duration_is_declared_writable() {
        assert!(REMOTE_TARGET_WRITABLE_FIELDS.contains(&"healthCheckDuration"));
        assert!(!REMOTE_TARGET_UNSUPPORTED_FIELDS.contains(&"healthCheckDuration"));
    }

    #[test]
    fn remote_target_disable_proxy_is_declared_writable_edge_stays_unsupported() {
        assert!(REMOTE_TARGET_WRITABLE_FIELDS.contains(&"disableProxy"));
        assert!(!REMOTE_TARGET_UNSUPPORTED_FIELDS.contains(&"disableProxy"));
        // edge sync has no implementation behind it — it must stay rejected.
        assert!(REMOTE_TARGET_UNSUPPORTED_FIELDS.contains(&"edge"));
        assert!(REMOTE_TARGET_UNSUPPORTED_FIELDS.contains(&"edgeSyncBeforeExpiry"));
    }

    #[test]
    fn remote_target_create_accepts_disable_proxy() {
        let mut request = valid_remote_target_request();
        request["disableProxy"] = serde_json::json!(true);

        let target = serde_json::from_value::<RemoteTargetRequest>(request)
            .expect("request should deserialize")
            .into_bucket_target()
            .expect("disableProxy is a supported per-target read-proxy opt-out");

        assert!(target.disable_proxy);
    }

    #[test]
    fn update_body_with_proxy_op_toggles_disable_proxy_without_credentials() {
        // Mirrors the other partial-update groups: a proxy-only update body may
        // omit the connection fields entirely.
        let body = serde_json::json!({
            "arn": "arn:rustfs:replication:us-east-1:dep:target",
            "type": "replication",
            "disableProxy": true
        });
        let request: RemoteTargetRequest = serde_json::from_value(body).expect("partial update body should deserialize");
        let target = request
            .into_update_bucket_target(&[TargetUpdateOp::Proxy])
            .expect("proxy-only update must not require credentials");
        assert!(target.disable_proxy);
    }

    #[test]
    fn remote_target_capability_fields_do_not_overlap() {
        assert!(
            REMOTE_TARGET_READ_ONLY_HISTORICAL_FIELDS.is_empty(),
            "v4 must not retain writable temporary-credential fields as historical-only"
        );
        for field in REMOTE_TARGET_READ_ONLY_HISTORICAL_FIELDS {
            assert!(
                !REMOTE_TARGET_WRITABLE_FIELDS.contains(field),
                "remote target field {field} cannot be both historical-only and writable"
            );
            assert!(
                !REMOTE_TARGET_UNSUPPORTED_FIELDS.contains(field),
                "remote target field {field} cannot be both historical-only and unsupported"
            );
        }

        for field in REMOTE_TARGET_UNSUPPORTED_FIELDS {
            assert!(
                !REMOTE_TARGET_WRITABLE_FIELDS.contains(field),
                "remote target field {field} cannot be both writable and unsupported"
            );
        }
    }

    #[test]
    fn remote_target_request_converts_to_bucket_target() {
        let target = serde_json::from_value::<RemoteTargetRequest>(valid_remote_target_request())
            .expect("request should deserialize")
            .into_bucket_target()
            .expect("request should pass semantic validation");

        assert_eq!(target.endpoint, "192.168.1.10:9000");
        assert_eq!(target.target_bucket, "target");
        assert!(target.secure);
        assert_eq!(target.credentials.expect("credentials should be present").access_key, "access");
    }

    fn sample_diff_entries() -> Vec<ReplicationDiffEntry> {
        vec![
            ReplicationDiffEntry {
                object: "a.txt".to_string(),
                version_id: Some("v1".to_string()),
                size: 42,
                is_delete_marker: false,
                replication_status: "PENDING".to_string(),
                last_modified: Some("2026-01-01T00:00:00Z".to_string()),
            },
            ReplicationDiffEntry {
                object: "b.txt".to_string(),
                version_id: None,
                size: 0,
                is_delete_marker: true,
                replication_status: "FAILED".to_string(),
                last_modified: None,
            },
        ]
    }

    #[test]
    fn replication_diff_stream_emits_bare_madmin_diff_info_documents() {
        let data = render_replication_diff(sample_diff_entries(), true, 2, false).expect("stream must render");
        let text = std::str::from_utf8(&data).expect("stream must be utf-8");

        // madmin decodes the body with a json.Decoder loop over DiffInfo — one
        // bare document per entry, no envelope keys anywhere in the stream.
        let lines: Vec<serde_json::Value> = text
            .lines()
            .map(|line| serde_json::from_str(line).expect("each line must be a JSON document"))
            .collect();
        assert_eq!(lines.len(), 2);
        assert_eq!(lines[0]["object"], "a.txt");
        assert_eq!(lines[0]["versionId"], "v1");
        assert_eq!(lines[0]["rStatus"], "PENDING");
        assert_eq!(lines[0]["deletemarker"], false);
        assert_eq!(lines[0]["lastModified"], "2026-01-01T00:00:00Z");
        assert_eq!(lines[1]["object"], "b.txt");
        assert_eq!(lines[1]["deletemarker"], true);
        assert_eq!(lines[1]["rStatus"], "FAILED");
        for line in &lines {
            assert!(line.get("Entries").is_none());
            assert!(line.get("IsTruncated").is_none());
            assert!(line.get("ScannedVersions").is_none());
        }
    }

    #[test]
    fn replication_diff_stream_renders_empty_body_for_no_entries() {
        let data = render_replication_diff(Vec::new(), false, 0, false).expect("stream must render");
        // An empty body makes madmin's json.Decoder loop end immediately with
        // io.EOF — zero rows, not one phantom empty row.
        assert!(data.is_empty());
    }

    #[test]
    fn replication_diff_aggregate_keeps_enveloped_extension_shape() {
        let data = render_replication_diff(sample_diff_entries(), true, 7, true).expect("aggregate must render");
        let payload: serde_json::Value = serde_json::from_slice(&data).expect("aggregate must be one JSON object");

        assert_eq!(payload["Entries"].as_array().map(Vec::len), Some(2));
        assert_eq!(payload["Entries"][0]["object"], "a.txt");
        assert_eq!(payload["IsTruncated"], true);
        assert_eq!(payload["ScannedVersions"], 7);
    }
}

#[cfg(test)]
mod target_repair_tests {
    use super::*;
    use crate::admin::runtime_sources::publish_test_app_context;
    use crate::admin::storage_api::bucket::metadata::{BUCKET_VERSIONING_CONFIG, OBJECT_LOCK_CONFIG};
    use crate::admin::storage_api::bucket::target::BucketTargets;
    use http::Extensions;
    use http_body_util::BodyExt as _;
    use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;
    use tracing::instrument::WithSubscriber as _;

    const ACCESS_KEY: &str = "TARGETREPAIRROOT";
    const SECRET_KEY: &str = "targetRepairRootSecret123";
    const BUCKET: &str = "target-repair";
    const BAD_TARGETS: &[u8] = b"unreadable-targets";
    const TARGET_REPAIR_ENV: [(&str, Option<&str>); 3] = [
        ("NO_PROXY", Some("*")),
        ("no_proxy", Some("*")),
        ("RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET", Some("true")),
    ];

    struct RemoteTargetServer {
        endpoint: String,
        task: tokio::task::JoinHandle<()>,
        next_request: Arc<std::sync::Mutex<Option<RequestPause>>>,
    }

    /// How the remote bucket answers a GetObjectLockConfiguration request.
    #[derive(Clone, Copy)]
    enum RemoteObjectLock {
        Enabled,
        NotConfigured,
        AccessDenied,
    }

    struct RequestPause {
        reached: oneshot::Sender<()>,
        release: oneshot::Receiver<()>,
    }

    static REMOVAL_PAUSE: std::sync::Mutex<Option<(String, RequestPause)>> = std::sync::Mutex::new(None);

    pub(super) async fn pause_target_removal(bucket: &str) {
        let pause = {
            let mut pending = REMOVAL_PAUSE.lock().expect("removal pause lock");
            if pending.as_ref().is_some_and(|(expected, _)| expected == bucket) {
                pending.take().map(|(_, pause)| pause)
            } else {
                None
            }
        };
        if let Some(pause) = pause {
            pause.reached.send(()).expect("observe removal before cancellation");
            pause.release.await.expect("release removal cancellation");
        }
    }

    impl Drop for RemoteTargetServer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl RemoteTargetServer {
        /// A remote bucket that must never be asked for its Object Lock
        /// configuration: such a request fails the validation that sent it.
        async fn start() -> Self {
            Self::start_answering(None).await
        }

        async fn start_with_object_lock(object_lock: RemoteObjectLock) -> Self {
            Self::start_answering(Some(object_lock)).await
        }

        async fn start_answering(object_lock: Option<RemoteObjectLock>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind remote target");
            let endpoint = listener.local_addr().expect("remote target address").to_string();
            let next_request = Arc::new(std::sync::Mutex::new(None::<RequestPause>));
            let request_pause = Arc::clone(&next_request);
            let task = tokio::spawn(async move {
                loop {
                    let (mut socket, _) = listener.accept().await.expect("accept remote target request");
                    let mut request = Vec::new();
                    let mut chunk = [0; 4096];
                    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                        let read = socket.read(&mut chunk).await.expect("read remote target request");
                        if read == 0 {
                            break;
                        }
                        request.extend_from_slice(&chunk[..read]);
                    }
                    let head = String::from_utf8_lossy(&request);
                    let first_line = head.lines().next().unwrap_or_default();
                    let pause = request_pause.lock().expect("request pause lock").take();
                    if let Some(pause) = pause {
                        pause.reached.send(()).expect("notify request arrival");
                        pause.release.await.expect("release remote response");
                    }
                    let (status, body) = if first_line.starts_with("HEAD /") {
                        ("200 OK", "")
                    } else if first_line.starts_with("GET /") && first_line.contains("versioning") {
                        (
                            "200 OK",
                            "<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</Status></VersioningConfiguration>",
                        )
                    } else if first_line.starts_with("GET /") && first_line.contains("object-lock") {
                        match object_lock {
                            Some(RemoteObjectLock::Enabled) => (
                                "200 OK",
                                "<ObjectLockConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
                            ),
                            Some(RemoteObjectLock::NotConfigured) => (
                                "404 Not Found",
                                "<Error><Code>ObjectLockConfigurationNotFoundError</Code><Message>Object Lock configuration does not exist for this bucket</Message></Error>",
                            ),
                            Some(RemoteObjectLock::AccessDenied) => (
                                "403 Forbidden",
                                "<Error><Code>AccessDenied</Code><Message>Access Denied.</Message></Error>",
                            ),
                            None => panic!("unexpected remote target request: {first_line}"),
                        }
                    } else {
                        panic!("unexpected remote target request: {first_line}");
                    };
                    let response = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/xml\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    socket
                        .write_all(response.as_bytes())
                        .await
                        .expect("reply to remote target request");
                }
            });
            Self {
                endpoint,
                task,
                next_request,
            }
        }

        fn pause_next_request(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
            let (reached, observed) = oneshot::channel();
            let (release, resume) = oneshot::channel();
            assert!(
                self.next_request
                    .lock()
                    .expect("request pause lock")
                    .replace(RequestPause {
                        reached,
                        release: resume,
                    })
                    .is_none()
            );
            (observed, release)
        }

        fn target(&self) -> BucketTarget {
            BucketTarget {
                source_bucket: BUCKET.to_string(),
                endpoint: self.endpoint.clone(),
                target_bucket: "remote".to_string(),
                target_type: BucketTargetType::ReplicationService,
                region: "us-east-1".to_string(),
                credentials: Some(TargetCredentials {
                    access_key: "remote-access".to_string(),
                    secret_key: "remote-secret".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            }
        }
    }

    async fn test_env() -> (tempfile::TempDir, rustfs_test_utils::TestECStoreEnv) {
        let _ = rustfs_credentials::init_global_action_credentials(Some(ACCESS_KEY.to_string()), Some(SECRET_KEY.to_string()));
        let temp = tempfile::tempdir().expect("create repair test root");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp.path())
            .disk_count(1)
            .build()
            .await;
        env.make_bucket(BUCKET, true).await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");
        publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        )));
        metadata_sys::update(
            BUCKET,
            BUCKET_VERSIONING_CONFIG,
            b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
        )
        .await
        .expect("persist source versioning");
        (temp, env)
    }

    fn request(method: Method, query: &str, body: Vec<u8>) -> AdminRequest {
        let operation = match method {
            Method::GET => "list-remote-targets",
            Method::DELETE => "remove-remote-target",
            _ => "set-remote-target",
        };
        crate::admin::operation::test_support::TestRequest::new(
            method,
            format!("/rustfs/admin/v3/{operation}?bucket={BUCKET}&{query}")
                .parse::<http::Uri>()
                .expect("admin URI"),
        )
        .headers(HeaderMap::new())
        .extensions(Extensions::new())
        .body(Body::from(body))
        .credentials(ACCESS_KEY, SECRET_KEY, None)
        .build()
    }

    async fn seed_unreadable(env: &rustfs_test_utils::TestECStoreEnv) {
        let mut metadata = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("read source metadata");
        metadata.bucket_targets_config_json = BAD_TARGETS.to_vec();
        metadata
            .save_with_store(Arc::clone(&env.ecstore))
            .await
            .expect("persist unreadable targets");
        crate::storage::storage_api::set_bucket_metadata(BUCKET.to_string(), metadata)
            .await
            .expect("publish unreadable targets");
        assert!(BucketTargetSys::get().list_bucket_targets(BUCKET).await.is_err());
    }

    async fn repair(target: &BucketTarget, query: &str) -> S3Result<String> {
        let body = serde_json::to_vec(&remote_target_admin_json(target).expect("serialize target request"))
            .expect("encode target request");
        let response = SetRemoteTargetHandler {}
            .call(request(Method::PUT, query, body), Params::new())
            .await?;
        let (status, _, body) = response.into_parts();
        assert_eq!(status, StatusCode::OK);
        let body = body.collect().await.expect("collect target ARN").to_bytes();
        Ok(serde_json::from_slice(&body).expect("plain JSON ARN"))
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn repair_existing_cached_target_persists_readable_targets_and_lists() {
        temp_env::async_with_vars(
            TARGET_REPAIR_ENV,
            Box::pin(async {
                let (_temp, env) = test_env().await;
                let server = RemoteTargetServer::start().await;
                let mut target = server.target();
                target.arn = "arn:rustfs:replication:us-east-1:cached:remote".to_string();
                let targets = BucketTargets {
                    targets: vec![target.clone()],
                };
                metadata_sys::update(BUCKET, BUCKET_TARGETS_FILE, serde_json::to_vec(&targets).expect("encode cached target"))
                    .await
                    .expect("seed cached target");
                seed_unreadable(&env).await;
                assert_eq!(
                    BucketTargetSys::get().get_remote_arn(BUCKET, Some(&target), "").await,
                    (target.arn.clone(), true)
                );
                assert!(
                    BucketTargetSys::get()
                        .get_remote_target_client(BUCKET, &target.arn)
                        .await
                        .is_some()
                );

                let arn = repair(&target, "replace-unreadable=true").await.expect("repair must commit");
                assert_ne!(arn, target.arn);
                assert!(
                    BucketTargetSys::get()
                        .get_remote_target_client(BUCKET, &target.arn)
                        .await
                        .is_none()
                );
                assert!(BucketTargetSys::get().get_remote_target_client(BUCKET, &arn).await.is_some());
                let persisted = metadata_sys::get_config_from_disk(BUCKET)
                    .await
                    .expect("read repaired metadata");
                assert!(!persisted.bucket_targets_unreadable());
                let targets = persisted.bucket_target_config.expect("decode persisted repair");
                assert_eq!(targets.targets.len(), 1);
                assert_eq!(targets.targets[0].arn, arn);
                assert_eq!(
                    targets.targets[0]
                        .credentials
                        .as_ref()
                        .expect("persist credentials")
                        .secret_key,
                    "remote-secret"
                );
                let (list_status, _, list_body) = ListRemoteTargetHandler {}
                    .call(request(Method::GET, "", Vec::new()), Params::new())
                    .await
                    .expect("list repaired targets")
                    .into_parts();
                assert_eq!(list_status, StatusCode::OK);
                let listed: serde_json::Value =
                    serde_json::from_slice(&list_body.collect().await.expect("collect target list").to_bytes())
                        .expect("decode list");
                assert_eq!(listed.as_array().expect("targets list").len(), 1);
                assert_eq!(listed[0]["arn"], arn);
            }),
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn repair_partial_update_and_invalid_flags_preserve_persisted_bytes() {
        temp_env::async_with_vars(TARGET_REPAIR_ENV, async {
            let (_temp, env) = test_env().await;
            let server = RemoteTargetServer::start().await;
            let mut target = server.target();
            target.arn = "arn:rustfs:replication:us-east-1:cached:remote".to_string();
            metadata_sys::update(
                BUCKET,
                BUCKET_TARGETS_FILE,
                serde_json::to_vec(&BucketTargets {
                    targets: vec![target.clone()],
                })
                .expect("encode cached target"),
            )
            .await
            .expect("seed cached target");
            seed_unreadable(&env).await;
            let file = metadata_sys::get_config_from_disk(BUCKET)
                .await
                .expect("read source metadata")
                .save_file_path();
            let before = crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                .await
                .expect("read original bytes");
            for query in [
                "update=true&replace-unreadable=true",
                "replace-unreadable=false&replace-unreadable=true",
                "replace-unreadable=true&replace-unreadable=false",
                "replace-unreadable=true&replace%2dunreadable=true",
                "replace-unreadable=TRUE",
                "replace-unreadable=1",
                "replace-unreadable=",
                "update=true&update=false",
                "update=invalid",
            ] {
                assert_eq!(
                    repair(&target, query).await.expect_err("invalid repair must fail").code(),
                    &S3ErrorCode::InvalidRequest
                );
                let after = crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                    .await
                    .expect("read unchanged bytes");
                assert_eq!(after, before, "rejected opt-in must not rewrite metadata");
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn repair_with_stale_unreadable_cache_preserves_another_committed_repair() {
        temp_env::async_with_vars(
            TARGET_REPAIR_ENV,
            Box::pin(async {
                let (_temp, env) = test_env().await;
                let first = RemoteTargetServer::start().await;
                let second = RemoteTargetServer::start().await;
                seed_unreadable(&env).await;
                let first_arn = repair(&first.target(), "replace-unreadable=true")
                    .await
                    .expect("commit first repair");
                // Model another node which still retains the original unreadable
                // verdict when it begins its repair after this commit.
                BucketTargetSys::get().mark_targets_unreadable(BUCKET).await;
                let second_arn = repair(&second.target(), "replace-unreadable=true")
                    .await
                    .expect("merge second repair");
                let persisted = metadata_sys::get_config_from_disk(BUCKET).await.expect("read both repairs");
                let targets = persisted.bucket_target_config.expect("decode both repairs");
                assert_eq!(targets.targets.len(), 2);
                assert!(targets.targets.iter().any(|target| target.arn == first_arn));
                assert!(targets.targets.iter().any(|target| target.arn == second_arn));
                assert_eq!(
                    BucketTargetSys::get()
                        .list_bucket_targets(BUCKET)
                        .await
                        .expect("published repair")
                        .targets
                        .len(),
                    2
                );
                assert_eq!(
                    repair(&first.target(), "replace-unreadable=true")
                        .await
                        .expect("idempotent repair"),
                    first_arn
                );
                assert_eq!(
                    metadata_sys::get_config_from_disk(BUCKET)
                        .await
                        .expect("read repeated repair")
                        .bucket_target_config
                        .expect("decode repeated repair")
                        .targets
                        .len(),
                    2
                );
            }),
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn repair_transaction_rejects_a_bucket_recreated_after_target_validation() {
        temp_env::async_with_vars(
            TARGET_REPAIR_ENV,
            Box::pin(async {
                let (_temp, env) = test_env().await;
                let server = RemoteTargetServer::start().await;
                let target = server.target();
                let incarnation = metadata_sys::capture_bucket_metadata_incarnation(BUCKET)
                    .await
                    .expect("capture original bucket");
                BucketTargetSys::get()
                    .validate_target(BUCKET, &target)
                    .await
                    .expect("validate original source and remote target");

                env.ecstore
                    .delete_bucket(BUCKET, &Default::default())
                    .await
                    .expect("delete original bucket");
                env.make_bucket(BUCKET, true).await;
                seed_unreadable(&env).await;
                let recreated = metadata_sys::get_config_from_disk(BUCKET)
                    .await
                    .expect("load recreated bucket");
                assert_ne!(recreated.bucket_incarnation_id, incarnation);
                let file = recreated.save_file_path();
                let before = crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                    .await
                    .expect("read recreated bucket bytes");

                let error = persist_remote_target_repair(BUCKET, target, incarnation)
                    .await
                    .expect_err("validation of a deleted bucket must not authorize repair of its replacement");
                assert_eq!(error.code(), &S3ErrorCode::NoSuchBucket);
                assert_eq!(
                    crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                        .await
                        .expect("read rejected incarnation repair bytes"),
                    before
                );
            }),
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn repair_transaction_rejects_versioning_suspended_after_target_validation() {
        temp_env::async_with_vars(
            TARGET_REPAIR_ENV,
            Box::pin(async {
                let (_temp, env) = test_env().await;
                let server = RemoteTargetServer::start().await;
                let target = server.target();
                seed_unreadable(&env).await;
                let incarnation = metadata_sys::capture_bucket_metadata_incarnation(BUCKET)
                    .await
                    .expect("capture source bucket");
                BucketTargetSys::get()
                    .validate_target(BUCKET, &target)
                    .await
                    .expect("validate versioned source and remote target");

                metadata_sys::update(
                    BUCKET,
                    BUCKET_VERSIONING_CONFIG,
                    b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
                )
                .await
                .expect("suspend source versioning after validation");
                let suspended = metadata_sys::get_config_from_disk(BUCKET)
                    .await
                    .expect("load suspended source bucket");
                assert_eq!(suspended.bucket_incarnation_id, incarnation);
                assert!(!suspended.versioning_config.as_ref().expect("persisted versioning").enabled());
                let file = suspended.save_file_path();
                let before = crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                    .await
                    .expect("read suspended bucket bytes");

                let error = persist_remote_target_repair(BUCKET, target, incarnation)
                    .await
                    .expect_err("a target validated before suspension must not be committed");
                assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
                assert_eq!(
                    crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                        .await
                        .expect("read rejected versioning repair bytes"),
                    before
                );
            }),
        )
        .await;
    }

    /// A source bucket with Object Lock replicates retention and legal holds,
    /// which only a target bucket with Object Lock keeps. A target is refused
    /// only when it confirms it has none; an unlocked source asks nothing.
    #[tokio::test]
    #[serial_test::serial]
    async fn target_validation_requires_object_lock_on_the_target_of_a_locked_source() {
        async fn validate(object_lock: RemoteObjectLock) -> Result<(), BucketTargetError> {
            let server = RemoteTargetServer::start_with_object_lock(object_lock).await;
            BucketTargetSys::get().validate_target(BUCKET, &server.target()).await
        }

        temp_env::async_with_vars(
            TARGET_REPAIR_ENV,
            Box::pin(async {
                let (_temp, _env) = test_env().await;

                validate(RemoteObjectLock::NotConfigured)
                    .await
                    .expect("unlocked source, unlocked target");
                validate(RemoteObjectLock::Enabled)
                    .await
                    .expect("unlocked source, locked target");
                validate(RemoteObjectLock::AccessDenied)
                    .await
                    .expect("unlocked source never reads the target's Object Lock configuration");

                metadata_sys::update(
                    BUCKET,
                    OBJECT_LOCK_CONFIG,
                    b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>".to_vec(),
                )
                .await
                .expect("enable Object Lock on the source");

                validate(RemoteObjectLock::Enabled)
                    .await
                    .expect("locked source, locked target");

                let missing = validate(RemoteObjectLock::NotConfigured)
                    .await
                    .expect_err("locked source, unlocked target");
                assert!(
                    matches!(&missing, BucketTargetError::BucketRemoteTargetObjectLockNotEnabled { bucket } if bucket == "remote"),
                    "{missing}"
                );
                let missing = map_bucket_target_error(missing);
                assert_eq!(missing.code(), &S3ErrorCode::Custom(REPLICATION_DESTINATION_MISSING_LOCK_CODE.into()));
                assert_eq!(missing.status_code(), Some(StatusCode::BAD_REQUEST));
                assert!(
                    missing
                        .message()
                        .is_some_and(|message| message
                            .starts_with("The replication destination bucket does not have object locking enabled")),
                    "{missing:?}"
                );

                // An unanswered probe is not a confirmed absence: credentials
                // scoped to replication may lack the read permission, and the
                // target is accepted as it was before the check existed.
                validate(RemoteObjectLock::AccessDenied)
                    .await
                    .expect("locked source, unreadable target Object Lock configuration");

                // The handler refuses the same pair and registers nothing.
                let server = RemoteTargetServer::start_with_object_lock(RemoteObjectLock::NotConfigured).await;
                let refused = repair(&server.target(), "")
                    .await
                    .expect_err("set-remote-target must refuse an unlocked target for a locked source");
                assert_eq!(refused.code(), &S3ErrorCode::Custom(REPLICATION_DESTINATION_MISSING_LOCK_CODE.into()));
                assert!(
                    metadata_sys::get_config_from_disk(BUCKET)
                        .await
                        .expect("read source metadata")
                        .bucket_target_config
                        .is_none_or(|targets| targets.targets.is_empty()),
                    "a refused target must not be persisted"
                );

                let server = RemoteTargetServer::start_with_object_lock(RemoteObjectLock::AccessDenied).await;
                let arn = repair(&server.target(), "")
                    .await
                    .expect("set-remote-target must register a target whose Object Lock configuration is unreadable");
                assert!(
                    persisted_targets().await.targets.iter().any(|target| target.arn == arn),
                    "the accepted target must be persisted"
                );
            }),
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn failed_repair_transaction_never_reports_a_successful_replacement() {
        temp_env::async_with_vars(
            TARGET_REPAIR_ENV,
            Box::pin(async {
                let (_temp, env) = test_env().await;
                let server = RemoteTargetServer::start().await;
                seed_unreadable(&env).await;
                let target = server.target();
                BucketTargetSys::get()
                    .validate_target(BUCKET, &target)
                    .await
                    .expect("remote validation must succeed before injecting the metadata failure");
                let file = metadata_sys::get_config_from_disk(BUCKET)
                    .await
                    .expect("read source metadata")
                    .save_file_path();
                // Keep the source versioning and unreadable-target caches intact,
                // but make the transaction's fresh disk load fail.
                let corrupt = b"invalid metadata envelope".to_vec();
                env.put_object_bytes(".rustfs.sys", &file, corrupt.clone()).await;
                assert!(metadata_sys::get_config_from_disk(BUCKET).await.is_err());
                let log = tempfile::NamedTempFile::new().expect("create captured log");
                let writer = log.reopen().expect("open captured log writer");
                let subscriber = tracing_subscriber::fmt()
                    .with_ansi(false)
                    .without_time()
                    .with_writer(writer)
                    .finish();
                let error = repair(&target, "replace-unreadable=true")
                    .with_subscriber(subscriber)
                    .await
                    .expect_err("repair must fail on the unreadable metadata envelope");
                assert_eq!(error.code(), &S3ErrorCode::InternalError);
                let lines = std::fs::read_to_string(log.path()).expect("read captured log");
                assert!(
                    !lines.contains("unreadable_targets_replaced"),
                    "a failed transaction must not claim success: {lines}"
                );
                assert_eq!(
                    crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                        .await
                        .expect("read failed repair bytes"),
                    corrupt
                );
            }),
        )
        .await;
    }

    async fn remove(arn: &str) -> S3Result<()> {
        let query = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("arn", arn)
            .finish();
        let response = RemoveRemoteTargetHandler {}
            .call(request(Method::DELETE, &query, Vec::new()), Params::new())
            .await?;
        let (status, _, _) = response.into_parts();
        assert_eq!(status, StatusCode::NO_CONTENT);
        Ok(())
    }

    async fn persisted_targets() -> BucketTargets {
        metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("read persisted targets")
            .bucket_target_config
            .expect("decode persisted targets")
    }

    async fn assert_published_targets(targets: &BucketTargets) {
        let cached = match BucketTargetSys::get().list_bucket_targets(BUCKET).await {
            Ok(cached) => cached,
            Err(BucketTargetError::BucketRemoteTargetNotFound { bucket }) if bucket == BUCKET && targets.targets.is_empty() => {
                BucketTargets::default()
            }
            Err(error) => panic!("read published targets: {error}"),
        };
        assert_eq!(
            serde_json::to_value(cached).expect("encode cache"),
            serde_json::to_value(targets).expect("encode disk")
        );
    }

    const ORDINARY_TARGET_ENV: [(&str, Option<&str>); 3] = [
        ("NO_PROXY", Some("*")),
        ("no_proxy", Some("*")),
        ("RUSTFS_REPLICATION_ALLOW_LOOPBACK_TARGET", Some("true")),
    ];

    async fn assert_target_write_preserves_uncached_repair(operation: &str) {
        temp_env::async_with_vars(
            ORDINARY_TARGET_ENV,
            Box::pin(async move {
                let (_temp, _env) = test_env().await;
                let first = RemoteTargetServer::start().await;
                let second = RemoteTargetServer::start().await;
                let third = RemoteTargetServer::start().await;
                let first_arn = repair(&first.target(), "").await.expect("create initial target");
                let stale = persisted_targets().await;
                let second_arn = repair(&second.target(), "replace-unreadable=true")
                    .await
                    .expect("commit peer repair");
                let repaired = persisted_targets()
                    .await
                    .targets
                    .into_iter()
                    .find(|target| target.arn == second_arn)
                    .expect("persisted peer repair");
                // Model a node whose target cache predates the committed repair.
                BucketTargetSys::get().update_all_targets(BUCKET, Some(&stale)).await;
                let created = match operation {
                    "create" => Some(repair(&third.target(), "").await.expect("merge target create")),
                    "update" => {
                        let mut changed = stale.targets[0].clone();
                        changed.replication_sync = true;
                        assert_eq!(repair(&changed, "update=true&sync=true").await.expect("merge target update"), first_arn);
                        None
                    }
                    "remove" => {
                        remove(&first_arn).await.expect("merge target removal");
                        None
                    }
                    _ => unreachable!(),
                };
                let targets = persisted_targets().await;
                assert_eq!(
                    targets.targets.len(),
                    match operation {
                        "create" => 3,
                        "update" => 2,
                        _ => 1,
                    },
                    "{operation}"
                );
                let kept = targets
                    .targets
                    .iter()
                    .find(|target| target.arn == second_arn)
                    .expect("unrelated repair must survive");
                assert_eq!(
                    serde_json::to_value(kept).expect("encode kept target"),
                    serde_json::to_value(repaired).expect("encode repair")
                );
                if let Some(created) = created {
                    assert!(
                        targets
                            .targets
                            .iter()
                            .any(|target| target.arn == created && target.endpoint == third.endpoint)
                    );
                }
                if operation == "update" {
                    let updated = targets
                        .targets
                        .iter()
                        .find(|target| target.arn == first_arn)
                        .expect("updated target");
                    assert!(updated.replication_sync);
                    assert_eq!(updated.credentials.as_ref().expect("retained credentials").secret_key, "remote-secret");
                }
                assert_published_targets(&targets).await;
            }),
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_create_preserves_repairs_missing_from_the_cache() {
        assert_target_write_preserves_uncached_repair("create").await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_update_preserves_repairs_missing_from_the_cache() {
        assert_target_write_preserves_uncached_repair("update").await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_remove_preserves_repairs_missing_from_the_cache() {
        assert_target_write_preserves_uncached_repair("remove").await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_writes_refuse_unreadable_disk_even_with_a_readable_cache() {
        temp_env::async_with_vars(ORDINARY_TARGET_ENV, async {
            let (_temp, env) = test_env().await;
            let server = RemoteTargetServer::start().await;
            let arn = repair(&server.target(), "").await.expect("create initial target");
            let stale = persisted_targets().await;
            seed_unreadable(&env).await;
            BucketTargetSys::get().update_all_targets(BUCKET, Some(&stale)).await;
            let file = metadata_sys::get_config_from_disk(BUCKET)
                .await
                .expect("read metadata")
                .save_file_path();
            let before = crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                .await
                .expect("read original bytes");
            for operation in ["create", "update", "remove"] {
                let error = match operation {
                    "create" => repair(&server.target(), "")
                        .await
                        .expect_err("cached idempotency cannot bypass unreadable disk"),
                    "update" => repair(&stale.targets[0], "update=true&sync=true")
                        .await
                        .expect_err("update cannot replace unreadable targets"),
                    "remove" => remove(&arn).await.expect_err("remove cannot replace unreadable targets"),
                    _ => unreachable!(),
                };
                assert_eq!(error.code(), &S3ErrorCode::InternalError, "{operation}");
                assert_eq!(
                    crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                        .await
                        .expect("read rejected write"),
                    before
                );
                assert_published_targets(&stale).await;
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn target_create_rejects_an_endpoint_that_is_not_an_origin() {
        temp_env::async_with_vars(ORDINARY_TARGET_ENV, async {
            let (_temp, _env) = test_env().await;
            let server = RemoteTargetServer::start().await;
            for suffix in ["/prefix", "/prefix/", "/?x=1"] {
                let mut target = server.target();
                target.endpoint = format!("{}{suffix}", server.endpoint);
                let error = repair(&target, "")
                    .await
                    .expect_err("an endpoint that is not an origin must be rejected");
                assert_eq!(error.code(), &S3ErrorCode::InvalidRequest, "{suffix}: {error}");
                assert!(
                    error.to_string().contains("without a path, query or fragment"),
                    "{suffix}: unexpected error: {error}"
                );
            }
            assert!(
                BucketTargetSys::get()
                    .list_bucket_targets(BUCKET)
                    .await
                    .map(|targets| targets.targets.is_empty())
                    .unwrap_or(true),
                "a rejected target must not be persisted"
            );
        })
        .await;
    }

    // Peer matching and target identity read the stored endpoint as
    // `host[:port]`; the scheme the operator wrote must end up in `secure`,
    // and the TLS settings are checked against that scheme.
    #[tokio::test]
    #[serial_test::serial]
    async fn target_create_stores_a_scheme_prefixed_endpoint_as_host_port() {
        temp_env::async_with_vars(ORDINARY_TARGET_ENV, async {
            let (_temp, _env) = test_env().await;
            let server = RemoteTargetServer::start().await;

            let mut insecure_tls = server.target();
            insecure_tls.endpoint = format!("http://{}", server.endpoint);
            insecure_tls.secure = true;
            insecure_tls.skip_tls_verify = true;
            let error = repair(&insecure_tls, "")
                .await
                .expect_err("an http:// endpoint must not carry skipTlsVerify");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest, "{error}");

            let mut target = server.target();
            target.endpoint = format!("http://{}/", server.endpoint);
            target.secure = true;
            let arn = repair(&target, "")
                .await
                .expect("a scheme-prefixed origin should be accepted");
            let stored = BucketTargetSys::get()
                .list_bucket_targets(BUCKET)
                .await
                .expect("list stored targets")
                .targets
                .into_iter()
                .find(|stored| stored.arn == arn)
                .expect("the created target should be stored");
            assert_eq!(stored.endpoint, server.endpoint);
            assert!(!stored.secure, "the explicit http:// scheme should decide `secure`");

            // A madmin-go v4 payload always carries `"insecureTLS"`: creating an
            // HTTP target with `"insecureTLS": false` succeeds, while `?update=true&tls=true`
            // with `"insecureTLS": true` rejects enabling insecure TLS on an HTTP target.
            let mut madmin_v4_create = remote_target_admin_json(&target).expect("serialize target request");
            if let Some(obj) = madmin_v4_create.as_object_mut() {
                obj.remove("skipTlsVerify");
                obj.insert("insecureTLS".to_string(), serde_json::json!(false));
            }
            let create_response = SetRemoteTargetHandler {}
                .call(
                    request(Method::PUT, "", serde_json::to_vec(&madmin_v4_create).expect("encode madmin v4 create")),
                    Params::new(),
                )
                .await
                .expect("madmin-go v4 create payload with insecureTLS=false must succeed");
            let (create_status, _, _) = create_response.into_parts();
            assert_eq!(create_status, StatusCode::OK);

            let mut madmin_v4_update = serde_json::json!({
                "arn": arn,
                "type": "replication",
                "insecureTLS": true
            });
            let error = SetRemoteTargetHandler {}
                .call(
                    request(
                        Method::PUT,
                        "update=true&tls=true",
                        serde_json::to_vec(&madmin_v4_update).expect("encode tls update"),
                    ),
                    Params::new(),
                )
                .await
                .expect_err("tls=true update must reject insecureTLS=true on an HTTP target");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert!(
                error.to_string().contains("skipTlsVerify requires an HTTPS remote target"),
                "unexpected error: {error}"
            );

            // Clearing via `"insecureTLS": false` on `?update=true&tls=true` succeeds.
            madmin_v4_update["insecureTLS"] = serde_json::json!(false);
            let response = SetRemoteTargetHandler {}
                .call(
                    request(
                        Method::PUT,
                        "update=true&tls=true",
                        serde_json::to_vec(&madmin_v4_update).expect("encode tls clear"),
                    ),
                    Params::new(),
                )
                .await
                .expect("tls=true update with insecureTLS=false must succeed on HTTP target");
            let (status, _, _) = response.into_parts();
            assert_eq!(status, StatusCode::OK);
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_create_is_idempotent_from_disk_when_the_remote_is_offline() {
        temp_env::async_with_vars(ORDINARY_TARGET_ENV, async {
            let (_temp, env) = test_env().await;
            let mut server = RemoteTargetServer::start().await;
            let target = server.target();
            let arn = repair(&target, "").await.expect("create initial target");
            let file = metadata_sys::get_config_from_disk(BUCKET)
                .await
                .expect("read metadata")
                .save_file_path();
            let before = crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                .await
                .expect("read original bytes");
            BucketTargetSys::get()
                .update_all_targets(BUCKET, Some(&BucketTargets::default()))
                .await;
            server.task.abort();
            assert!((&mut server.task).await.expect_err("remote server must stop").is_cancelled());
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(10), repair(&target, ""))
                    .await
                    .expect("idempotent create must not wait for the remote")
                    .expect("recognize persisted target"),
                arn
            );
            assert_eq!(
                crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file)
                    .await
                    .expect("read idempotent create bytes"),
                before
            );
            let targets = persisted_targets().await;
            assert_eq!(targets.targets.len(), 1);
            assert_eq!(targets.targets[0].arn, arn);
        })
        .await;
    }

    async fn assert_target_update_rejects_concurrent_change(deleted: bool) {
        temp_env::async_with_vars(
            ORDINARY_TARGET_ENV,
            Box::pin(async move {
                let (_temp, _env) = test_env().await;
                let server = RemoteTargetServer::start().await;
                let arn = repair(&server.target(), "").await.expect("create initial target");
                let mut original = persisted_targets().await;
                let mut requested = original.targets[0].clone();
                requested.replication_sync = true;
                if deleted {
                    original.targets.clear();
                } else {
                    original.targets[0].bandwidth_limit = 1024;
                }
                let (observed, release) = server.pause_next_request();
                let update = repair(&requested, "update=true&sync=true");
                let peer_write = async {
                    tokio::time::timeout(Duration::from_secs(10), observed)
                        .await
                        .expect("validation must reach HTTP source")
                        .expect("observe validation");
                    metadata_sys::update(BUCKET, BUCKET_TARGETS_FILE, serde_json::to_vec(&original).expect("encode peer change"))
                        .await
                        .expect("commit peer change during validation");
                    release.send(()).expect("release validation response");
                };
                let (result, ()) = tokio::join!(update, peer_write);
                assert_eq!(
                    result.expect_err("stale target update must conflict").code(),
                    &S3ErrorCode::OperationAborted
                );
                let targets = persisted_targets().await;
                assert_eq!(
                    serde_json::to_value(&targets).expect("encode current targets"),
                    serde_json::to_value(&original).expect("encode peer targets")
                );
                assert_published_targets(&targets).await;
                if !deleted {
                    assert_eq!(targets.targets[0].arn, arn);
                    assert!(!targets.targets[0].replication_sync);
                } else {
                    assert!(BucketTargetSys::get().get_remote_target_client(BUCKET, &arn).await.is_none());
                }
            }),
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_update_rejects_same_target_changes_during_remote_validation() {
        assert_target_update_rejects_concurrent_change(false).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_update_rejects_target_deletion_during_remote_validation() {
        assert_target_update_rejects_concurrent_change(true).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_update_preserves_a_repair_committed_during_validation() {
        temp_env::async_with_vars(ORDINARY_TARGET_ENV, async {
            let (_temp, _env) = test_env().await;
            let first = RemoteTargetServer::start().await;
            let second = RemoteTargetServer::start().await;
            let first_arn = repair(&first.target(), "").await.expect("create initial target");
            let mut requested = persisted_targets().await.targets.remove(0);
            requested.replication_sync = true;
            let (observed, release) = first.pause_next_request();
            let update = repair(&requested, "update=true&sync=true");
            let concurrent_repair = async {
                tokio::time::timeout(Duration::from_secs(10), observed)
                    .await
                    .expect("update validation must reach HTTP source")
                    .expect("observe update validation");
                let repaired =
                    tokio::time::timeout(Duration::from_secs(10), repair(&second.target(), "replace-unreadable=true")).await;
                let second_arn = repaired
                    .expect("repair must complete during validation")
                    .expect("commit concurrent repair");
                let repaired = persisted_targets()
                    .await
                    .targets
                    .into_iter()
                    .find(|target| target.arn == second_arn)
                    .expect("read committed repair");
                release.send(()).expect("release update validation response");
                repaired
            };
            let (updated_arn, repaired) = tokio::join!(update, concurrent_repair);
            assert_eq!(updated_arn.expect("an unrelated target change must not conflict"), first_arn);
            let targets = persisted_targets().await;
            assert_eq!(targets.targets.len(), 2);
            let updated = targets
                .targets
                .iter()
                .find(|target| target.arn == first_arn)
                .expect("updated target");
            assert_eq!(
                serde_json::to_value(updated).expect("encode updated target"),
                serde_json::to_value(requested).expect("encode requested target")
            );
            let kept = targets
                .targets
                .iter()
                .find(|target| target.arn == repaired.arn)
                .expect("retained repair");
            assert_eq!(
                serde_json::to_value(kept).expect("encode retained repair"),
                serde_json::to_value(repaired).expect("encode committed repair")
            );
            assert_published_targets(&targets).await;
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_validation_does_not_lock_out_a_concurrent_repair() {
        temp_env::async_with_vars(ORDINARY_TARGET_ENV, async {
            let (_temp, _env) = test_env().await;
            let first = RemoteTargetServer::start().await;
            let second = RemoteTargetServer::start().await;
            let target = first.target();
            BucketTargetSys::get()
                .validate_target(BUCKET, &target)
                .await
                .expect("remote validation must succeed before pausing the create request");
            let (observed, release) = first.pause_next_request();
            let create = repair(&target, "");
            let concurrent_repair = async {
                tokio::time::timeout(Duration::from_secs(10), observed)
                    .await
                    .expect("validation must reach HTTP source")
                    .expect("observe validation");
                let repaired =
                    tokio::time::timeout(Duration::from_secs(10), repair(&second.target(), "replace-unreadable=true")).await;
                release.send(()).expect("release validation response");
                repaired
                    .expect("repair must complete while another remote validation is paused")
                    .expect("concurrent repair")
            };
            let (first_arn, second_arn) = tokio::join!(create, concurrent_repair);
            let first_arn = first_arn.expect("merge validated create");
            let targets = persisted_targets().await;
            assert_eq!(targets.targets.len(), 2);
            assert!(targets.targets.iter().any(|target| target.arn == first_arn));
            assert!(targets.targets.iter().any(|target| target.arn == second_arn));
            assert_published_targets(&targets).await;
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_remove_keeps_both_guards_after_the_http_future_is_dropped() {
        temp_env::async_with_vars(ORDINARY_TARGET_ENV, async {
            let (_temp, _env) = test_env().await;
            let server = RemoteTargetServer::start().await;
            let arn = repair(&server.target(), "").await.expect("create initial target");
            let mut replacement = persisted_targets().await.targets.remove(0);
            replacement.arn = "arn:rustfs:replication:us-east-1:replacement:remote".to_string();
            let expected = BucketTargets { targets: vec![replacement] };
            let encoded = serde_json::to_vec(&expected).expect("encode next target writer");
            let (reached, observed) = oneshot::channel();
            let (release, resume) = oneshot::channel();
            assert!(REMOVAL_PAUSE.lock().expect("removal pause lock").replace((
                BUCKET.to_string(), RequestPause { reached, release: resume }
            )).is_none());
            let removing = tokio::spawn(async move { remove(&arn).await });
            tokio::time::timeout(Duration::from_secs(10), observed).await
                .expect("removal must reach cancellation boundary").expect("observe removal");
            removing.abort();
            assert!(removing.await.expect_err("HTTP future must be dropped").is_cancelled());

            let mut local_writer = Box::pin(lock_bucket_targets_metadata(BUCKET));
            assert!(futures::poll!(local_writer.as_mut()).is_pending(), "HTTP cancellation must not release the local target guard");
            drop(local_writer);
            let probe = metadata_sys::ConfigWriteLockProbe::install(BUCKET);
            let (entered, mut entered_rx) = oneshot::channel();
            let mut peer_writer = Box::pin(metadata_sys::update_config_with(BUCKET, BUCKET_TARGETS_FILE, move |metadata| {
                entered.send(()).expect("observe peer transaction");
                assert!(metadata.bucket_target_config.as_ref().expect("read removed targets").targets.is_empty(),
                    "a competing writer must observe the completed removal before entering");
                Ok(encoded)
            }));
            tokio::select! {
                result = peer_writer.as_mut() => panic!("HTTP cancellation released the metadata guard before commit: {result:?}"),
                () = probe.wait_until_attempted() => {}
            }
            assert!(matches!(entered_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
                "the peer writer must remain outside the metadata transaction");
            release.send(()).expect("allow cancellation and target commit");
            tokio::time::timeout(Duration::from_secs(10), peer_writer).await
                .expect("peer writer must proceed after removal commits").expect("persist peer target");
            entered_rx.await.expect("peer transaction entered");
            let targets = persisted_targets().await;
            assert_eq!(serde_json::to_value(&targets).expect("encode disk targets"), serde_json::to_value(expected).expect("encode expected targets"));
            assert_published_targets(&targets).await;
        }).await;
    }

    async fn assert_target_remove_checks_persisted_rules(malformed: bool) {
        temp_env::async_with_vars(ORDINARY_TARGET_ENV, Box::pin(async move {
            let (_temp, env) = test_env().await;
            let server = RemoteTargetServer::start().await;
            let arn = repair(&server.target(), "").await.expect("create initial target");
            let mut metadata = metadata_sys::get_config_from_disk(BUCKET).await.expect("read initial metadata");
            let file = metadata.save_file_path();
            metadata.replication_config_xml = if malformed {
                b"<ReplicationConfiguration>".to_vec()
            } else {
                format!("<ReplicationConfiguration><Role>{arn}</Role><Rule><ID>active</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><Priority>1</Priority><DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication><Destination><Bucket>{arn}</Bucket></Destination></Rule></ReplicationConfiguration>").into_bytes()
            };
            // Another node has persisted rules before this node reloads them.
            metadata.save_with_store(Arc::clone(&env.ecstore)).await.expect("persist peer rules without refreshing cache");
            assert!(metadata_sys::get_replication_config(BUCKET).await.is_err(), "precondition: cached rules are absent");
            assert_eq!(metadata_sys::get_config_from_disk(BUCKET).await.expect("read peer metadata").replication_config.is_none(), malformed);
            let before = crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file).await.expect("read peer bytes");
            let error = remove(&arn).await.expect_err("rules must prevent unsafe target removal");
            assert_eq!(error.code(), if malformed { &S3ErrorCode::InternalError } else { &S3ErrorCode::InvalidRequest });
            assert_eq!(crate::admin::storage_api::config::read_admin_config(Arc::clone(&env.ecstore), &file).await.expect("read rejected removal bytes"), before);
            let targets = persisted_targets().await;
            assert_eq!(targets.targets.len(), 1);
            assert_eq!(targets.targets[0].arn, arn);
            assert_published_targets(&targets).await;
        }))
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_remove_checks_current_persisted_replication_rules() {
        assert_target_remove_checks_persisted_rules(false).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ordinary_target_remove_rejects_malformed_persisted_replication_rules() {
        assert_target_remove_checks_persisted_rules(true).await;
    }

    #[test]
    #[serial_test::serial]
    fn remote_target_handlers_enforce_query_bucket_scope() {
        crate::app::gating_test_env::run_large_stack_test("remote-target-bucket-scope", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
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
            store
                .make_bucket("allowed-bucket", &MakeBucketOptions::default())
                .await
                .expect("create allowed bucket");

            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            for (user, secret, doc) in [
                (
                    "target-scoped",
                    "target-secret-1234",
                    r#"{
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": "Allow",
                            "Action": [
                                "admin:GetBucketTarget",
                                "admin:SetBucketTarget",
                                "admin:ReplicationDiff",
                                "admin:GetReplicationMetrics"
                            ],
                            "Resource": ["arn:aws:s3:::allowed-bucket"]
                        }]
                    }"#,
                ),
                (
                    "target-unscoped",
                    "target-secret-1234",
                    r#"{
                        "Version": "2012-10-17",
                        "Statement": [{"Effect": "Allow", "Action": ["admin:GetBucketTarget"]}]
                    }"#,
                ),
                (
                    "replication-denied",
                    "target-secret-1234",
                    r#"{
                        "Version": "2012-10-17",
                        "Statement": [
                            {
                                "Effect": "Allow",
                                "Action": ["admin:ReplicationDiff", "admin:GetReplicationMetrics"],
                                "Resource": ["*"]
                            },
                            {
                                "Effect": "Deny",
                                "Action": ["admin:ReplicationDiff", "admin:GetReplicationMetrics"],
                                "Resource": ["arn:aws:s3:::victim-bucket", "arn:aws:s3:::victim-bucket/*"]
                            }
                        ]
                    }"#,
                ),
            ] {
                iam.create_user(
                    user,
                    &AddOrUpdateUserReq {
                        secret_key: secret.to_owned(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .expect("create test user");
                iam.set_policy(user, Policy::parse_config(doc.as_bytes()).expect("parse policy"))
                    .await
                    .expect("store policy");
                iam.policy_db_set(user, UserType::Reg, false, user)
                    .await
                    .expect("attach policy");
            }

            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(Credentials {
                access_key: "repl-scope-root".to_owned(),
                secret_key: "repl-scope-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            // Bucket-scoped caller is denied for another bucket and for unscoped listing.
            for uri in [
                "/rustfs/admin/v3/list-remote-targets?bucket=forbidden-bucket",
                "/rustfs/admin/v3/list-remote-targets",
            ] {
                let err = ListRemoteTargetHandler {}
                    .call(
                        TestRequest::new(Method::GET, uri)
                            .credentials("target-scoped", "target-secret-1234", None)
                            .build(),
                        Params::new(),
                    )
                    .await
                    .expect_err("scoped list-remote-targets must reject out-of-scope bucket");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{uri}");
            }

            // Set and remove target handlers also reject out-of-scope buckets.
            let set_err = SetRemoteTargetHandler {}
                .call(
                    TestRequest::new(Method::PUT, "/rustfs/admin/v3/set-remote-target?bucket=forbidden-bucket")
                        .credentials("target-scoped", "target-secret-1234", None)
                        .build(),
                    Params::new(),
                )
                .await
                .expect_err("set-remote-target must deny forbidden-bucket");
            assert_eq!(set_err.code(), &S3ErrorCode::AccessDenied);

            let remove_err = RemoveRemoteTargetHandler {}
                .call(
                    TestRequest::new(
                        Method::DELETE,
                        "/rustfs/admin/v3/remove-remote-target?bucket=forbidden-bucket&arn=arn:rustfs:replication:us-east-1:dep:target",
                    )
                    .credentials("target-scoped", "target-secret-1234", None)
                    .build(),
                    Params::new(),
                )
                .await
                .expect_err("remove-remote-target must deny forbidden-bucket");
            assert_eq!(remove_err.code(), &S3ErrorCode::AccessDenied);

            // The granted bucket passes authorization on list-remote-targets.
            let allowed_res = ListRemoteTargetHandler {}
                .call(
                    TestRequest::new(Method::GET, "/rustfs/admin/v3/list-remote-targets?bucket=allowed-bucket")
                        .credentials("target-scoped", "target-secret-1234", None)
                        .build(),
                    Params::new(),
                )
                .await;
            if let Err(err) = allowed_res {
                assert_ne!(err.code(), &S3ErrorCode::AccessDenied, "allowed-bucket must clear the authorization gate");
            }

            // Unscoped policy still allows bucket-less list-remote-targets (returns []).
            let unscoped_resp = ListRemoteTargetHandler {}
                .call(
                    TestRequest::new(Method::GET, "/rustfs/admin/v3/list-remote-targets")
                        .credentials("target-unscoped", "target-secret-1234", None)
                        .build(),
                    Params::new(),
                )
                .await
                .expect("unscoped GetBucketTarget must still succeed without bucket query");
            assert_eq!(unscoped_resp.into_parts().0, StatusCode::OK);

            // Replication diff, metrics, and MRF endpoints enforce the same
            // bucket scope, including an explicit Deny on the victim ARN.
            for uri in [
                "/rustfs/admin/v3/replicationmetrics?bucket=forbidden-bucket",
                "/rustfs/admin/v3/replication/diff?bucket=forbidden-bucket",
            ] {
                let result = if uri.contains("/replication/diff") {
                    ReplicationDiffHandler {}
                        .call(
                            TestRequest::new(Method::POST, uri)
                                .credentials("target-scoped", "target-secret-1234", None)
                                .build(),
                            Params::new(),
                        )
                        .await
                } else {
                    GetReplicationMetricsHandler {}
                        .call(
                            TestRequest::new(Method::GET, uri)
                                .credentials("target-scoped", "target-secret-1234", None)
                                .build(),
                            Params::new(),
                        )
                        .await
                };
                let err = result.expect_err("out-of-scope replication request must be denied");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{uri}");
            }
            let allowed_metrics = GetReplicationMetricsHandler {}
                .call(
                    TestRequest::new(Method::GET, "/rustfs/admin/v3/replicationmetrics?bucket=allowed-bucket")
                        .credentials("target-scoped", "target-secret-1234", None)
                        .build(),
                    Params::new(),
                )
                .await;
            if let Err(err) = allowed_metrics {
                assert_ne!(err.code(), &S3ErrorCode::AccessDenied, "allowed-bucket metrics must clear authorization");
            }
            let allowed_diff = ReplicationDiffHandler {}
                .call(
                    TestRequest::new(Method::POST, "/rustfs/admin/v3/replication/diff?bucket=allowed-bucket")
                        .credentials("target-scoped", "target-secret-1234", None)
                        .build(),
                    Params::new(),
                )
                .await;
            if let Err(err) = allowed_diff {
                assert_ne!(err.code(), &S3ErrorCode::AccessDenied, "allowed-bucket diff must clear authorization");
            }
            let denied_diff = ReplicationDiffHandler {}
                .call(
                    TestRequest::new(Method::POST, "/rustfs/admin/v3/replication/diff?bucket=victim-bucket")
                        .credentials("replication-denied", "target-secret-1234", None)
                        .build(),
                    Params::new(),
                )
                .await
                .expect_err("Deny on the victim bucket ARN must block replication diff");
            assert_eq!(denied_diff.code(), &S3ErrorCode::AccessDenied);
            let denied_mrf = ReplicationMrfHandler {}
                .call(
                    TestRequest::new(Method::GET, "/rustfs/admin/v3/replication/mrf?bucket=victim-bucket")
                        .credentials("replication-denied", "target-secret-1234", None)
                        .build(),
                    Params::new(),
                )
                .await
                .expect_err("Deny on the victim bucket ARN must block replication MRF");
            assert_eq!(denied_mrf.code(), &S3ErrorCode::AccessDenied);

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }
}
