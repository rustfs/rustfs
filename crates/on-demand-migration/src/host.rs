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

//! Host ports connecting `rustfs-on-demand-migration` to the running server
//! without depending on `rustfs-ecstore`, `rustfs-obs`, or `s3s`.

use crate::backfill::{BackfillError, LocalBackfillObject};
use crate::remote_client::{
    RemoteS3ClientError, RemoteS3EndpointSpec, standalone_build_remote_endpoint_dns_resolver, standalone_build_remote_s3_config,
    standalone_validate_remote_endpoint, standalone_validate_target_ca_pem,
};
use futures::future::BoxFuture;
use rustfs_utils::egress::{OutboundDnsResolver, OutboundUrlError};
use std::fmt;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;
use url::Url;
use uuid::Uuid;

/// Storage failure crossing the ODM host/backfill boundary.
#[derive(Debug, thiserror::Error)]
pub enum OdmStorageError {
    #[error("bucket not found: {0}")]
    BucketNotFound(String),
    #[error("precondition failed")]
    PreconditionFailed,
    #[error("{0}")]
    Other(String),
}

impl OdmStorageError {
    pub fn other(err: impl fmt::Display) -> Self {
        Self::Other(err.to_string())
    }
}

/// Callback invoked whenever a bucket's persisted ODM configuration is
/// installed, updated, or removed in the server's bucket metadata cache.
pub type BucketConfigCallback = Box<dyn Fn(&str, Option<(&[u8], Uuid)>) + Send + Sync>;

/// Server-level capabilities needed by on-demand migration's outbound client
/// builder and bucket-metadata subscription.
///
/// The `rustfs` binary installs its ECStore-backed implementation once during
/// startup via [`install_storage_host`]. Before installation (or in standalone
/// crate tests), a self-contained fallback handles outbound endpoint checks and
/// SDK config construction.
pub trait OdmStorageHost: Send + Sync + 'static {
    fn build_remote_s3_config<'a>(
        &'a self,
        spec: &'a RemoteS3EndpointSpec,
    ) -> BoxFuture<'a, Result<aws_sdk_s3::config::Builder, RemoteS3ClientError>>;

    fn validate_remote_endpoint(&self, url: &Url) -> Result<(), OutboundUrlError>;

    fn build_remote_endpoint_dns_resolver(&self, url: &Url) -> Result<OutboundDnsResolver, RemoteS3ClientError>;

    fn validate_target_ca_pem(&self, ca_cert_pem: &str) -> Result<(), RemoteS3ClientError>;

    fn register_bucket_config_subscriber(&self, callback: BucketConfigCallback) -> bool;
}

struct StandaloneOdmHost;

impl OdmStorageHost for StandaloneOdmHost {
    fn build_remote_s3_config<'a>(
        &'a self,
        spec: &'a RemoteS3EndpointSpec,
    ) -> BoxFuture<'a, Result<aws_sdk_s3::config::Builder, RemoteS3ClientError>> {
        Box::pin(standalone_build_remote_s3_config(spec))
    }

    fn validate_remote_endpoint(&self, url: &Url) -> Result<(), OutboundUrlError> {
        standalone_validate_remote_endpoint(url)
    }

    fn build_remote_endpoint_dns_resolver(&self, url: &Url) -> Result<OutboundDnsResolver, RemoteS3ClientError> {
        standalone_build_remote_endpoint_dns_resolver(url)
    }

    fn validate_target_ca_pem(&self, ca_cert_pem: &str) -> Result<(), RemoteS3ClientError> {
        standalone_validate_target_ca_pem(ca_cert_pem)
    }

    fn register_bucket_config_subscriber(&self, _callback: BucketConfigCallback) -> bool {
        false
    }
}

static STANDALONE_HOST: StandaloneOdmHost = StandaloneOdmHost;
static STORAGE_HOST: OnceLock<Arc<dyn OdmStorageHost>> = OnceLock::new();

/// Installs the running server's [`OdmStorageHost`]; returns `false` if one was
/// already installed.
pub fn install_storage_host(host: Arc<dyn OdmStorageHost>) -> bool {
    STORAGE_HOST.set(host).is_ok()
}

pub(crate) fn storage_host() -> &'static dyn OdmStorageHost {
    STORAGE_HOST.get().map(|host| host.as_ref()).unwrap_or(&STANDALONE_HOST)
}

pub(crate) fn build_remote_s3_config(
    spec: &RemoteS3EndpointSpec,
) -> BoxFuture<'_, Result<aws_sdk_s3::config::Builder, RemoteS3ClientError>> {
    storage_host().build_remote_s3_config(spec)
}

pub(crate) fn validate_remote_endpoint(url: &Url) -> Result<(), OutboundUrlError> {
    storage_host().validate_remote_endpoint(url)
}

pub(crate) fn build_remote_endpoint_dns_resolver(url: &Url) -> Result<OutboundDnsResolver, RemoteS3ClientError> {
    storage_host().build_remote_endpoint_dns_resolver(url)
}

pub(crate) fn validate_target_ca_pem(ca_cert_pem: &str) -> Result<(), RemoteS3ClientError> {
    storage_host().validate_target_ca_pem(ca_cert_pem)
}

pub(crate) fn register_bucket_config_subscriber(callback: BucketConfigCallback) -> bool {
    storage_host().register_bucket_config_subscriber(callback)
}

/// Opaque RAII handle holding a cluster-wide backfill lease lock until dropped.
pub struct BackfillLeaseGuard(#[allow(dead_code)] Box<dyn Send + Sync>);

impl BackfillLeaseGuard {
    pub fn new<G: Send + Sync + 'static>(guard: G) -> Self {
        Self(Box::new(guard))
    }
}

impl fmt::Debug for BackfillLeaseGuard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackfillLeaseGuard").finish_non_exhaustive()
    }
}

/// Raw persisted ODM configuration bytes plus their last-updated timestamp.
pub type StoredConfigBytes = (Vec<u8>, OffsetDateTime);

/// Raw persisted backfill checkpoint bytes plus their storage ETag (if present).
pub type RawCheckpointBytes = (Vec<u8>, Option<String>);

/// Holds the destination bucket's incarnation lifecycle fence across a
/// checkpoint compare-and-set write and its read-back verification.
pub trait FencedCheckpointAccess: Send + Sync {
    /// Reads the raw checkpoint JSON bytes and optional ETag while fenced.
    fn read_raw(&self) -> BoxFuture<'_, Result<Option<RawCheckpointBytes>, OdmStorageError>>;

    /// Writes `data` with compare-and-set precondition (`expected_etag = Some`
    /// requires `If-Match`; `None` requires `If-None-Match: *`) and full
    /// tail-drained completion under the held bucket incarnation fence.
    fn write_cas(&self, data: Vec<u8>, expected_etag: Option<&str>) -> BoxFuture<'_, Result<(), OdmStorageError>>;
}

/// Storage port for backfill job coordination, checkpoint persistence, and
/// local object probes.
pub trait BackfillStorage: Send + Sync + 'static {
    /// Looks up the current local version of `key` in `bucket`; `Ok(None)` when
    /// absent or a delete marker.
    fn local_object<'a>(
        &'a self,
        bucket: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<LocalBackfillObject>, OdmStorageError>>;

    /// Reads the persisted ODM configuration bytes and `updated_at` timestamp
    /// for `bucket`.
    fn config_bytes<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Option<StoredConfigBytes>, OdmStorageError>>;

    /// Reads the raw checkpoint JSON bytes and optional ETag for `bucket`;
    /// returns `Ok(None)` when no checkpoint exists.
    fn read_checkpoint_raw<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Option<RawCheckpointBytes>, OdmStorageError>>;

    /// Acquires the cluster-wide write lock serializing backfill start, cancel,
    /// and lease takeover for `bucket`. `timeout = None` uses the server's
    /// default lock-acquire timeout.
    fn acquire_lease_lock<'a>(
        &'a self,
        bucket: &'a str,
        timeout: Option<Duration>,
    ) -> BoxFuture<'a, Result<BackfillLeaseGuard, BackfillError>>;

    /// Reads `bucket`'s current incarnation ID directly from storage.
    fn bucket_incarnation_id_from_disk<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, Result<Uuid, OdmStorageError>>;

    /// Acquires the bucket's incarnation lifecycle fence, returning a guard
    /// through which checkpoint reads and CAS writes execute until dropped.
    /// When a config revision is supplied, verify it and hold the metadata
    /// transaction lock for the lifetime of the fence. A stale revision
    /// returns `PreconditionFailed`.
    fn acquire_bucket_incarnation_fence<'a>(
        &'a self,
        bucket: &'a str,
        incarnation_id: Uuid,
        config_revision: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<Box<dyn FencedCheckpointAccess>, OdmStorageError>>;

    /// Shutdown cancellation token for the recovery background loop.
    fn background_cancel_token(&self) -> Option<CancellationToken>;

    /// Resolves this node's endpoint identifier for backfill lease ownership.
    fn local_node_name(&self) -> BoxFuture<'static, String>;
}
