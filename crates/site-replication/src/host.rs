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

//! Host port trait and boundary DTOs separating `rustfs-site-replication`
//! from the storage engine, IAM store, scanner, and server runtime.

use crate::hooks::SiteReplicationUserCredential;
use crate::target::SiteBucketTargets;
use async_trait::async_trait;
use futures::future::BoxFuture;
use rustfs_gateway_types::persistence::PersistedReplicationConfiguration;
use rustfs_madmin::{GroupDesc, SRIAMPolicy, SRPolicyMapping, UserInfo};
use rustfs_s3_types::{S3Error, S3Result};
use rustfs_tls_runtime::{GlobalPublishedOutboundTlsState, TlsGeneration};
use serde_json::Value;
use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;
use time::OffsetDateTime;
use uuid::Uuid;

pub const RECONCILE_INTERVAL: Duration = Duration::from_secs(600);
pub const RETRY_DRAIN_INTERVAL: Duration = Duration::from_secs(30);

pub type BoxedAny = Box<dyn Any + Send>;
pub type ConfigWriteLockOp = Box<dyn FnOnce(Box<dyn ConfigObjectWriteTx>) -> BoxFuture<'static, S3Result<BoxedAny>> + Send>;
pub type ConfigReadLockOp = Box<dyn FnOnce(Box<dyn ConfigObjectReadTx>) -> BoxFuture<'static, S3Result<BoxedAny>> + Send>;

/// Lock-acquisition failure surfaced by [`SiteReplicationHost::with_config_read_lock`]
/// and [`SiteReplicationHost::with_config_write_lock`].
#[derive(Debug)]
pub enum ConfigLockError {
    /// Object store has not been initialized yet.
    NotInit,
    /// Distributed lock acquisition failed in the underlying store.
    Storage { s3_error: S3Error, detail: String },
}

/// Config-object reader bound to an already-held distributed read lock.
#[async_trait]
pub trait ConfigObjectReadTx: Send + Sync {
    /// Reads `path` without taking a second lock. `Ok(None)` means `ConfigNotFound`.
    async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String>;
}

/// Config-object reader/writer bound to an already-held distributed write lock
/// and its write-commit fencing guard.
#[async_trait]
pub trait ConfigObjectWriteTx: Send + Sync {
    /// Reads `path` without taking a second lock. `Ok(None)` means `ConfigNotFound`.
    async fn read_no_lock(&self, path: &str) -> Result<Option<Vec<u8>>, String>;
    /// Persists `data` at `path` under the held write-commit guard.
    async fn save_no_lock(&self, path: &str, data: Vec<u8>) -> Result<(), String>;
    /// Deletes `path` without taking a second lock. `ConfigNotFound` is treated as `Ok(())`.
    async fn delete_no_lock(&self, path: &str) -> Result<(), String>;
}

/// Bucket-metadata reader/writer bound to an incarnation-fenced transaction guard.
#[async_trait]
pub trait BucketMetadataTx: Send + Sync {
    /// Lists persisted bucket targets (`BucketTargets::default()` on `ConfigNotFound`).
    async fn list_bucket_targets(&self, bucket: &str) -> S3Result<SiteBucketTargets>;
    /// Serializes `existing` and `updated` through the storage target codec and writes
    /// `updated` under the held transaction lock only when the bytes changed.
    async fn save_bucket_targets_if_changed(
        &self,
        bucket: &str,
        existing: &SiteBucketTargets,
        updated: &SiteBucketTargets,
    ) -> S3Result<bool>;
    /// Reads the current persisted replication configuration (`Ok(None)` on `ConfigNotFound`).
    async fn get_replication_config(&self, bucket: &str) -> S3Result<Option<PersistedReplicationConfiguration>>;
    /// Writes the serialized replication configuration XML under the held transaction lock.
    async fn save_replication_config(&self, bucket: &str, data: Vec<u8>) -> S3Result<()>;
}

/// Lightweight bucket descriptor returned by [`SiteReplicationHost::list_buckets`]
/// and [`SiteReplicationHost::get_bucket_info`].
#[derive(Debug, Clone, Default)]
pub struct BucketSummary {
    pub name: String,
    pub created: Option<OffsetDateTime>,
    pub object_locking: bool,
}

/// Read-only projection of bucket metadata needed by site replication.
#[derive(Debug, Clone)]
pub struct BucketMetadataSnapshot {
    pub name: String,
    pub created: OffsetDateTime,
    pub policy_config_json: Vec<u8>,
    pub policy_config_updated_at: OffsetDateTime,
    pub versioning_config_xml: Vec<u8>,
    pub versioning_config_updated_at: OffsetDateTime,
    pub tagging_config_xml: Vec<u8>,
    pub tagging_config_updated_at: OffsetDateTime,
    pub object_lock_config_xml: Vec<u8>,
    pub object_lock_config_updated_at: OffsetDateTime,
    pub encryption_config_xml: Vec<u8>,
    pub encryption_config_updated_at: OffsetDateTime,
    pub replication_config_xml: Vec<u8>,
    pub replication_config_updated_at: OffsetDateTime,
    pub quota_config_json: Vec<u8>,
    pub quota_config_updated_at: OffsetDateTime,
    pub lifecycle_config_xml: Vec<u8>,
    pub lifecycle_config_updated_at: OffsetDateTime,
    pub cors_config_xml: Vec<u8>,
    pub cors_config_updated_at: OffsetDateTime,
}

impl BucketMetadataSnapshot {
    pub fn new(name: &str) -> Self {
        let now = OffsetDateTime::now_utc();
        Self {
            name: name.to_string(),
            created: now,
            policy_config_json: Vec::new(),
            policy_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            versioning_config_xml: Vec::new(),
            versioning_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            tagging_config_xml: Vec::new(),
            tagging_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            object_lock_config_xml: Vec::new(),
            object_lock_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            encryption_config_xml: Vec::new(),
            encryption_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            replication_config_xml: Vec::new(),
            replication_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            quota_config_json: Vec::new(),
            quota_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            lifecycle_config_xml: Vec::new(),
            lifecycle_config_updated_at: OffsetDateTime::UNIX_EPOCH,
            cors_config_xml: Vec::new(),
            cors_config_updated_at: OffsetDateTime::UNIX_EPOCH,
        }
    }
}

/// Raw service-account fields read from IAM before replication-policy encoding.
#[derive(Debug, Clone, Default)]
pub struct RawServiceAccountSnapshot {
    pub access_key: String,
    pub secret_key: String,
    pub parent_user: String,
    pub groups: Vec<String>,
    pub claims: HashMap<String, Value>,
    pub session_policy_json: Option<String>,
    pub status: String,
    pub name: String,
    pub description: String,
    pub expiration: Option<OffsetDateTime>,
    pub updated_at: Option<OffsetDateTime>,
}

/// Raw credential records read from IAM for building peer bootstrap snapshots.
#[derive(Debug, Clone, Default)]
pub struct RawIamCredentials {
    pub users: BTreeMap<String, SiteReplicationUserCredential>,
    pub service_accounts: Vec<RawServiceAccountSnapshot>,
}

/// Secret-free IAM snapshot embedded into `SRInfo`.
#[derive(Debug, Default)]
pub struct SiteReplicationIamInfoSnapshot {
    pub policies: BTreeMap<String, SRIAMPolicy>,
    pub user_info_map: BTreeMap<String, UserInfo>,
    pub group_desc_map: BTreeMap<String, GroupDesc>,
    pub user_policies: BTreeMap<String, SRPolicyMapping>,
    pub group_policies: BTreeMap<String, SRPolicyMapping>,
}

/// Everything `rustfs-site-replication` needs from the running server.
#[async_trait]
pub trait SiteReplicationHost: Send + Sync {
    // --- Runtime & Config ---
    fn current_region(&self) -> Option<String>;
    fn current_deployment_id(&self) -> Option<String>;
    fn current_runtime_port(&self) -> u16;
    fn runtime_console_address(&self) -> String;
    fn local_endpoint_host_port(&self) -> Option<String>;
    fn local_endpoint_hosts(&self) -> Vec<String> {
        self.local_endpoint_host_port().into_iter().collect()
    }
    fn local_endpoint_is_https(&self) -> bool;
    fn current_outbound_tls_generation(&self) -> TlsGeneration;
    async fn current_outbound_tls_state(&self) -> GlobalPublishedOutboundTlsState;
    fn is_storage_ready(&self) -> bool;

    fn reconcile_interval(&self) -> Duration {
        RECONCILE_INTERVAL
    }

    fn retry_drain_interval(&self) -> Duration {
        RETRY_DRAIN_INTERVAL
    }

    // --- Config Object Store & Distributed Locking ---
    /// Reads a config object with locking. Returns `Ok(None)` on `ConfigNotFound`,
    /// or `Err(ConfigLockError::NotInit)` if storage is not initialized.
    async fn read_config(&self, path: &str) -> Result<Option<Vec<u8>>, ConfigLockError>;

    /// Executes `operation` under the distributed write lock for `path`.
    /// Outer `Err` reports lock acquisition failure; inner `S3Result` is the closure's result.
    async fn with_config_write_lock(
        &self,
        path: String,
        operation: ConfigWriteLockOp,
    ) -> Result<S3Result<BoxedAny>, ConfigLockError>;

    /// Executes `operation` under the distributed read lock for `path`.
    /// Outer `Err` reports lock acquisition failure; inner `S3Result` is the closure's result.
    async fn with_config_read_lock(
        &self,
        path: String,
        operation: ConfigReadLockOp,
    ) -> Result<S3Result<BoxedAny>, ConfigLockError>;

    // --- IAM ---
    async fn get_site_replicator_service_account_secret(&self, access_key: &str) -> S3Result<String>;
    async fn load_raw_iam_credentials(&self) -> S3Result<RawIamCredentials>;

    /// Resolve an interrupted IAM mutation under the site state lock.
    async fn recover_iam_removal(&self) -> S3Result<()> {
        Err(rustfs_s3_types::s3_error!(ServiceUnavailable))
    }
    async fn load_iam_info_snapshot(&self) -> S3Result<Option<SiteReplicationIamInfoSnapshot>>;
    /// Puts the marks of a change made on this site on record. An older change from a peer that was under way at that moment
    /// may have undone it; then it is made once more. A policy that waits here for a user is attached when the user is made.
    async fn record_own_iam_change(&self, item: &rustfs_madmin::SRIAMItem) -> S3Result<()>;

    // --- Buckets, Bucket Metadata & Targets ---
    /// Lists non-vector-storage user buckets.
    async fn list_buckets(&self) -> S3Result<Vec<BucketSummary>>;
    /// Returns `Ok(None)` when the bucket does not exist.
    async fn get_bucket_info(&self, bucket: &str) -> S3Result<Option<BucketSummary>>;
    async fn get_bucket_metadata(&self, bucket: &str) -> S3Result<BucketMetadataSnapshot>;
    async fn is_remote_target_client_online(&self, bucket: &str, arn: &str) -> bool;
    async fn reload_bucket_metadata_on_peers(&self, bucket: &str, operation: &'static str, scanner_maintenance_change: bool);

    async fn lock_bucket_targets_metadata(&self, bucket: &str) -> Box<dyn Any + Send + Sync>;
    async fn capture_bucket_metadata_incarnation(&self, bucket: &str) -> S3Result<Uuid>;
    async fn acquire_bucket_metadata_tx(
        &self,
        bucket: &str,
        expected_incarnation_id: Uuid,
    ) -> S3Result<Box<dyn BucketMetadataTx>>;
    async fn get_bucket_replication_config(&self, bucket: &str) -> S3Result<Option<PersistedReplicationConfiguration>>;
    async fn is_bucket_versioning_enabled(&self, bucket: &str) -> S3Result<bool>;
    async fn update_bucket_versioning_if_incarnation(
        &self,
        bucket: &str,
        xml: Vec<u8>,
        expected_incarnation_id: Uuid,
    ) -> S3Result<()>;
}
