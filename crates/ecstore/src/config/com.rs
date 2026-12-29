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

use crate::config::{audit, heal, notify, oidc, scanner, storageclass};
use crate::disk::{MIGRATING_META_BUCKET, RUSTFS_META_BUCKET};
use crate::error::{Error, Result};
use crate::object_api::{GetObjectReader, ObjectInfo, ObjectOptions, PutObjReader};
use crate::runtime::sources as runtime_sources;
use crate::set_disk::get_lock_acquire_timeout;
use crate::storage_api_contracts::{
    admin::StorageAdminApi,
    heal::HealOperations,
    namespace::NamespaceLocking,
    object::{DeletedObject, EcstoreObjectIO, HTTPPreconditions, ObjectIO, ObjectOperations, ObjectToDelete},
    range::HTTPRangeSpec,
};
use crate::store::ECStore;
use http::HeaderMap;
use rustfs_config::audit::{
    AUDIT_AMQP_KEYS, AUDIT_AMQP_SUB_SYS, AUDIT_KAFKA_KEYS, AUDIT_KAFKA_SUB_SYS, AUDIT_MQTT_KEYS, AUDIT_MQTT_SUB_SYS,
    AUDIT_MYSQL_KEYS, AUDIT_MYSQL_SUB_SYS, AUDIT_NATS_KEYS, AUDIT_NATS_SUB_SYS, AUDIT_POSTGRES_KEYS, AUDIT_POSTGRES_SUB_SYS,
    AUDIT_PULSAR_KEYS, AUDIT_PULSAR_SUB_SYS, AUDIT_REDIS_KEYS, AUDIT_REDIS_SUB_SYS, AUDIT_WEBHOOK_KEYS, AUDIT_WEBHOOK_SUB_SYS,
};
use rustfs_config::notify::{
    NOTIFY_AMQP_KEYS, NOTIFY_AMQP_SUB_SYS, NOTIFY_KAFKA_KEYS, NOTIFY_KAFKA_SUB_SYS, NOTIFY_MQTT_KEYS, NOTIFY_MQTT_SUB_SYS,
    NOTIFY_MYSQL_KEYS, NOTIFY_MYSQL_SUB_SYS, NOTIFY_NATS_KEYS, NOTIFY_NATS_SUB_SYS, NOTIFY_POSTGRES_KEYS,
    NOTIFY_POSTGRES_SUB_SYS, NOTIFY_PULSAR_KEYS, NOTIFY_PULSAR_SUB_SYS, NOTIFY_REDIS_KEYS, NOTIFY_REDIS_SUB_SYS,
    NOTIFY_WEBHOOK_KEYS, NOTIFY_WEBHOOK_SUB_SYS,
};
use rustfs_config::oidc::{IDENTITY_OPENID_KEYS, IDENTITY_OPENID_SUB_SYS, OIDC_REDIRECT_URI_DYNAMIC};
use rustfs_config::server_config::{Config, KVS};
use rustfs_config::{
    COMMENT_KEY, DEFAULT_DELIMITER, ENABLE_KEY, EnableState, HEAL_KEYS, HEAL_SUB_SYS, RUSTFS_REGION, SCANNER_KEYS,
    SCANNER_SUB_SYS,
};
use rustfs_filemeta::FileInfo;
use rustfs_heal_contracts::heal_channel::{HealOpts, HealScanMode};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;
use std::sync::{Arc, RwLock};
use tokio::io::AsyncReadExt;
use tokio::sync::{OwnedRwLockWriteGuard, RwLock as AsyncRwLock};
use tracing::{debug, error, info, instrument, warn};
use uuid::Uuid;

#[cfg(test)]
mod compatibility_tests;
mod diagnostics;

use diagnostics::{CompatibilityDiagnostics, DecodeFailure, report_decode_failure};

pub const CONFIG_PREFIX: &str = "config";
const SERVER_CONFIG_OBJECT: &str = "config/config.json";
const CONFIG_TRANSACTION_LOCK_SUFFIX: &str = ".transaction.lock";

// Server-config lock order: SERVER_CONFIG_LOCK -> transaction lock ->
// SERVER_CONFIG_OBJECT. Readers and writers must never reverse this order.
static SERVER_CONFIG_LOCK: LazyLock<Arc<AsyncRwLock<()>>> = LazyLock::new(|| Arc::new(AsyncRwLock::new(())));

fn config_task_join_error(operation: &'static str, error: tokio::task::JoinError) -> Error {
    let outcome = if error.is_cancelled() { "cancelled" } else { "panicked" };
    Error::other(format!("{operation} task {outcome}"))
}

fn spawn_config_task<F>(future: F) -> tokio::task::JoinHandle<F::Output>
where
    F: std::future::Future + Send + 'static,
    F::Output: Send + 'static,
{
    // Capture before spawning; detached transactions outlive their request waiter.
    #[cfg(feature = "diagnostic-read-version-caller")]
    let future = crate::cluster::rpc::runtime_sources::with_read_version_diagnostic_context(
        crate::cluster::rpc::runtime_sources::ReadVersionDiagnosticContext::capture(),
        rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::ConfigTask,
        future,
    );
    #[cfg(not(feature = "diagnostic-read-version-caller"))]
    let future = rustfs_io_metrics::s3_http_metrics::with_s3_http_operation_context(
        rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_context(),
        future,
    );
    tokio::spawn(future)
}

/// Runs one complete server-config transaction while holding both the local
/// process guard and the distributed namespace write lock for `config.json`.
/// The operation must use the corresponding no-lock read/save functions.
pub async fn with_server_config_write_lock<F, Fut, T>(store: Arc<ECStore>, operation: F) -> Result<T>
where
    F: FnOnce(crate::object_api::WriteCommitGuard) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    spawn_config_task(async move {
        // Lock order: SERVER_CONFIG_LOCK -> transaction lock -> object lock.
        let _local_guard = SERVER_CONFIG_LOCK.write().await;
        let transaction_lock = server_config_transaction_lock_path();
        let transaction_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &transaction_lock).await?;
        let _transaction_guard = transaction_lock.get_write_lock(get_lock_acquire_timeout()).await?;
        let namespace_lock = store.new_ns_lock(RUSTFS_META_BUCKET, SERVER_CONFIG_OBJECT).await?;
        let write_guard = crate::object_api::WriteCommitGuard::acquire(&namespace_lock, get_lock_acquire_timeout()).await?;
        Ok(operation(write_guard.clone()).await)
    })
    .await
    .map_err(|error| config_task_join_error("server config write", error))?
}

/// Reads and synchronously publishes one server-config snapshot while holding
/// a shared namespace lock. Concurrent peer reloads may proceed together, but
/// no writer can interleave between the snapshot read and generation accept.
pub async fn with_server_config_read_lock<F, Fut, T>(store: Arc<ECStore>, operation: F) -> Result<T>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    spawn_config_task(async move {
        // Lock order: SERVER_CONFIG_LOCK -> transaction lock -> object lock.
        let _local_guard = SERVER_CONFIG_LOCK.read().await;
        let transaction_lock = server_config_transaction_lock_path();
        let transaction_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &transaction_lock).await?;
        let _transaction_guard = transaction_lock.get_read_lock(get_lock_acquire_timeout()).await?;
        let namespace_lock = store.new_ns_lock(RUSTFS_META_BUCKET, SERVER_CONFIG_OBJECT).await?;
        let _read_guard = namespace_lock.get_read_lock(get_lock_acquire_timeout()).await?;
        Ok(operation().await)
    })
    .await
    .map_err(|error| config_task_join_error("server config read", error))?
}

/// Runs a cancellation-safe transaction under the distributed write lock for
/// one metadata config object. The operation must use no-lock object I/O.
pub async fn with_config_object_write_lock<F, Fut, T>(store: Arc<ECStore>, object: String, operation: F) -> Result<T>
where
    F: FnOnce(crate::object_api::WriteCommitGuard) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    spawn_config_task(async move {
        let namespace_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
        let write_guard = crate::object_api::WriteCommitGuard::acquire(&namespace_lock, get_lock_acquire_timeout()).await?;
        Ok(operation(write_guard.clone()).await)
    })
    .await
    .map_err(|error| config_task_join_error("config object write", error))?
}

/// Runs one read-and-publish transaction under the distributed read lock for
/// a metadata config object. The operation must use no-lock object I/O.
pub async fn with_config_object_read_lock<F, Fut, T>(store: Arc<ECStore>, object: String, operation: F) -> Result<T>
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    spawn_config_task(async move {
        let namespace_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
        let _read_guard = namespace_lock.get_read_lock(get_lock_acquire_timeout()).await?;
        Ok(operation().await)
    })
    .await
    .map_err(|error| config_task_join_error("config object read", error))?
}

/// Environment variable gating the startup fallback to the default server
/// config when the persisted `config.json` object is corrupt beyond repair
/// (unreadable or undecodable even after a heal attempt).
///
/// Enabled by default: `config.json` only holds server settings (storage
/// class, notify/audit targets, OIDC), never object data, and environment
/// overrides are re-applied on top of the defaults, so booting with defaults
/// is safe while a startup crash loop is not. Set to `false`/`off` to fail
/// startup instead of falling back.
pub const ENV_CONFIG_RECOVER_ON_CORRUPTION: &str = "RUSTFS_CONFIG_RECOVER_ON_CORRUPTION";
const DEFAULT_CONFIG_RECOVER_ON_CORRUPTION: bool = true;

const LOG_COMPONENT_CONFIG: &str = "ecstore";
const LOG_SUBSYSTEM_CONFIG: &str = "config";
const EVENT_SERVER_CONFIG_DECODE_FAILED: &str = "server_config_decode_failed";
const EVENT_SERVER_CONFIG_DECRYPT_FAILED: &str = "server_config_decrypt_failed";
const EVENT_SERVER_CONFIG_READ_FAILED: &str = "server_config_read_failed";
const EVENT_SERVER_CONFIG_HEAL_RESULT: &str = "server_config_heal_result";
const EVENT_SERVER_CONFIG_RECOVERED: &str = "server_config_recovered_after_heal";
const EVENT_SERVER_CONFIG_FALLBACK: &str = "server_config_corruption_fallback";
const EVENT_SERVER_CONFIG_COMPATIBILITY_IGNORED: &str = "server_config_compatibility_ignored";

fn config_corruption_recovery_enabled() -> bool {
    rustfs_utils::get_env_bool(ENV_CONFIG_RECOVER_ON_CORRUPTION, DEFAULT_CONFIG_RECOVER_ON_CORRUPTION)
}

/// Marker wrapped around decode failures of the persisted server config so
/// callers can tell deterministic corruption (retrying cannot help) apart
/// from transient read failures; a bare `Error::Io` cannot be classified.
#[derive(Debug, thiserror::Error)]
#[error("server config corrupt: {0}")]
pub struct ServerConfigCorruptError(pub String);

#[derive(Debug, thiserror::Error)]
#[error("server config decrypt failed: {0}")]
struct ServerConfigDecryptError(pub String);

/// Returns true when `err` is a [`ServerConfigCorruptError`] produced by the
/// server config decode path. Such failures are deterministic: the persisted
/// blob itself is damaged and re-reading it cannot succeed.
pub fn is_server_config_corrupt_error(err: &Error) -> bool {
    matches!(err, Error::Io(io_err) if io_err.get_ref().is_some_and(|inner| inner.is::<ServerConfigCorruptError>()))
}

fn is_server_config_decrypt_error(err: &Error) -> bool {
    matches!(err, Error::Io(io_err) if io_err.get_ref().is_some_and(|inner| inner.is::<ServerConfigDecryptError>()))
}

pub const STORAGE_CLASS_SUB_SYS: &str = "storage_class";

pub const COMMA_SEPARATED_LISTS: &[&str] = &[
    rustfs_config::oidc::OIDC_SCOPES,
    rustfs_config::oidc::OIDC_OTHER_AUDIENCES,
    rustfs_config::oidc::OIDC_ALLOWED_GROUPS,
];

type ServerConfigDecryptFn = crate::bucket::migration::LegacyBlobDecryptFn;

static SERVER_CONFIG_DECRYPT_FN: LazyLock<RwLock<Option<ServerConfigDecryptFn>>> = LazyLock::new(|| RwLock::new(None));

pub fn register_server_config_decrypt_fn(decrypt_fn: ServerConfigDecryptFn) {
    match SERVER_CONFIG_DECRYPT_FN.write() {
        Ok(mut guard) => {
            *guard = Some(decrypt_fn);
        }
        Err(err) => {
            warn!("register server config decrypt function failed: {err}");
        }
    }
}

fn server_config_decrypt_fn() -> Option<ServerConfigDecryptFn> {
    SERVER_CONFIG_DECRYPT_FN.read().ok().and_then(|guard| guard.clone())
}

#[cfg(test)]
fn replace_server_config_decrypt_fn_for_test(decrypt_fn: Option<ServerConfigDecryptFn>) -> Option<ServerConfigDecryptFn> {
    SERVER_CONFIG_DECRYPT_FN
        .write()
        .ok()
        .and_then(|mut guard| std::mem::replace(&mut *guard, decrypt_fn))
}

static SUB_SYSTEMS_DYNAMIC: LazyLock<HashSet<String>> = LazyLock::new(|| {
    let mut h = HashSet::new();
    h.insert(STORAGE_CLASS_SUB_SYS.to_owned());
    h
});

#[derive(Clone, Copy)]
struct TargetConfigDescriptor {
    external_key: &'static str,
    subsystem_key: &'static str,
    default_kvs: &'static LazyLock<KVS>,
    valid_keys: &'static [&'static str],
}

#[derive(Clone, Copy)]
struct ScalarConfigDescriptor {
    subsystem_key: &'static str,
    default_kvs: &'static LazyLock<KVS>,
    valid_keys: &'static [&'static str],
}

fn scanner_config_descriptor() -> ScalarConfigDescriptor {
    ScalarConfigDescriptor {
        subsystem_key: SCANNER_SUB_SYS,
        default_kvs: &scanner::DEFAULT_KVS,
        valid_keys: SCANNER_KEYS,
    }
}

fn storage_class_config_descriptor() -> ScalarConfigDescriptor {
    ScalarConfigDescriptor {
        subsystem_key: STORAGE_CLASS_SUB_SYS,
        default_kvs: &storageclass::DEFAULT_KVS,
        valid_keys: &[
            storageclass::CLASS_STANDARD,
            storageclass::CLASS_RRS,
            storageclass::OPTIMIZE,
            storageclass::INLINE_BLOCK,
        ],
    }
}

fn heal_config_descriptor() -> ScalarConfigDescriptor {
    ScalarConfigDescriptor {
        subsystem_key: HEAL_SUB_SYS,
        default_kvs: &heal::DEFAULT_KVS,
        valid_keys: HEAL_KEYS,
    }
}

fn notify_target_descriptors() -> [TargetConfigDescriptor; 9] {
    [
        TargetConfigDescriptor {
            external_key: "webhook",
            subsystem_key: NOTIFY_WEBHOOK_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_WEBHOOK_KVS,
            valid_keys: NOTIFY_WEBHOOK_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "amqp",
            subsystem_key: NOTIFY_AMQP_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_AMQP_KVS,
            valid_keys: NOTIFY_AMQP_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "kafka",
            subsystem_key: NOTIFY_KAFKA_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_KAFKA_KVS,
            valid_keys: NOTIFY_KAFKA_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "mqtt",
            subsystem_key: NOTIFY_MQTT_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_MQTT_KVS,
            valid_keys: NOTIFY_MQTT_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "mysql",
            subsystem_key: NOTIFY_MYSQL_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_MYSQL_KVS,
            valid_keys: NOTIFY_MYSQL_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "nats",
            subsystem_key: NOTIFY_NATS_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_NATS_KVS,
            valid_keys: NOTIFY_NATS_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "postgres",
            subsystem_key: NOTIFY_POSTGRES_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_POSTGRES_KVS,
            valid_keys: NOTIFY_POSTGRES_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "redis",
            subsystem_key: NOTIFY_REDIS_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_REDIS_KVS,
            valid_keys: NOTIFY_REDIS_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "pulsar",
            subsystem_key: NOTIFY_PULSAR_SUB_SYS,
            default_kvs: &notify::DEFAULT_NOTIFY_PULSAR_KVS,
            valid_keys: NOTIFY_PULSAR_KEYS,
        },
    ]
}

fn audit_target_descriptors() -> [TargetConfigDescriptor; 9] {
    [
        TargetConfigDescriptor {
            external_key: "webhook",
            subsystem_key: AUDIT_WEBHOOK_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_WEBHOOK_KVS,
            valid_keys: AUDIT_WEBHOOK_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "amqp",
            subsystem_key: AUDIT_AMQP_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_AMQP_KVS,
            valid_keys: AUDIT_AMQP_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "kafka",
            subsystem_key: AUDIT_KAFKA_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_KAFKA_KVS,
            valid_keys: AUDIT_KAFKA_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "mqtt",
            subsystem_key: AUDIT_MQTT_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_MQTT_KVS,
            valid_keys: AUDIT_MQTT_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "mysql",
            subsystem_key: AUDIT_MYSQL_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_MYSQL_KVS,
            valid_keys: AUDIT_MYSQL_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "nats",
            subsystem_key: AUDIT_NATS_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_NATS_KVS,
            valid_keys: AUDIT_NATS_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "postgres",
            subsystem_key: AUDIT_POSTGRES_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_POSTGRES_KVS,
            valid_keys: AUDIT_POSTGRES_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "pulsar",
            subsystem_key: AUDIT_PULSAR_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_PULSAR_KVS,
            valid_keys: AUDIT_PULSAR_KEYS,
        },
        TargetConfigDescriptor {
            external_key: "redis",
            subsystem_key: AUDIT_REDIS_SUB_SYS,
            default_kvs: &audit::DEFAULT_AUDIT_REDIS_KVS,
            valid_keys: AUDIT_REDIS_KEYS,
        },
    ]
}

// STS identity and mapping filenames contain the temporary access key.
fn config_trace_file(file: &str) -> &str {
    if file.starts_with("config/iam/sts/") {
        "config/iam/sts/[redacted]"
    } else if file.starts_with("config/iam/policydb/sts-users/") {
        "config/iam/policydb/sts-users/[redacted]"
    } else {
        file
    }
}

#[instrument(level = "trace", skip(api, file), fields(file = %config_trace_file(file)))]
pub async fn read_config<S>(api: Arc<S>, file: &str) -> Result<Vec<u8>>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    let (data, _obj) = read_config_with_metadata(api, file, &ObjectOptions::default()).await?;
    Ok(data)
}

pub(crate) async fn read_config_limited_preserve_empty<S>(api: Arc<S>, file: &str, max_bytes: usize) -> Result<Vec<u8>>
where
    S: EcstoreObjectIO,
{
    let (data, _obj) = read_config_limited_preserve_empty_with_metadata(api, file, max_bytes).await?;
    Ok(data)
}

pub(crate) async fn read_config_limited<S>(api: Arc<S>, file: &str, max_bytes: usize) -> Result<Vec<u8>>
where
    S: EcstoreObjectIO,
{
    let (data, _obj) = read_config_with_metadata_inner(api, file, &ObjectOptions::default(), false, Some(max_bytes)).await?;
    Ok(data)
}

pub(crate) async fn read_config_limited_preserve_empty_with_metadata<S>(
    api: Arc<S>,
    file: &str,
    max_bytes: usize,
) -> Result<(Vec<u8>, ObjectInfo)>
where
    S: EcstoreObjectIO,
{
    read_config_with_metadata_inner(api, file, &ObjectOptions::default(), true, Some(max_bytes)).await
}

pub(crate) async fn read_config_limited_preserve_empty_with_metadata_opts<S>(
    api: Arc<S>,
    file: &str,
    opts: &ObjectOptions,
    max_bytes: usize,
) -> Result<(Vec<u8>, ObjectInfo)>
where
    S: EcstoreObjectIO,
{
    read_config_with_metadata_inner(api, file, opts, true, Some(max_bytes)).await
}

/// Read an existing config object without treating an empty payload as absent.
/// Callers that validate their own payload format need to distinguish corruption
/// from `ConfigNotFound`.
pub(crate) async fn read_config_preserve_empty<S>(api: Arc<S>, file: &str) -> Result<Vec<u8>>
where
    S: EcstoreObjectIO,
{
    let (data, _obj) = read_config_with_metadata_inner(api, file, &ObjectOptions::default(), true, None).await?;
    Ok(data)
}

/// Read config bytes and metadata while preserving an existing empty payload.
pub(crate) async fn read_config_preserve_empty_with_metadata_opts<S>(
    api: Arc<S>,
    file: &str,
    opts: &ObjectOptions,
) -> Result<(Vec<u8>, ObjectInfo)>
where
    S: EcstoreObjectIO,
{
    read_config_with_metadata_inner(api, file, opts, true, None).await
}

pub async fn read_config_no_lock<S>(api: Arc<S>, file: &str) -> Result<Vec<u8>>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    let (data, _obj) = read_config_with_metadata(
        api,
        file,
        &ObjectOptions {
            no_lock: true,
            ..Default::default()
        },
    )
    .await?;
    Ok(data)
}

pub(crate) async fn read_config_no_lock_preserve_empty_with_metadata<S>(api: Arc<S>, file: &str) -> Result<(Vec<u8>, ObjectInfo)>
where
    S: EcstoreObjectIO,
{
    read_config_no_lock_preserve_empty_with_metadata_inner(api, file, false).await
}

pub(crate) async fn read_config_no_lock_preserve_empty_with_metadata_no_repair<S>(
    api: Arc<S>,
    file: &str,
) -> Result<(Vec<u8>, ObjectInfo)>
where
    S: EcstoreObjectIO,
{
    read_config_no_lock_preserve_empty_with_metadata_inner(api, file, true).await
}

async fn read_config_no_lock_preserve_empty_with_metadata_inner<S>(
    api: Arc<S>,
    file: &str,
    suppress_read_repair: bool,
) -> Result<(Vec<u8>, ObjectInfo)>
where
    S: EcstoreObjectIO,
{
    read_config_with_metadata_inner(
        api,
        file,
        &ObjectOptions {
            no_lock: true,
            suppress_read_repair,
            ..Default::default()
        },
        true,
        None,
    )
    .await
}

pub async fn read_config_with_metadata<S>(api: Arc<S>, file: &str, opts: &ObjectOptions) -> Result<(Vec<u8>, ObjectInfo)>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    read_config_with_metadata_inner(api, file, opts, false, None).await
}

async fn read_config_with_metadata_inner<S>(
    api: Arc<S>,
    file: &str,
    opts: &ObjectOptions,
    preserve_empty: bool,
    max_bytes: Option<usize>,
) -> Result<(Vec<u8>, ObjectInfo)>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    let h = HeaderMap::new();
    let read = api.get_object_reader(RUSTFS_META_BUCKET, file, None, h, opts);
    #[cfg(feature = "diagnostic-read-version-caller")]
    let read = crate::cluster::rpc::runtime_sources::with_read_version_entry(
        rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::ConfigRead,
        read,
    );
    let mut rd = read.await.map_err(|err| {
        if err == Error::FileNotFound || matches!(err, Error::ObjectNotFound(_, _)) {
            Error::ConfigNotFound
        } else {
            warn!("read_config_with_metadata: err: {:?}, file: {}", err, file);
            err
        }
    })?;

    let data = if let Some(max_bytes) = max_bytes {
        let object_size = usize::try_from(rd.object_info.size).map_err(|_| Error::CorruptedFormat)?;
        if object_size > max_bytes {
            return Err(Error::CorruptedFormat);
        }

        let read_limit = max_bytes.checked_add(1).ok_or(Error::CorruptedFormat)?;
        let mut data = Vec::with_capacity(read_limit.min(64 * 1024));
        (&mut rd)
            .take(u64::try_from(read_limit).map_err(|_| Error::CorruptedFormat)?)
            .read_to_end(&mut data)
            .await?;
        if data.len() > max_bytes {
            return Err(Error::CorruptedFormat);
        }
        data
    } else {
        rd.read_all().await?
    };

    if data.is_empty() && !preserve_empty {
        return Err(Error::ConfigNotFound);
    }

    Ok((data, rd.object_info))
}

#[instrument(skip(api, file, data), fields(file = %config_trace_file(file)))]
pub async fn save_config<S>(api: Arc<S>, file: &str, data: Vec<u8>) -> Result<()>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    save_config_with_opts(
        api,
        file,
        data,
        &ObjectOptions {
            max_parity: true,
            ..Default::default()
        },
    )
    .await
}

pub async fn save_config_no_lock<S>(
    api: Arc<S>,
    file: &str,
    data: Vec<u8>,
    guard: &crate::object_api::WriteCommitGuard,
) -> Result<()>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    let mut opts = ObjectOptions {
        max_parity: true,
        write_completion: crate::object_api::WriteCompletion::TailDrained,
        ..Default::default()
    };
    opts.add_write_commit_guard(guard);
    save_config_with_opts(api, file, data, &opts).await
}

/// `delete_config` with `no_lock` set — for callers already holding the
/// config object's namespace lock (e.g. inside `with_config_object_write_lock`),
/// where the locked variant would self-deadlock.
pub async fn delete_config_no_lock<S>(api: Arc<S>, file: &str) -> Result<()>
where
    S: ObjectOperations<
            Error = Error,
            ObjectInfo = ObjectInfo,
            ObjectOptions = ObjectOptions,
            FileInfo = FileInfo,
            ObjectToDelete = ObjectToDelete,
            DeletedObject = DeletedObject,
        >,
{
    match api
        .delete_object(
            RUSTFS_META_BUCKET,
            file,
            ObjectOptions {
                delete_prefix: true,
                delete_prefix_object: true,
                no_lock: true,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(err) => {
            if err == Error::FileNotFound || matches!(err, Error::ObjectNotFound(_, _)) {
                Err(Error::ConfigNotFound)
            } else {
                Err(err)
            }
        }
    }
}

#[instrument(skip(api, file), fields(file = %config_trace_file(file)))]
pub async fn delete_config<S>(api: Arc<S>, file: &str) -> Result<()>
where
    S: ObjectOperations<
            Error = Error,
            ObjectInfo = ObjectInfo,
            ObjectOptions = ObjectOptions,
            FileInfo = FileInfo,
            ObjectToDelete = ObjectToDelete,
            DeletedObject = DeletedObject,
        >,
{
    match api
        .delete_object(
            RUSTFS_META_BUCKET,
            file,
            ObjectOptions {
                delete_prefix: true,
                delete_prefix_object: true,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(err) => {
            if err == Error::FileNotFound || matches!(err, Error::ObjectNotFound(_, _)) {
                Err(Error::ConfigNotFound)
            } else {
                Err(err)
            }
        }
    }
}

pub async fn save_config_with_opts<S>(api: Arc<S>, file: &str, data: Vec<u8>, opts: &ObjectOptions) -> Result<()>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    save_config_with_opts_inner(api, file, data, opts, true).await.map(|_| ())
}

/// Saves a configuration object without logging an error for a retryable caller-owned failure.
pub async fn save_config_with_opts_quiet<S>(api: Arc<S>, file: &str, data: Vec<u8>, opts: &ObjectOptions) -> Result<()>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    save_config_with_opts_inner(api, file, data, opts, false).await.map(|_| ())
}

pub(crate) async fn save_config_with_opts_and_metadata<S>(
    api: Arc<S>,
    file: &str,
    data: Vec<u8>,
    opts: &ObjectOptions,
) -> Result<ObjectInfo>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    save_config_with_opts_inner(api, file, data, opts, true).await
}

async fn save_config_with_opts_inner<S>(
    api: Arc<S>,
    file: &str,
    data: Vec<u8>,
    opts: &ObjectOptions,
    log_error: bool,
) -> Result<ObjectInfo>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    let mut put_data = PutObjReader::from_vec(data);
    let write = api.put_object(RUSTFS_META_BUCKET, file, &mut put_data, opts);
    #[cfg(feature = "diagnostic-read-version-caller")]
    let write = crate::cluster::rpc::runtime_sources::with_read_version_entry(
        rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::ConfigWrite,
        async {
            crate::cluster::rpc::runtime_sources::observe_read_version_context_boundary(
                rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::ConfigWrite,
            );
            write.await
        },
    );
    match write.await {
        Ok(object_info) => Ok(object_info),
        Err(err) => {
            if log_error {
                error!("save_config_with_opts: err: {:?}, file: {}", err, file);
            }
            Err(map_system_metadata_write_error(err, file))
        }
    }
}

/// A system metadata volume outage must remain retryable instead of being
/// exposed as the user-facing bucket-not-found response.
pub(crate) fn map_system_metadata_write_error(err: Error, file: &str) -> Error {
    match err {
        Error::BucketNotFound(_) | Error::VolumeNotFound => {
            Error::InsufficientWriteQuorum(RUSTFS_META_BUCKET.to_string(), file.to_string())
        }
        other => other,
    }
}

fn new_server_config() -> Config {
    Config::new()
}

async fn new_and_save_server_config<S>(api: Arc<S>) -> Result<Config>
where
    S: EcstoreObjectIO + StorageAdminApi + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    let snapshot = read_server_config_snapshot(api.clone()).await?;
    if snapshot.object_exists() {
        return Ok(snapshot.config.clone());
    }
    let cfg = new_server_config();
    save_server_config_snapshot(api, &cfg, &snapshot).await?;

    Ok(cfg)
}

async fn new_and_save_server_config_no_lock<S>(api: Arc<S>, guard: &crate::object_api::WriteCommitGuard) -> Result<Config>
where
    S: EcstoreObjectIO + StorageAdminApi,
{
    let cfg = new_server_config();
    save_server_config_no_lock(api, &cfg, guard).await?;
    Ok(cfg)
}

fn get_config_file() -> String {
    server_config_path()
}

pub fn server_config_path() -> String {
    SERVER_CONFIG_OBJECT.to_string()
}

fn server_config_transaction_lock_path() -> String {
    format!("{}{CONFIG_TRANSACTION_LOCK_SUFFIX}", server_config_path())
}

fn storage_class_kvs_mut(cfg: &mut Config) -> &mut KVS {
    let sub_cfg = cfg.0.entry(STORAGE_CLASS_SUB_SYS.to_string()).or_insert_with(|| {
        let mut section = HashMap::new();
        section.insert(DEFAULT_DELIMITER.to_string(), storageclass::DEFAULT_KVS.clone());
        section
    });
    sub_cfg
        .entry(DEFAULT_DELIMITER.to_string())
        .or_insert_with(|| storageclass::DEFAULT_KVS.clone())
}

fn parse_storage_class_value(value: &Value) -> Option<String> {
    match value {
        Value::String(v) => Some(v.trim().to_string()),
        Value::Object(m) => m
            .get("parity")
            .and_then(Value::as_u64)
            .map(|parity| if parity == 0 { String::new() } else { format!("EC:{parity}") }),
        _ => None,
    }
}

fn parse_inline_block_value(value: &Value) -> Option<String> {
    match value {
        Value::String(v) if !v.trim().is_empty() => Some(v.trim().to_string()),
        Value::Number(v) => Some(v.to_string()),
        _ => None,
    }
}

fn parse_oidc_scalar_value(key: &str, value: &Value) -> Option<String> {
    match value {
        Value::String(v) => Some(v.trim().to_string()),
        Value::Bool(v) if key == ENABLE_KEY || key == OIDC_REDIRECT_URI_DYNAMIC => Some(if *v {
            EnableState::On.to_string()
        } else {
            EnableState::Off.to_string()
        }),
        Value::Bool(v) => Some(v.to_string()),
        Value::Number(v) => Some(v.to_string()),
        Value::Array(values) if COMMA_SEPARATED_LISTS.contains(&key) => {
            let values_str = values
                .iter()
                .filter_map(Value::as_str)
                .map(str::trim)
                .filter(|val| !val.is_empty())
                .collect::<Vec<_>>()
                .join(",");
            Some(values_str)
        }
        Value::Null => None,
        _ => None,
    }
}

fn decode_oidc_provider_object(provider: &Map<String, Value>) -> KVS {
    let mut kvs = oidc::DEFAULT_IDENTITY_OPENID_KVS.clone();

    for (key, value) in provider {
        if !IDENTITY_OPENID_KEYS.contains(&key.as_str()) || key == COMMENT_KEY {
            continue;
        }

        if let Some(parsed) = parse_oidc_scalar_value(key, value) {
            kvs.insert(key.clone(), parsed);
        }
    }

    kvs
}

fn apply_external_oidc_map(cfg: &mut Config, root: &Map<String, Value>) -> bool {
    let oidc_root = root.get("openid").or_else(|| root.get(IDENTITY_OPENID_SUB_SYS));
    let Some(Value::Object(oidc_obj)) = oidc_root else {
        return false;
    };

    if oidc_obj.is_empty() {
        return false;
    }

    let subsystem = cfg.0.entry(IDENTITY_OPENID_SUB_SYS.to_string()).or_default();
    let mut applied = false;

    for (raw_instance, provider) in oidc_obj {
        let instance_key = if raw_instance == "default" {
            DEFAULT_DELIMITER.to_string()
        } else {
            raw_instance.to_string()
        };

        match provider {
            Value::Object(provider_obj) => {
                subsystem.insert(instance_key, decode_oidc_provider_object(provider_obj));
                applied = true;
            }
            Value::Array(_) => {
                if let Ok(kvs) = serde_json::from_value::<KVS>(provider.clone()) {
                    subsystem.insert(instance_key, kvs);
                    applied = true;
                }
            }
            _ => {}
        }
    }

    applied
}

fn parse_target_scalar_value(key: &str, value: &Value) -> Option<String> {
    if key == COMMENT_KEY {
        return value.as_str().map(str::to_owned);
    }
    match value {
        Value::String(v) => Some(v.trim().to_string()),
        Value::Bool(v) if key == ENABLE_KEY || key == rustfs_config::WEBHOOK_SKIP_TLS_VERIFY => Some(if *v {
            EnableState::On.to_string()
        } else {
            EnableState::Off.to_string()
        }),
        Value::Bool(v) => Some(v.to_string()),
        Value::Number(v) => Some(v.to_string()),
        Value::Null => None,
        _ => None,
    }
}

fn decode_scalar_config_object(
    config_obj: &Map<String, Value>,
    descriptor: ScalarConfigDescriptor,
    diagnostics: &mut CompatibilityDiagnostics,
) -> Result<KVS> {
    let mut overrides = KVS::new();
    for (key, value) in config_obj {
        if !descriptor.valid_keys.contains(&key.as_str()) || key == COMMENT_KEY {
            if key != "default" && key != DEFAULT_DELIMITER && key != COMMENT_KEY {
                diagnostics.unknown_key(descriptor.subsystem_key, key);
            }
            continue;
        }

        let parsed = parse_target_scalar_value(key, value).ok_or_else(|| {
            Error::other(format!(
                "invalid external {} config value for {key}: expected a scalar",
                descriptor.subsystem_key
            ))
        })?;
        overrides.insert(key.clone(), parsed);
    }

    Ok(overrides)
}

fn decode_scalar_config_value(
    config_value: &Value,
    descriptor: ScalarConfigDescriptor,
    diagnostics: &mut CompatibilityDiagnostics,
) -> Result<KVS> {
    match config_value {
        Value::Object(config_obj) => {
            let mut overrides = match config_obj.get("default").or_else(|| config_obj.get(DEFAULT_DELIMITER)) {
                Some(value) => decode_scalar_config_value(value, descriptor, diagnostics)?,
                None => KVS::new(),
            };
            let direct = decode_scalar_config_object(config_obj, descriptor, diagnostics)?;
            if !direct.is_empty() {
                overrides.extend(direct);
            }
            Ok(overrides)
        }
        Value::Array(entries) => {
            let mut overrides = KVS::new();
            for entry in entries {
                let entry = entry.as_object().ok_or_else(|| {
                    Error::other(format!("invalid external {} KVS entry: expected an object", descriptor.subsystem_key))
                })?;
                let key = entry.get("key").and_then(Value::as_str).ok_or_else(|| {
                    Error::other(format!("invalid external {} KVS entry: missing string key", descriptor.subsystem_key))
                })?;
                if !descriptor.valid_keys.contains(&key) || key == COMMENT_KEY {
                    if key != COMMENT_KEY {
                        diagnostics.unknown_key(descriptor.subsystem_key, key);
                    }
                    continue;
                }
                let value = entry
                    .get("value")
                    .and_then(|value| parse_target_scalar_value(key, value))
                    .ok_or_else(|| {
                        Error::other(format!(
                            "invalid external {} config value for {key}: expected a scalar",
                            descriptor.subsystem_key
                        ))
                    })?;
                overrides.insert(key.to_string(), value);
            }
            Ok(overrides)
        }
        // Scalar and null section shapes (`"heal": ""`, `"scanner": null`,
        // `"heal": {"default": null}`) are legacy remnants that carry no
        // decodable settings; failing the whole config decode over them bricks
        // every consumer of the persisted config (startup falls back to the
        // default config, the admin config API cannot read-modify-write, and
        // the notify reconciler retries forever). Ignore them with a deduped
        // compatibility diagnostic instead; the next config save scrubs them (see
        // `normalize_scalar_section_seed`). Malformed values inside object or
        // KVS-array shapes stay hard errors above — those shapes are where
        // data (including fields from newer versions) can live.
        _ => {
            diagnostics.legacy_shape(descriptor.subsystem_key, config_value);
            Ok(KVS::new())
        }
    }
}

fn apply_external_scalar_config_map(
    cfg: &mut Config,
    root: &Map<String, Value>,
    descriptor: ScalarConfigDescriptor,
    diagnostics: &mut CompatibilityDiagnostics,
) -> Result<bool> {
    let Some(config_value) = root.get(descriptor.subsystem_key) else {
        return Ok(false);
    };
    if descriptor.subsystem_key == HEAL_SUB_SYS && config_value.is_null() {
        return Ok(false);
    }
    let overrides = decode_scalar_config_value(config_value, descriptor, diagnostics)?;

    if overrides.is_empty() {
        return Ok(false);
    }

    let kvs = cfg
        .0
        .entry(descriptor.subsystem_key.to_string())
        .or_default()
        .entry(DEFAULT_DELIMITER.to_string())
        .or_insert_with(|| (**descriptor.default_kvs).clone());
    kvs.extend(overrides);
    Ok(true)
}

fn decode_target_instance_object(instance: &Map<String, Value>, valid_keys: &[&str]) -> KVS {
    let mut kvs = KVS::new();

    for (key, value) in instance {
        if !valid_keys.contains(&key.as_str()) {
            continue;
        }

        if let Some(parsed) = parse_target_scalar_value(key, value) {
            kvs.insert(key.clone(), parsed);
        }
    }

    // A legacy note alone must not create a target inheriting enabled defaults.
    if matches!(kvs.0.as_slice(), [field] if field.key == COMMENT_KEY) {
        return KVS::new();
    }
    kvs
}

fn decode_target_instance_value(value: &Value, valid_keys: &[&str]) -> Option<KVS> {
    match value {
        Value::Object(instance) => Some(decode_target_instance_object(instance, valid_keys)),
        Value::Array(_) => serde_json::from_value::<KVS>(value.clone()).ok(),
        _ => None,
    }
}

fn is_target_instance_shorthand(section: &Map<String, Value>, valid_keys: &[&str]) -> bool {
    section
        .iter()
        .any(|(key, value)| valid_keys.contains(&key.as_str()) && parse_target_scalar_value(key, value).is_some())
}

fn apply_external_target_section(
    cfg: &mut Config,
    notify_obj: &Map<String, Value>,
    external_key: &str,
    subsystem_key: &str,
    default_kvs: &KVS,
    valid_keys: &[&str],
) -> bool {
    let Some(Value::Object(section_obj)) = notify_obj.get(external_key).or_else(|| notify_obj.get(subsystem_key)) else {
        return false;
    };

    if section_obj.is_empty() {
        return false;
    }

    let subsystem = cfg.0.entry(subsystem_key.to_string()).or_default();
    let mut applied = false;

    if is_target_instance_shorthand(section_obj, valid_keys) {
        let kvs = decode_target_instance_object(section_obj, valid_keys);
        if !kvs.is_empty() {
            let mut merged = default_kvs.clone();
            merged.extend(kvs);
            subsystem.insert(DEFAULT_DELIMITER.to_string(), merged);
            applied = true;
        }
        return applied;
    }

    for (raw_instance, value) in section_obj {
        let Some(mut kvs) = decode_target_instance_value(value, valid_keys) else {
            continue;
        };
        if kvs.is_empty() {
            continue;
        }

        let instance_key = if raw_instance == "default" {
            DEFAULT_DELIMITER.to_string()
        } else {
            raw_instance.to_string()
        };

        if instance_key == DEFAULT_DELIMITER {
            let mut merged = default_kvs.clone();
            merged.extend(kvs);
            kvs = merged;
        }

        subsystem.insert(instance_key, kvs);
        applied = true;
    }

    applied
}

fn apply_external_target_descriptors(
    cfg: &mut Config,
    section_obj: &Map<String, Value>,
    descriptors: &[TargetConfigDescriptor],
) -> bool {
    let mut applied = false;
    for descriptor in descriptors {
        applied |= apply_external_target_section(
            cfg,
            section_obj,
            descriptor.external_key,
            descriptor.subsystem_key,
            descriptor.default_kvs,
            descriptor.valid_keys,
        );
    }
    applied
}

fn apply_external_notify_map(cfg: &mut Config, root: &Map<String, Value>) -> bool {
    let Some(Value::Object(notify_obj)) = root.get("notify") else {
        return false;
    };

    apply_external_target_descriptors(cfg, notify_obj, &notify_target_descriptors())
}

fn apply_external_audit_map(cfg: &mut Config, root: &Map<String, Value>) -> bool {
    let audit_root = root.get("audit").or_else(|| root.get("logger")).and_then(Value::as_object);
    let Some(audit_obj) = audit_root else {
        return false;
    };

    apply_external_target_descriptors(cfg, audit_obj, &audit_target_descriptors())
}

fn apply_external_storage_class_map(cfg: &mut Config, root: &Map<String, Value>) -> Result<bool> {
    let sc = root.get("storageclass").or_else(|| root.get("storage_class"));
    let Some(Value::Object(sc_obj)) = sc else {
        return Ok(false);
    };

    let mut applied = false;
    let kvs = storage_class_kvs_mut(cfg);
    if let Some(nested) = sc_obj.get("default").or_else(|| sc_obj.get(DEFAULT_DELIMITER)) {
        let values =
            decode_scalar_config_value(nested, storage_class_config_descriptor(), &mut CompatibilityDiagnostics::default())?;
        applied = !values.is_empty();
        kvs.extend(values);
    }

    if let Some(v) = sc_obj.get("standard").and_then(parse_storage_class_value) {
        kvs.insert(storageclass::CLASS_STANDARD.to_string(), v);
        applied = true;
    }
    if let Some(v) = sc_obj.get("rrs").and_then(parse_storage_class_value) {
        kvs.insert(storageclass::CLASS_RRS.to_string(), v);
        applied = true;
    }
    if let Some(Value::String(v)) = sc_obj.get("optimize")
        && !v.trim().is_empty()
    {
        kvs.insert(storageclass::OPTIMIZE.to_string(), v.clone());
        applied = true;
    }
    if let Some(v) = sc_obj.get("inline_block").and_then(parse_inline_block_value) {
        kvs.insert(storageclass::INLINE_BLOCK.to_string(), v);
        applied = true;
    }

    Ok(applied)
}

const INVALID_CONSOLE_STORAGE_UNITS_MODE: &str = "\0invalid";

fn decode_server_config_blob(data: &[u8]) -> Result<Config> {
    let maintenance = super::vector_maintenance::decode(data)?;
    if let Ok(mut cfg) = Config::unmarshal(data) {
        if let Some(values) = maintenance {
            super::vector_maintenance::install(&mut cfg, values);
        }
        return Ok(cfg);
    }

    let value: Value = serde_json::from_slice(data)?;
    let Value::Object(root) = value else {
        return Err(Error::other("unrecognized external server config shape"));
    };

    let mut cfg = Config::new();
    let mut diagnostics = CompatibilityDiagnostics::default();
    let has_maintenance = maintenance.is_some();
    if let Some(values) = maintenance {
        super::vector_maintenance::install(&mut cfg, values);
    }
    let has_storage = apply_external_storage_class_map(&mut cfg, &root)?;
    let has_scanner = apply_external_scalar_config_map(&mut cfg, &root, scanner_config_descriptor(), &mut diagnostics)?;
    let has_heal = apply_external_scalar_config_map(&mut cfg, &root, heal_config_descriptor(), &mut diagnostics)?;
    let has_oidc = apply_external_oidc_map(&mut cfg, &root);
    let has_notify = apply_external_notify_map(&mut cfg, &root);
    let has_audit = apply_external_audit_map(&mut cfg, &root);
    let has_storage_units = if let Some(section) = root.get(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS) {
        // Presentation-only corruption must not make storage configuration unreadable.
        // Retain a sentinel so the narrow GET fails instead of claiming the default.
        let mode = section
            .as_object()
            .and_then(|section| section.get(rustfs_config::CONSOLE_STORAGE_UNITS_MODE))
            .and_then(Value::as_str)
            .unwrap_or(INVALID_CONSOLE_STORAGE_UNITS_MODE);
        cfg.0
            .entry(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS.to_owned())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_owned())
            .or_default()
            .insert(rustfs_config::CONSOLE_STORAGE_UNITS_MODE.to_owned(), mode.to_owned());
        true
    } else {
        false
    };
    let has_header = root.contains_key("version") || root.contains_key("region") || root.contains_key("credential");
    if !has_storage
        && !has_scanner
        && !has_heal
        && !has_oidc
        && !has_notify
        && !has_audit
        && !has_storage_units
        && !has_header
        && !has_maintenance
    {
        return Err(Error::other("unrecognized external server config shape"));
    }
    diagnostics.report();
    Ok(cfg)
}

/// True when a persisted scanner/heal section value is a shape the decoder
/// warn-ignores instead of decoding: a bare scalar or null, or an object whose
/// nested `default`/`_` member is such a shape. Object and KVS-array shapes
/// with decodable structure are never ignorable — they are where data
/// (including fields written by newer versions) can live.
fn scalar_section_shape_is_ignorable(value: &Value) -> bool {
    match value {
        Value::Object(config_obj) => config_obj
            .get("default")
            .or_else(|| config_obj.get(DEFAULT_DELIMITER))
            .is_some_and(scalar_section_shape_is_ignorable),
        Value::Array(_) => false,
        _ => true,
    }
}

/// Strip warn-ignored scalar section shapes (see
/// [`scalar_section_shape_is_ignorable`]) from a scanner/heal seed value so the
/// canonical rewrite drops the remnant instead of preserving it verbatim, which
/// would keep tripping the decoder on every future read.
fn normalize_scalar_section_seed(existing: Option<Value>) -> Option<Value> {
    match existing? {
        Value::Object(mut config_obj) => {
            for nested_key in ["default", DEFAULT_DELIMITER] {
                if config_obj.get(nested_key).is_some_and(scalar_section_shape_is_ignorable) {
                    let nested = config_obj.remove(nested_key);
                    if let Some(normalized) = normalize_scalar_section_seed(nested) {
                        config_obj.insert(nested_key.to_string(), normalized);
                    }
                }
            }
            (!config_obj.is_empty()).then_some(Value::Object(config_obj))
        }
        value if scalar_section_shape_is_ignorable(&value) => None,
        value => Some(value),
    }
}

fn parse_object_seed(data: &[u8]) -> Option<Map<String, Value>> {
    let value: Value = serde_json::from_slice(data).ok()?;
    value.as_object().cloned()
}

fn build_storageclass_object(cfg: &Config) -> Map<String, Value> {
    let kvs = cfg.get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER).unwrap_or_default();
    let mut sc_obj = Map::new();
    sc_obj.insert(
        "standard".to_string(),
        Value::String(kvs.lookup(storageclass::CLASS_STANDARD).unwrap_or_default()),
    );
    sc_obj.insert("rrs".to_string(), Value::String(kvs.lookup(storageclass::CLASS_RRS).unwrap_or_default()));
    let optimize = kvs
        .lookup(storageclass::OPTIMIZE)
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| "availability".to_string());
    sc_obj.insert("optimize".to_string(), Value::String(optimize));
    if let Some(v) = kvs.lookup(storageclass::INLINE_BLOCK).filter(|v| !v.trim().is_empty()) {
        sc_obj.insert("inline_block".to_string(), Value::String(v));
    }
    sc_obj
}

fn build_scalar_config_object(cfg: &Config, descriptor: ScalarConfigDescriptor) -> Map<String, Value> {
    let kvs = cfg.get_value(descriptor.subsystem_key, DEFAULT_DELIMITER).unwrap_or_default();
    build_target_instance_diff_object(&kvs, descriptor.default_kvs, descriptor.valid_keys, descriptor.default_kvs)
}

fn rendered_scalar_config_kvs_entries(rendered: &HashMap<String, String>) -> Vec<Value> {
    let mut entries = Vec::with_capacity(rendered.len());
    let mut rendered = rendered.iter().collect::<Vec<_>>();
    rendered.sort_by_key(|(key, _)| *key);
    for (key, value) in rendered {
        let mut entry = Map::new();
        entry.insert("key".to_string(), Value::String(key.clone()));
        entry.insert("value".to_string(), Value::String(value.clone()));
        entry.insert("hidden_if_empty".to_string(), Value::Bool(false));
        entries.push(Value::Object(entry));
    }
    entries
}

fn has_extra_kvs_attributes(entry: &Map<String, Value>) -> bool {
    entry
        .keys()
        .any(|key| !matches!(key.as_str(), "key" | "value" | "hidden_if_empty" | "hiddenIfEmpty"))
}

fn sync_rendered_scalar_config_value(
    existing: Option<Value>,
    rendered: &Map<String, Value>,
    descriptor: ScalarConfigDescriptor,
) -> Result<Option<Value>> {
    match existing {
        Some(Value::Object(mut config_obj)) => {
            let nested_key = if config_obj.contains_key("default") {
                Some("default")
            } else if config_obj.contains_key(DEFAULT_DELIMITER) {
                Some(DEFAULT_DELIMITER)
            } else {
                None
            };

            let direct_had_known = config_obj.keys().any(|key| descriptor.valid_keys.contains(&key.as_str()));
            for key in descriptor.valid_keys {
                config_obj.remove(*key);
            }

            // Clear shadow overrides too: removing the preferred branch must
            // never expose a stale value from the other default alias.
            for alias in ["default", DEFAULT_DELIMITER] {
                let Some(nested) = config_obj.remove(alias) else {
                    continue;
                };
                let empty = Map::new();
                let desired = if !direct_had_known && Some(alias) == nested_key {
                    rendered
                } else {
                    &empty
                };
                if let Some(value) = sync_rendered_scalar_config_value(Some(nested), desired, descriptor)? {
                    config_obj.insert(alias.to_string(), value);
                }
            }

            if direct_had_known || nested_key.is_none() {
                config_obj.extend(rendered.clone());
            }

            Ok((!config_obj.is_empty()).then_some(Value::Object(config_obj)))
        }
        Some(Value::Array(entries)) => {
            let mut pending = rendered
                .iter()
                .map(|(key, value)| {
                    parse_target_scalar_value(key, value)
                        .map(|value| (key.clone(), value))
                        .ok_or_else(|| {
                            Error::other(format!(
                                "{} config value for {key} cannot be represented as KVS",
                                descriptor.subsystem_key
                            ))
                        })
                })
                .collect::<Result<HashMap<_, _>>>()?;
            let desired = pending.clone();
            let mut updated = Vec::with_capacity(entries.len().saturating_add(pending.len()));
            for entry in entries {
                let Some(entry_obj) = entry.as_object() else {
                    updated.push(entry);
                    continue;
                };
                let Some(key) = entry_obj.get("key").and_then(Value::as_str) else {
                    updated.push(entry);
                    continue;
                };
                if !descriptor.valid_keys.contains(&key) {
                    updated.push(entry);
                    continue;
                }
                pending.remove(key);
                let value = desired
                    .get(key)
                    .cloned()
                    .or_else(|| has_extra_kvs_attributes(entry_obj).then(|| descriptor.default_kvs.get(key)));
                let Some(value) = value else {
                    continue;
                };
                let mut entry_obj = entry_obj.clone();
                entry_obj.insert("value".to_string(), Value::String(value));
                updated.push(Value::Object(entry_obj));
            }
            updated.extend(rendered_scalar_config_kvs_entries(&pending));
            Ok((!updated.is_empty()).then_some(Value::Array(updated)))
        }
        Some(value) if rendered.is_empty() => Ok(Some(value)),
        _ if rendered.is_empty() => Ok(None),
        _ => Ok(Some(Value::Object(rendered.clone()))),
    }
}

fn build_oidc_provider_object(kvs: &KVS) -> Map<String, Value> {
    let mut provider = Map::new();

    for kv in &kvs.0 {
        if kv.key == COMMENT_KEY || (kv.hidden_if_empty && kv.value.trim().is_empty()) {
            continue;
        }

        if kv.value.trim().is_empty() {
            continue;
        }

        if kv.key == ENABLE_KEY || kv.key == OIDC_REDIRECT_URI_DYNAMIC {
            let enabled = kv
                .value
                .parse::<EnableState>()
                .map(|state| state.is_enabled())
                .unwrap_or(false);
            provider.insert(kv.key.clone(), Value::Bool(enabled));
            continue;
        }

        if COMMA_SEPARATED_LISTS.contains(&kv.key.as_str()) {
            let values = kv
                .value
                .split(',')
                .map(str::trim)
                .filter(|val| !val.is_empty())
                .map(|val| Value::String(val.to_string()))
                .collect::<Vec<_>>();
            provider.insert(kv.key.clone(), Value::Array(values));
            continue;
        }

        provider.insert(kv.key.clone(), Value::String(kv.value.clone()));
    }

    provider
}

fn build_oidc_object(cfg: &Config) -> Map<String, Value> {
    let Some(subsystem) = cfg.0.get(IDENTITY_OPENID_SUB_SYS) else {
        return Map::new();
    };

    let mut providers = subsystem.iter().collect::<Vec<_>>();
    providers.sort_by_key(|(lhs, _)| *lhs);

    let mut oidc_obj = Map::new();
    for (instance_key, kvs) in providers {
        if kvs
            .lookup(rustfs_config::oidc::OIDC_CONFIG_URL)
            .unwrap_or_default()
            .trim()
            .is_empty()
        {
            continue;
        }

        let provider = build_oidc_provider_object(kvs);
        if provider.is_empty() {
            continue;
        }

        let external_key = if instance_key == DEFAULT_DELIMITER {
            "default".to_string()
        } else {
            instance_key.clone()
        };
        oidc_obj.insert(external_key, Value::Object(provider));
    }

    oidc_obj
}

fn sync_rendered_oidc_provider(existing: Value, rendered: Option<&Value>) -> Option<Value> {
    match existing {
        Value::Object(mut provider) => {
            for key in IDENTITY_OPENID_KEYS {
                provider.remove(*key);
            }
            if let Some(Value::Object(rendered)) = rendered {
                provider.extend(rendered.clone());
            }
            (!provider.is_empty()).then_some(Value::Object(provider))
        }
        Value::Array(entries) => {
            let mut pending = rendered
                .and_then(Value::as_object)
                .map(|rendered| {
                    rendered
                        .iter()
                        .filter_map(|(key, value)| parse_oidc_scalar_value(key, value).map(|value| (key.clone(), value)))
                        .collect::<HashMap<_, _>>()
                })
                .unwrap_or_default();
            let desired = pending.clone();
            let mut updated = Vec::with_capacity(entries.len().saturating_add(pending.len()));
            for entry in entries {
                let Some(entry_obj) = entry.as_object() else {
                    updated.push(entry);
                    continue;
                };
                let Some(key) = entry_obj.get("key").and_then(Value::as_str) else {
                    updated.push(entry);
                    continue;
                };
                if !IDENTITY_OPENID_KEYS.contains(&key) {
                    updated.push(entry);
                    continue;
                }
                pending.remove(key);
                let value = desired
                    .get(key)
                    .cloned()
                    .or_else(|| has_extra_kvs_attributes(entry_obj).then(|| oidc::DEFAULT_IDENTITY_OPENID_KVS.get(key)));
                let Some(value) = value else {
                    continue;
                };
                let mut entry_obj = entry_obj.clone();
                entry_obj.insert("value".to_string(), Value::String(value));
                updated.push(Value::Object(entry_obj));
            }
            updated.extend(rendered_scalar_config_kvs_entries(&pending));
            (!updated.is_empty()).then_some(Value::Array(updated))
        }
        value if rendered.is_none() => Some(value),
        _ => rendered.cloned(),
    }
}

fn sync_rendered_oidc_object(existing: Option<Value>, rendered: &Map<String, Value>) -> Option<Value> {
    let existing = match existing {
        Some(Value::Object(existing)) => existing,
        _ => Map::new(),
    };
    let mut merged = Map::new();
    for (provider_key, provider) in existing {
        if let Some(provider) = sync_rendered_oidc_provider(
            provider,
            rendered.get(if provider_key == DEFAULT_DELIMITER {
                "default"
            } else {
                &provider_key
            }),
        ) {
            merged.insert(provider_key, provider);
        }
    }
    for (provider_key, provider) in rendered {
        merged.entry(provider_key.clone()).or_insert_with(|| provider.clone());
    }
    (!merged.is_empty()).then_some(Value::Object(merged))
}

fn build_semantic_oidc_object(cfg: &Config) -> Map<String, Value> {
    let Some(subsystem) = cfg.0.get(IDENTITY_OPENID_SUB_SYS) else {
        return Map::new();
    };

    let mut providers = subsystem.iter().collect::<Vec<_>>();
    providers.sort_by_key(|(lhs, _)| *lhs);

    let mut oidc_obj = Map::new();
    for (instance_key, kvs) in providers {
        let mut normalized = oidc::DEFAULT_IDENTITY_OPENID_KVS.clone();
        normalized.extend(kvs.clone());

        if normalized
            .lookup(rustfs_config::oidc::OIDC_CONFIG_URL)
            .unwrap_or_default()
            .trim()
            .is_empty()
        {
            continue;
        }

        let provider = build_oidc_provider_object(&normalized);
        if provider.is_empty() {
            continue;
        }

        let external_key = if instance_key == DEFAULT_DELIMITER {
            "default".to_string()
        } else {
            instance_key.clone()
        };
        oidc_obj.insert(external_key, Value::Object(provider));
    }

    oidc_obj
}

fn is_target_bool_key(key: &str) -> bool {
    matches!(
        key,
        ENABLE_KEY
            | rustfs_config::AMQP_MANDATORY
            | rustfs_config::AMQP_PERSISTENT
            | rustfs_config::WEBHOOK_SKIP_TLS_VERIFY
            | rustfs_config::KAFKA_TLS_ENABLE
            | rustfs_config::MQTT_TLS_TRUST_LEAF_AS_CA
            | rustfs_config::NATS_TLS_REQUIRED
            | rustfs_config::PULSAR_TLS_ALLOW_INSECURE
            | rustfs_config::PULSAR_TLS_HOSTNAME_VERIFICATION
    )
}

fn parse_target_bool_scalar(value: &str) -> Option<bool> {
    if let Ok(state) = value.parse::<EnableState>() {
        return Some(state.is_enabled());
    }
    if let Ok(boolean) = value.parse::<bool>() {
        return Some(boolean);
    }
    None
}

fn target_scalar_values_equal(key: &str, lhs: &str, rhs: &str) -> bool {
    if is_target_bool_key(key)
        && let (Some(lhs), Some(rhs)) = (parse_target_bool_scalar(lhs), parse_target_bool_scalar(rhs))
    {
        return lhs == rhs;
    }

    lhs == rhs
}

fn encode_target_scalar_value(key: &str, value: &str) -> Value {
    if is_target_bool_key(key)
        && let Some(boolean) = parse_target_bool_scalar(value)
    {
        return Value::Bool(boolean);
    }

    Value::String(value.to_string())
}

fn is_hidden_if_empty(default_kvs: &KVS, key: &str) -> bool {
    default_kvs
        .0
        .iter()
        .find(|kv| kv.key == key)
        .map(|kv| kv.hidden_if_empty)
        .unwrap_or(false)
}

fn build_target_instance_diff_object(kvs: &KVS, baseline: &KVS, valid_keys: &[&str], default_kvs: &KVS) -> Map<String, Value> {
    let mut instance = Map::new();

    for key in valid_keys {
        let baseline_value = baseline.lookup(key).unwrap_or_default();
        let effective_value = kvs.lookup(key).unwrap_or_else(|| baseline_value.clone());

        if target_scalar_values_equal(key, &effective_value, &baseline_value) {
            continue;
        }

        if *key != COMMENT_KEY && effective_value.trim().is_empty() && baseline_value.trim().is_empty() {
            continue;
        }

        if is_hidden_if_empty(default_kvs, key) && effective_value.trim().is_empty() && baseline_value.trim().is_empty() {
            continue;
        }

        instance.insert((*key).to_string(), encode_target_scalar_value(key, &effective_value));
    }

    // Retain an explicit switch when only the note differs from the defaults.
    if instance.len() == 1
        && instance.contains_key(COMMENT_KEY)
        && let Some(enabled) = kvs.lookup(ENABLE_KEY).or_else(|| baseline.lookup(ENABLE_KEY))
    {
        instance.insert(ENABLE_KEY.to_owned(), encode_target_scalar_value(ENABLE_KEY, &enabled));
    }
    instance
}

fn merged_target_default_kvs(subsystem: &HashMap<String, KVS>, default_kvs: &KVS) -> KVS {
    let mut merged = default_kvs.clone();
    if let Some(kvs) = subsystem.get(DEFAULT_DELIMITER) {
        merged.extend(kvs.clone());
    }
    merged
}

fn build_target_subsystem_object(
    cfg: &Config,
    subsystem_key: &str,
    default_kvs: &KVS,
    valid_keys: &[&str],
) -> Map<String, Value> {
    let Some(subsystem) = cfg.0.get(subsystem_key) else {
        return Map::new();
    };

    let effective_default = merged_target_default_kvs(subsystem, default_kvs);
    let mut subsystem_obj = Map::new();

    if let Some(default_instance) = subsystem.get(DEFAULT_DELIMITER) {
        let default_obj = build_target_instance_diff_object(default_instance, default_kvs, valid_keys, default_kvs);
        if !default_obj.is_empty() {
            subsystem_obj.insert("default".to_string(), Value::Object(default_obj));
        }
    }

    let mut instances = subsystem
        .iter()
        .filter(|(instance_key, _)| instance_key.as_str() != DEFAULT_DELIMITER)
        .collect::<Vec<_>>();
    instances.sort_by_key(|(lhs, _)| *lhs);

    for (instance_key, kvs) in instances {
        let instance_obj = build_target_instance_diff_object(kvs, &effective_default, valid_keys, default_kvs);
        if !instance_obj.is_empty() {
            subsystem_obj.insert(instance_key.clone(), Value::Object(instance_obj));
        }
    }

    subsystem_obj
}

fn build_target_object(cfg: &Config, descriptors: &[TargetConfigDescriptor]) -> Map<String, Value> {
    let mut target_obj = Map::new();
    for descriptor in descriptors {
        let subsystem_obj =
            build_target_subsystem_object(cfg, descriptor.subsystem_key, descriptor.default_kvs, descriptor.valid_keys);
        if !subsystem_obj.is_empty() {
            target_obj.insert(descriptor.external_key.to_string(), Value::Object(subsystem_obj));
        }
    }
    target_obj
}

fn build_notify_object(cfg: &Config) -> Map<String, Value> {
    build_target_object(cfg, &notify_target_descriptors())
}

fn build_audit_object(cfg: &Config) -> Map<String, Value> {
    build_target_object(cfg, &audit_target_descriptors())
}

fn sync_rendered_target_instance(
    existing: Value,
    rendered: Option<&Value>,
    valid_keys: &[&str],
    baseline: &KVS,
) -> Option<Value> {
    match existing {
        Value::Object(mut instance) => {
            for key in valid_keys {
                instance.remove(*key);
            }
            if let Some(Value::Object(rendered)) = rendered {
                instance.extend(rendered.clone());
            }
            (!instance.is_empty()).then_some(Value::Object(instance))
        }
        Value::Array(entries) => {
            let mut pending = rendered
                .and_then(Value::as_object)
                .map(|rendered| {
                    rendered
                        .iter()
                        .filter_map(|(key, value)| parse_target_scalar_value(key, value).map(|value| (key.clone(), value)))
                        .collect::<HashMap<_, _>>()
                })
                .unwrap_or_default();
            let desired = pending.clone();
            let mut updated = Vec::with_capacity(entries.len().saturating_add(pending.len()));
            for entry in entries {
                let Some(entry_obj) = entry.as_object() else {
                    updated.push(entry);
                    continue;
                };
                let Some(key) = entry_obj.get("key").and_then(Value::as_str) else {
                    updated.push(entry);
                    continue;
                };
                if !valid_keys.contains(&key) {
                    updated.push(entry);
                    continue;
                }
                pending.remove(key);
                let value = desired
                    .get(key)
                    .cloned()
                    .or_else(|| has_extra_kvs_attributes(entry_obj).then(|| baseline.get(key)));
                let Some(value) = value else {
                    continue;
                };
                let mut entry_obj = entry_obj.clone();
                entry_obj.insert("value".to_string(), Value::String(value));
                updated.push(Value::Object(entry_obj));
            }
            updated.extend(rendered_scalar_config_kvs_entries(&pending));
            (!updated.is_empty()).then_some(Value::Array(updated))
        }
        value if rendered.is_none() => Some(value),
        _ => rendered.cloned(),
    }
}

fn sync_rendered_target_object(
    target_obj: &mut Map<String, Value>,
    rendered_target: &Map<String, Value>,
    descriptors: &[TargetConfigDescriptor],
    cfg: &Config,
) {
    for descriptor in descriptors {
        let effective_default = cfg
            .0
            .get(descriptor.subsystem_key)
            .map(|subsystem| merged_target_default_kvs(subsystem, descriptor.default_kvs))
            .unwrap_or_else(|| (**descriptor.default_kvs).clone());
        for key in [descriptor.external_key, descriptor.subsystem_key] {
            let existing = target_obj.remove(key);
            if existing.is_none() && key != descriptor.external_key {
                continue;
            }
            let rendered = rendered_target.get(descriptor.external_key).and_then(Value::as_object);
            if let Some(section) = sync_rendered_target_section(
                existing,
                rendered,
                *descriptor,
                &effective_default,
                cfg.0.get(descriptor.subsystem_key),
            ) {
                target_obj.insert(key.to_string(), section);
            }
        }
    }
}

fn sync_rendered_target_section(
    existing: Option<Value>,
    rendered: Option<&Map<String, Value>>,
    descriptor: TargetConfigDescriptor,
    effective_default: &KVS,
    configured: Option<&HashMap<String, KVS>>,
) -> Option<Value> {
    let section = match existing {
        Some(Value::Object(section)) => section,
        Some(value) if rendered.is_none_or(Map::is_empty) => return Some(value),
        _ => Map::new(),
    };
    if is_target_instance_shorthand(&section, descriptor.valid_keys) {
        let has_named = rendered.is_some_and(|instances| instances.keys().any(|name| name != "default"));
        let default = sync_rendered_target_instance(
            Value::Object(section),
            rendered.and_then(|instances| instances.get("default")),
            descriptor.valid_keys,
            descriptor.default_kvs,
        );
        if !has_named {
            return default;
        }
        let mut nested = rendered.cloned().unwrap_or_default();
        if let Some(default) = default {
            nested.insert("default".to_string(), default);
        }
        return Some(Value::Object(nested));
    }
    let mut merged = Map::new();
    for (instance_name, instance) in section {
        let rendered_name = if instance_name == DEFAULT_DELIMITER {
            "default"
        } else {
            &instance_name
        };
        let removed = rendered_name != "default" && configured.is_none_or(|instances| !instances.contains_key(&instance_name));
        if let Some(mut instance) = sync_rendered_target_instance(
            instance,
            rendered.and_then(|instances| instances.get(rendered_name)),
            descriptor.valid_keys,
            if rendered_name == "default" || removed {
                descriptor.default_kvs
            } else {
                effective_default
            },
        ) {
            // A retained KVS attribute must not turn a deleted target into an
            // active instance through inheritance from an enabled default.
            if removed
                && let Value::Array(entries) = &mut instance
                && entries.iter().any(|entry| {
                    entry
                        .get("key")
                        .and_then(Value::as_str)
                        .is_some_and(|key| descriptor.valid_keys.contains(&key))
                })
                && !entries
                    .iter()
                    .any(|entry| entry.get("key").and_then(Value::as_str) == Some(ENABLE_KEY))
            {
                entries.extend(rendered_scalar_config_kvs_entries(&HashMap::from([(
                    ENABLE_KEY.to_string(),
                    "off".to_string(),
                )])));
            }
            merged.insert(instance_name, instance);
        }
    }
    if let Some(rendered) = rendered {
        for (instance_name, instance) in rendered {
            merged.entry(instance_name.clone()).or_insert_with(|| instance.clone());
        }
    }
    (!merged.is_empty()).then_some(Value::Object(merged))
}

fn encode_server_config_blob(cfg: &Config, seed: Option<&[u8]>) -> Result<Vec<u8>> {
    let mut root = seed.and_then(parse_object_seed).unwrap_or_default();
    if !super::vector_maintenance::is_default(cfg) || root.contains_key(rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS) {
        root.insert(
            rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS.into(),
            super::vector_maintenance::encode(cfg)?,
        );
    }

    if !matches!(root.get("version"), Some(Value::String(v)) if !v.trim().is_empty()) {
        root.insert("version".to_string(), Value::String("33".to_string()));
    }
    if !matches!(root.get("region"), Some(Value::String(v)) if !v.trim().is_empty()) {
        root.insert("region".to_string(), Value::String(RUSTFS_REGION.to_string()));
    }

    let existing_units = root.remove(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS);
    let mode = cfg
        .0
        .get(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS)
        .and_then(|targets| targets.get(DEFAULT_DELIMITER))
        .and_then(|kvs| kvs.lookup(rustfs_config::CONSOLE_STORAGE_UNITS_MODE));
    if mode.as_deref() == Some(INVALID_CONSOLE_STORAGE_UNITS_MODE) {
        if let Some(raw) = existing_units {
            root.insert(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS.to_owned(), raw);
        }
    } else {
        let mut units = match existing_units {
            Some(Value::Object(section)) => section,
            _ => Map::new(),
        };
        if let Some(mode) = mode {
            units.insert(rustfs_config::CONSOLE_STORAGE_UNITS_MODE.to_owned(), Value::String(mode));
        } else {
            units.remove(rustfs_config::CONSOLE_STORAGE_UNITS_MODE);
        }
        if !units.is_empty() {
            root.insert(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS.to_owned(), Value::Object(units));
        }
    }

    let sc_seed = root.remove("storageclass").filter(Value::is_object);
    let sc_rendered = build_storageclass_object(cfg);
    if let Some(value) = sync_rendered_scalar_config_value(sc_seed, &sc_rendered, storage_class_config_descriptor())? {
        root.insert("storageclass".to_string(), value);
    }
    if let Some(existing) = root.remove("storage_class") {
        let descriptor = storage_class_config_descriptor();
        let mut rendered = build_storageclass_object(cfg);
        rendered
            .entry(storageclass::INLINE_BLOCK)
            .or_insert_with(|| Value::String(storageclass::DEFAULT_KVS.get(storageclass::INLINE_BLOCK)));
        if let Some(value) = sync_rendered_scalar_config_value(Some(existing), &rendered, descriptor)? {
            root.insert("storage_class".to_string(), value);
        }
    }

    for descriptor in [scanner_config_descriptor(), heal_config_descriptor()] {
        let existing = normalize_scalar_section_seed(root.remove(descriptor.subsystem_key));
        let rendered = build_scalar_config_object(cfg, descriptor);
        if let Some(config_value) = sync_rendered_scalar_config_value(existing, &rendered, descriptor)? {
            root.insert(descriptor.subsystem_key.to_string(), config_value);
        }
    }

    let rendered_oidc = build_oidc_object(cfg);
    for key in ["openid", IDENTITY_OPENID_SUB_SYS] {
        let existing = root.remove(key);
        if existing.is_none() && key != "openid" {
            continue;
        }
        if key == "openid"
            && rendered_oidc.is_empty()
            && let Some(value @ (Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Array(_))) =
                existing.as_ref()
        {
            root.insert(key.to_string(), value.clone());
            continue;
        }
        if let Some(oidc_value) = sync_rendered_oidc_object(existing, &rendered_oidc) {
            root.insert(key.to_string(), oidc_value);
        }
    }

    let mut notify_obj = match root.remove("notify") {
        Some(Value::Object(v)) => v,
        _ => Map::new(),
    };
    let rendered_notify = build_notify_object(cfg);
    sync_rendered_target_object(&mut notify_obj, &rendered_notify, &notify_target_descriptors(), cfg);
    if notify_obj.is_empty() {
        root.remove("notify");
    } else {
        root.insert("notify".to_string(), Value::Object(notify_obj));
    }

    let rendered_audit = build_audit_object(cfg);
    for key in ["logger", "audit"] {
        let existing = root.remove(key);
        if existing.is_none() && key != "logger" {
            continue;
        }
        let mut logger_obj = match existing {
            Some(Value::Object(value)) => value,
            Some(value) if rendered_audit.is_empty() => {
                root.insert(key.to_string(), value);
                continue;
            }
            _ => Map::new(),
        };
        sync_rendered_target_object(&mut logger_obj, &rendered_audit, &audit_target_descriptors(), cfg);
        if !logger_obj.is_empty() {
            root.insert(key.to_string(), Value::Object(logger_obj));
        }
    }

    Ok(serde_json::to_vec(&Value::Object(root))?)
}

fn is_standard_object_server_config(data: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(data) else {
        return false;
    };
    let Value::Object(root) = value else {
        return false;
    };
    matches!(root.get("version"), Some(Value::String(v)) if !v.trim().is_empty())
        && matches!(root.get("storageclass"), Some(Value::Object(_)))
        && !root.contains_key("storage_class")
        && !root.contains_key("audit")
        && !root.contains_key(IDENTITY_OPENID_SUB_SYS)
        && !has_nested_config_aliases(&root)
        && !matches!(root.get(HEAL_SUB_SYS), Some(value) if scalar_section_shape_is_ignorable(value))
        && !matches!(root.get(SCANNER_SUB_SYS), Some(value) if scalar_section_shape_is_ignorable(value))
}

fn has_nested_config_aliases(root: &Map<String, Value>) -> bool {
    let dual_default = |value: &Value| {
        value
            .as_object()
            .is_some_and(|value| value.contains_key("default") && value.contains_key(DEFAULT_DELIMITER))
    };
    if [SCANNER_SUB_SYS, HEAL_SUB_SYS, "openid"]
        .iter()
        .filter_map(|key| root.get(*key))
        .any(dual_default)
    {
        return true;
    }
    for (name, descriptors) in [
        ("notify", notify_target_descriptors()),
        ("logger", audit_target_descriptors()),
    ] {
        if let Some(section) = root.get(name).and_then(Value::as_object) {
            for descriptor in descriptors {
                if section.contains_key(descriptor.subsystem_key)
                    || section.get(descriptor.external_key).is_some_and(dual_default)
                {
                    return true;
                }
            }
        }
    }
    false
}

fn configs_semantically_equal(lhs: &Config, rhs: &Config) -> bool {
    super::vector_maintenance::equivalent(lhs, rhs)
        && build_storageclass_object(lhs) == build_storageclass_object(rhs)
        && build_scalar_config_object(lhs, scanner_config_descriptor())
            == build_scalar_config_object(rhs, scanner_config_descriptor())
        && build_scalar_config_object(lhs, heal_config_descriptor()) == build_scalar_config_object(rhs, heal_config_descriptor())
        && build_semantic_oidc_object(lhs) == build_semantic_oidc_object(rhs)
        && build_notify_object(lhs) == build_notify_object(rhs)
        && build_audit_object(lhs) == build_audit_object(rhs)
        && lhs
            .0
            .get(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS)
            .and_then(|targets| targets.get(DEFAULT_DELIMITER))
            .and_then(|kvs| kvs.lookup(rustfs_config::CONSOLE_STORAGE_UNITS_MODE))
            == rhs
                .0
                .get(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS)
                .and_then(|targets| targets.get(DEFAULT_DELIMITER))
                .and_then(|kvs| kvs.lookup(rustfs_config::CONSOLE_STORAGE_UNITS_MODE))
}

fn is_object_not_found(err: &Error) -> bool {
    *err == Error::FileNotFound || matches!(err, Error::ObjectNotFound(_, _) | Error::BucketNotFound(_))
}

pub async fn try_migrate_server_config<S>(api: Arc<S>, decrypt_fn: Option<crate::bucket::migration::LegacyBlobDecryptFn>)
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + ObjectOperations<
            Error = Error,
            ObjectInfo = ObjectInfo,
            ObjectOptions = ObjectOptions,
            FileInfo = FileInfo,
            ObjectToDelete = ObjectToDelete,
            DeletedObject = DeletedObject,
        > + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    if let Some(decrypt) = &decrypt_fn {
        register_server_config_decrypt_fn(decrypt.clone());
    }

    let config_file = server_config_path();
    match api
        .get_object_info(RUSTFS_META_BUCKET, &config_file, &ObjectOptions::default())
        .await
    {
        Ok(_) => {
            debug!("server config already exists in RustFS metadata bucket, skip migration");
            return;
        }
        Err(err) if is_object_not_found(&err) => {}
        Err(err) => {
            warn!("check target server config failed, skip migration: {:?}", err);
            return;
        }
    }

    let opts = ObjectOptions {
        max_parity: true,
        ..Default::default()
    };

    let mut rd = match api
        .get_object_reader(MIGRATING_META_BUCKET, &config_file, None, HeaderMap::new(), &opts)
        .await
    {
        Ok(v) => v,
        Err(err) => {
            if !is_object_not_found(&err) {
                warn!("read legacy server config failed: {:?}", err);
            }
            return;
        }
    };

    let data = match rd.read_all().await {
        Ok(v) if !v.is_empty() => v,
        Ok(_) => {
            debug!("legacy server config is empty, skip migration");
            return;
        }
        Err(err) => {
            warn!("read legacy server config body failed: {:?}", err);
            return;
        }
    };

    // MinIO encrypts the server config at rest with a key derived from the root
    // credentials. Decrypt before decoding; fall back to the raw bytes when no key
    // applies (plaintext configs) so existing behavior holds. The decrypted bytes
    // also become the fidelity seed for `encode_server_config_blob` below.
    let data = match &decrypt_fn {
        Some(decrypt) => decrypt(&data).unwrap_or(data),
        None => data,
    };

    let cfg = match decode_server_config_blob(&data) {
        Ok(v) => v,
        Err(err) => {
            warn!("legacy server config format is incompatible, skip migration: {:?}", err);
            return;
        }
    };
    let normalized = match encode_server_config_blob(&cfg, Some(&data)) {
        Ok(v) => v,
        Err(err) => {
            warn!("serialize migrated server config failed, skip migration: {:?}", err);
            return;
        }
    };

    let snapshot = match read_server_config_snapshot(api.clone()).await {
        Ok(snapshot) => snapshot,
        Err(err) => {
            warn!("recheck target server config failed, skip migration: {:?}", err);
            return;
        }
    };
    if snapshot.object_exists() {
        debug!("server config was created while legacy migration was preparing, skip migration");
        return;
    }

    match save_config_with_opts(
        api,
        &config_file,
        normalized,
        &ObjectOptions {
            max_parity: true,
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    {
        Ok(()) => {
            info!("Migrated compatible server config from legacy metadata bucket");
        }
        Err(err) => {
            warn!("write migrated server config failed: {:?}", err);
        }
    }
}

/// Handle the situation where the configuration file does not exist, create and save a new configuration
async fn handle_missing_config<S>(
    api: Arc<S>,
    context: &str,
    write_guard: Option<&crate::object_api::WriteCommitGuard>,
) -> Result<Config>
where
    S: EcstoreObjectIO + StorageAdminApi + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    warn!("Configuration not found ({}): Start initializing new configuration", context);
    let cfg = if runtime_sources::first_cluster_node_is_local().await {
        if let Some(guard) = write_guard {
            new_and_save_server_config_no_lock(api.clone(), guard).await?
        } else {
            new_and_save_server_config(api.clone()).await?
        }
    } else {
        new_server_config()
    };
    warn!("Configuration initialization complete ({})", context);
    Ok(cfg)
}

/// Handle configuration file read errors
fn handle_config_read_error<T>(err: Error, file_path: &str) -> Result<T> {
    error!("Read configuration failed (path: '{}'): {:?}", file_path, err);
    Err(err)
}

pub async fn read_config_without_migrate<S>(api: Arc<S>) -> Result<Config>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + StorageAdminApi,
    S: NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    read_config_without_migrate_inner(api, None).await
}

/// Reads the server config while an upper layer holds the namespace write lock
/// for [`SERVER_CONFIG_OBJECT`]. Missing-config initialization uses the matching
/// no-lock save path and therefore cannot recursively acquire the same lock.
pub async fn read_config_without_migrate_no_lock<S>(api: Arc<S>, guard: &crate::object_api::WriteCommitGuard) -> Result<Config>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + StorageAdminApi
        + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    read_config_without_migrate_inner(api, Some(guard)).await
}

/// Reads an already-initialized server config while a caller owns a namespace
/// read lock. This never initializes or migrates a missing object.
pub async fn read_existing_server_config_no_lock(api: Arc<ECStore>) -> Result<Config> {
    let data = read_config_no_lock(api, SERVER_CONFIG_OBJECT).await?;
    Ok(decode_persisted_server_config(&data)?.merge())
}

async fn read_config_without_migrate_inner<S>(
    api: Arc<S>,
    write_guard: Option<&crate::object_api::WriteCommitGuard>,
) -> Result<Config>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + StorageAdminApi
        + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    let config_file = server_config_path();

    // Try to read the configuration file.
    let data = if write_guard.is_some() {
        read_config_no_lock(api.clone(), &config_file).await
    } else {
        read_config(api.clone(), &config_file).await
    };
    match data {
        Ok(data) => read_server_config(api, &data, write_guard).await,
        Err(Error::ConfigNotFound) => handle_missing_config(api, "Read the main configuration", write_guard).await,
        Err(err) => handle_config_read_error(err, &config_file),
    }
}

async fn read_server_config<S>(
    api: Arc<S>,
    data: &[u8],
    write_guard: Option<&crate::object_api::WriteCommitGuard>,
) -> Result<Config>
where
    S: EcstoreObjectIO + StorageAdminApi + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    // If the provided data is empty, try to read from the file again
    if data.is_empty() {
        let config_file = server_config_path();
        warn!("Received empty configuration data, try to reread from '{}'", config_file);

        // Try to read the configuration again
        let data = if write_guard.is_some() {
            read_config_no_lock(api.clone(), &config_file).await
        } else {
            read_config(api.clone(), &config_file).await
        };
        match data {
            Ok(cfg_data) => {
                let cfg = decode_persisted_server_config(&cfg_data)?;
                return Ok(cfg.merge());
            }
            Err(Error::ConfigNotFound) => {
                return handle_missing_config(api, "Read alternate configuration", write_guard).await;
            }
            Err(err) => return handle_config_read_error(err, &config_file),
        }
    }

    // Process non-empty configuration data
    let cfg = decode_persisted_server_config(data)?;
    Ok(cfg.merge())
}

/// Decode the persisted server config blob, marking decode failures as
/// deterministic corruption (see [`ServerConfigCorruptError`]).
fn decode_persisted_server_config(data: &[u8]) -> Result<Config> {
    decode_persisted_server_config_with_seed(data).map(|(config, _)| config)
}

fn decode_persisted_server_config_with_seed(data: &[u8]) -> Result<(Config, Vec<u8>)> {
    match decode_server_config_blob(data) {
        Ok(cfg) => Ok((cfg, data.to_vec())),
        Err(raw_decode_err) => {
            let Some(decrypt) = server_config_decrypt_fn() else {
                report_decode_failure(data, DecodeFailure::Corrupt, None);
                return Err(Error::other(ServerConfigCorruptError(raw_decode_err.to_string())));
            };

            let Some(decrypted) = decrypt(data) else {
                report_decode_failure(data, DecodeFailure::Decrypt, None);
                return Err(Error::other(ServerConfigDecryptError(raw_decode_err.to_string())));
            };

            decode_server_config_blob(&decrypted)
                .map(|config| (config, decrypted.clone()))
                .map_err(|err| {
                    report_decode_failure(&decrypted, DecodeFailure::Corrupt, Some(data.len()));
                    Error::other(ServerConfigCorruptError(err.to_string()))
                })
        }
    }
}

/// Startup-only read of the server config with layered recovery:
///
/// 1. plain read (a missing config is created from defaults as usual);
/// 2. on failure, heal the config object (reconstructs corrupted shards from
///    erasure parity) and re-read once;
/// 3. if the object is still unreadable or undecodable, fall back to the
///    default config plus environment overrides (gated by
///    [`ENV_CONFIG_RECOVER_ON_CORRUPTION`], enabled by default) instead of
///    crash-looping the server.
///
/// Availability failures (lost read quorum, offline disks) are still returned
/// to the caller so the startup retry loop can wait for disks to come back.
pub(crate) async fn read_config_without_migrate_with_recovery<S>(api: Arc<S>) -> Result<Config>
where
    S: EcstoreObjectIO
        + StorageAdminApi
        + HealOperations<Error = Error, HealOptions = HealOpts>
        + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    let first_err = match read_config_without_migrate(api.clone()).await {
        Ok(cfg) => return Ok(cfg),
        Err(err) => err,
    };

    let config_file = server_config_path();
    warn!(
        event = EVENT_SERVER_CONFIG_READ_FAILED,
        component = LOG_COMPONENT_CONFIG,
        subsystem = LOG_SUBSYSTEM_CONFIG,
        config_object = %config_file,
        error = %first_err,
        "server config read failed, attempting heal and re-read"
    );

    heal_server_config_object(api.clone(), &config_file).await;

    let retry_err = match read_config_without_migrate(api.clone()).await {
        Ok(cfg) => {
            info!(
                event = EVENT_SERVER_CONFIG_RECOVERED,
                component = LOG_COMPONENT_CONFIG,
                subsystem = LOG_SUBSYSTEM_CONFIG,
                config_object = %config_file,
                "server config recovered after heal"
            );
            return Ok(cfg);
        }
        Err(err) => err,
    };

    fallback_server_config_after_corruption(retry_err, &config_file, config_corruption_recovery_enabled())
}

/// Best-effort deep heal of the server config object so corrupted shards are
/// reconstructed from erasure parity. Failures are logged, never propagated:
/// the caller decides how to proceed based on the follow-up read.
async fn heal_server_config_object<S>(api: Arc<S>, config_file: &str)
where
    S: HealOperations<Error = Error, HealOptions = HealOpts>,
{
    let opts = HealOpts {
        recursive: false,
        dry_run: false,
        remove: false,
        recreate: false,
        scan_mode: HealScanMode::Deep,
        update_parity: false,
        no_lock: false,
        read_repair: false,
        pool: None,
        set: None,
    };
    match api.heal_object(RUSTFS_META_BUCKET, config_file, "", &opts).await {
        Ok((_, None)) => {
            info!(
                event = EVENT_SERVER_CONFIG_HEAL_RESULT,
                component = LOG_COMPONENT_CONFIG,
                subsystem = LOG_SUBSYSTEM_CONFIG,
                config_object = %config_file,
                result = "completed",
                "server config heal completed"
            );
        }
        Ok((_, Some(err))) => {
            warn!(
                event = EVENT_SERVER_CONFIG_HEAL_RESULT,
                component = LOG_COMPONENT_CONFIG,
                subsystem = LOG_SUBSYSTEM_CONFIG,
                config_object = %config_file,
                result = "partial",
                error = %err,
                "server config heal reported an error"
            );
        }
        Err(err) => {
            warn!(
                event = EVENT_SERVER_CONFIG_HEAL_RESULT,
                component = LOG_COMPONENT_CONFIG,
                subsystem = LOG_SUBSYSTEM_CONFIG,
                config_object = %config_file,
                result = "failed",
                error = %err,
                "server config heal failed"
            );
        }
    }
}

fn config_read_failure_is_retryable(err: &Error) -> bool {
    is_server_config_decrypt_error(err)
        || err.is_quorum_error()
        || matches!(
            err,
            Error::DiskNotFound | Error::FaultyDisk | Error::FaultyRemoteDisk | Error::TooManyOpenFiles | Error::SlowDown
        )
}

/// Last recovery layer: the config object survived a heal attempt and is
/// still unreadable or undecodable, so the failure is deterministic. Boot
/// with the default config (environment overrides are applied by the caller
/// via `lookup_configs`) unless the operator disabled the fallback.
///
/// The corrupt object is intentionally left in place: nothing is written, so
/// a later manual heal or inspection can still recover the old settings.
/// Saving any config change (e.g. via the admin API) rewrites a clean object.
fn fallback_server_config_after_corruption(err: Error, config_file: &str, recovery_enabled: bool) -> Result<Config> {
    if config_read_failure_is_retryable(&err) {
        return Err(err);
    }

    if !recovery_enabled {
        error!(
            event = EVENT_SERVER_CONFIG_FALLBACK,
            component = LOG_COMPONENT_CONFIG,
            subsystem = LOG_SUBSYSTEM_CONFIG,
            config_object = %config_file,
            env = ENV_CONFIG_RECOVER_ON_CORRUPTION,
            result = "disabled",
            error = %err,
            "server config is corrupt after heal and the default-config fallback is disabled, startup will fail; unset or enable RUSTFS_CONFIG_RECOVER_ON_CORRUPTION to boot with the default config"
        );
        return Err(err);
    }

    error!(
        event = EVENT_SERVER_CONFIG_FALLBACK,
        component = LOG_COMPONENT_CONFIG,
        subsystem = LOG_SUBSYSTEM_CONFIG,
        config_object = %config_file,
        env = ENV_CONFIG_RECOVER_ON_CORRUPTION,
        result = "default_config",
        error = %err,
        "server config is corrupt after heal, booting with the default config plus environment overrides; settings previously saved via the admin API are not applied until the config is saved again"
    );
    Ok(new_server_config())
}

pub async fn save_server_config<S>(api: Arc<S>, cfg: &Config) -> Result<()>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    let snapshot = read_server_config_snapshot(api.clone()).await?;
    save_server_config_snapshot(api, cfg, &snapshot).await.map(|_| ())
}

/// Read config and generation from the same object without taking the transaction write lock.
pub async fn read_server_config_with_generation(api: Arc<ECStore>) -> Result<(Config, Option<Uuid>)> {
    match read_config_with_metadata_inner(api.clone(), &server_config_path(), &ObjectOptions::default(), false, None).await {
        Ok((raw, info)) => Ok((decode_persisted_server_config(&raw)?.merge(), info.data_dir.filter(|id| !id.is_nil()))),
        Err(Error::ConfigNotFound) => read_config_without_migrate(api).await.map(|config| (config, None)),
        Err(error) => Err(error),
    }
}

/// Read the persisted server config without taking the exclusive transaction
/// lock or creating a missing object. Other read/decode failures remain errors.
pub async fn read_optional_server_config<S>(api: Arc<S>) -> Result<Option<Config>>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    Ok(read_optional_server_config_with_generation(api)
        .await?
        .map(|read| read.config))
}

/// Persisted configuration and the generation observed in the same read.
#[derive(Debug)]
pub struct PersistedServerConfig {
    pub config: Config,
    pub generation: Option<Uuid>,
}

/// Read the config and its object generation together without initializing a missing config.
/// An existing object without a usable generation is distinct from an absent object.
pub async fn read_optional_server_config_with_generation<S>(api: Arc<S>) -> Result<Option<PersistedServerConfig>>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    match read_config_with_metadata_inner(api, &server_config_path(), &ObjectOptions::default(), true, None).await {
        Ok((raw, info)) => Ok(Some(PersistedServerConfig {
            config: decode_persisted_server_config(&raw)?.merge(),
            generation: info.data_dir.filter(|id| !id.is_nil()),
        })),
        Err(Error::ConfigNotFound) => Ok(None),
        Err(error) => Err(error),
    }
}

/// One serialized read of the persisted server config used as the seed and
/// compare-and-swap fence for an admin update.
#[derive(Debug)]
pub struct ServerConfigSnapshot {
    pub config: Config,
    raw: Option<Vec<u8>>,
    seed: Option<Vec<u8>>,
    etag: Option<String>,
    generation: Option<Uuid>,
    _local_guard: OwnedRwLockWriteGuard<()>,
    _guard: rustfs_lock::NamespaceLockGuard,
}

impl ServerConfigSnapshot {
    pub fn object_exists(&self) -> bool {
        self.raw.is_some()
    }

    pub fn ensure_lock_held(&self) -> Result<()> {
        if self._guard.is_lock_lost() {
            return Err(Error::Lock(rustfs_lock::LockError::Internal {
                message: "server config transaction lock was lost".to_owned(),
            }));
        }
        Ok(())
    }

    pub fn is_lock_lost(&self) -> bool {
        self._guard.is_lock_lost()
    }

    pub fn generation(&self) -> Option<Uuid> {
        self.generation
    }

    /// Prepare a change to the console's display mode without rendering any
    /// other section through the server configuration compatibility codec.
    ///
    /// # Errors
    /// Rejects unknown modes, ambiguous legacy settings, lost locks, or a
    /// legacy encrypted document that cannot be rewritten in its original form.
    pub fn prepare_storage_unit_mode(&self, mode: &str) -> Result<StorageUnitModePatch<'_>> {
        self.ensure_lock_held()?;
        if self.raw != self.seed {
            return Err(Error::other("storage units cannot rewrite an encrypted server configuration"));
        }
        let data = patch_storage_unit_mode(self.seed.as_deref(), mode)?;
        Ok(StorageUnitModePatch { snapshot: self, data })
    }
}

/// Validated configuration bytes bound to their original transaction.
pub struct StorageUnitModePatch<'a> {
    snapshot: &'a ServerConfigSnapshot,
    data: Vec<u8>,
}

impl StorageUnitModePatch<'_> {
    /// Persist the validated mode under the same conditional write as v3.
    ///
    /// # Errors
    /// Returns storage failures, including lost locks and concurrent writes.
    pub async fn save<S>(self, api: Arc<S>) -> Result<ServerConfigSaveResult>
    where
        S: ObjectIO<
                Error = Error,
                RangeSpec = HTTPRangeSpec,
                HeaderMap = HeaderMap,
                ObjectOptions = ObjectOptions,
                ObjectInfo = ObjectInfo,
                GetObjectReader = GetObjectReader,
                PutObjectReader = PutObjReader,
            >,
    {
        save_server_config_snapshot_bytes(api, self.data, self.snapshot).await
    }
}

fn patch_storage_unit_mode(seed: Option<&[u8]>, mode: &str) -> Result<Vec<u8>> {
    use rustfs_config::{CONSOLE_STORAGE_UNITS_MODE as KEY, CONSOLE_STORAGE_UNITS_SUB_SYS as SECTION};
    if !matches!(mode, "binary" | "decimal") {
        return Err(Error::other("invalid storage unit mode"));
    }
    let mut root = match seed {
        Some(bytes) => serde_json::from_slice::<Map<String, Value>>(bytes)?,
        None => Map::from_iter([("version".to_owned(), Value::String("33".to_owned()))]),
    };
    let section = root
        .entry(SECTION)
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| Error::other("invalid storage unit section"))?;
    if seed.is_some_and(|bytes| Config::unmarshal(bytes).is_ok()) {
        // The older KVS document must stay in KVS form. Converting just one
        // section to object form would make the other sections unreadable.
        let entries = section
            .entry(DEFAULT_DELIMITER)
            .or_insert_with(|| Value::Array(Vec::new()))
            .as_array_mut()
            .ok_or_else(|| Error::other("invalid storage unit target"))?;
        let mut matches = entries.iter_mut().filter(|entry| entry["key"] == KEY);
        if let Some(entry) = matches.next() {
            if matches.next().is_some() {
                return Err(Error::other("ambiguous storage unit mode"));
            }
            entry["value"] = Value::String(mode.to_owned());
        } else {
            entries.push(serde_json::json!({"key":KEY,"value":mode}));
        }
    } else {
        section.insert(KEY.to_owned(), Value::String(mode.to_owned()));
    }
    Ok(serde_json::to_vec(&root)?)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerConfigSaveResult {
    persisted: bool,
    generation: Option<Uuid>,
}

impl ServerConfigSaveResult {
    pub fn persisted(&self) -> bool {
        self.persisted
    }

    pub fn generation(&self) -> Option<Uuid> {
        self.generation
    }
}

/// Read a server config transaction snapshot while holding a dedicated
/// transaction lock. The config object's normal namespace lock remains
/// available to fence reads and the conditional write at commit time.
/// The transaction guard remains live until the snapshot is dropped,
/// serializing persistence and history ordering across admin nodes. Runtime
/// state is reloaded from the durable object after this guard is released.
pub async fn read_server_config_snapshot<S>(api: Arc<S>) -> Result<ServerConfigSnapshot>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    let config_file = server_config_path();
    let local_guard = SERVER_CONFIG_LOCK.clone().write_owned().await;
    let transaction_lock = server_config_transaction_lock_path();
    let lock = api.new_ns_lock(RUSTFS_META_BUCKET, &transaction_lock).await?;
    let guard = lock.get_write_lock(get_lock_acquire_timeout()).await?;
    let read_options = ObjectOptions::default();
    match read_config_with_metadata_inner(api, &config_file, &read_options, true, None).await {
        Ok((raw, object_info)) => {
            let (config, seed) = decode_persisted_server_config_with_seed(&raw)?;
            Ok(ServerConfigSnapshot {
                config: config.merge(),
                raw: Some(raw),
                seed: Some(seed),
                etag: object_info.etag,
                generation: object_info.data_dir.filter(|generation| !generation.is_nil()),
                _local_guard: local_guard,
                _guard: guard,
            })
        }
        Err(Error::ConfigNotFound) => Ok(ServerConfigSnapshot {
            config: new_server_config(),
            raw: None,
            seed: None,
            etag: None,
            generation: None,
            _local_guard: local_guard,
            _guard: guard,
        }),
        Err(err) => handle_config_read_error(err, &config_file),
    }
}

/// Conditionally persist a server config derived from `snapshot`.
///
/// Existing objects use `If-Match`; missing objects use `If-None-Match: *`.
/// The object layer evaluates the precondition while holding its own write
/// lock, so a concurrent update or transaction lease loss cannot commit an
/// unfenced overwrite.
pub async fn save_server_config_snapshot<S>(api: Arc<S>, cfg: &Config, snapshot: &ServerConfigSnapshot) -> Result<bool>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    save_server_config_snapshot_with_generation(api, cfg, snapshot)
        .await
        .map(|result| result.persisted())
}

pub async fn save_server_config_snapshot_with_generation<S>(
    api: Arc<S>,
    cfg: &Config,
    snapshot: &ServerConfigSnapshot,
) -> Result<ServerConfigSaveResult>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    snapshot.ensure_lock_held()?;
    if let Some(seed) = snapshot.seed.as_deref()
        && is_standard_object_server_config(seed)
        && configs_semantically_equal(&snapshot.config, cfg)
    {
        debug!("server config unchanged and already in standard object shape, skip write");
        return Ok(ServerConfigSaveResult {
            persisted: false,
            generation: snapshot.generation(),
        });
    }

    let data = encode_server_config_blob(cfg, snapshot.seed.as_deref())?;
    save_server_config_snapshot_bytes(api, data, snapshot).await
}

async fn save_server_config_snapshot_bytes<S>(
    api: Arc<S>,
    data: Vec<u8>,
    snapshot: &ServerConfigSnapshot,
) -> Result<ServerConfigSaveResult>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    snapshot.ensure_lock_held()?;
    let config_file = server_config_path();
    if snapshot.raw.as_deref().is_some_and(|current| current == data.as_slice()) {
        debug!("server config bytes unchanged after encode, skip write");
        return Ok(ServerConfigSaveResult {
            persisted: false,
            generation: snapshot.generation(),
        });
    }

    let http_preconditions = if snapshot.raw.is_some() {
        let etag = snapshot
            .etag
            .clone()
            .filter(|etag| !etag.trim().is_empty())
            .ok_or_else(|| Error::other("persisted server config has no ETag for conditional update"))?;
        HTTPPreconditions {
            if_match: Some(etag),
            ..Default::default()
        }
    } else {
        HTTPPreconditions {
            if_none_match: Some("*".to_string()),
            ..Default::default()
        }
    };

    snapshot.ensure_lock_held()?;
    let mut options = ObjectOptions {
        max_parity: true,
        http_preconditions: Some(http_preconditions),
        ..Default::default()
    };
    options.add_namespace_lock_guard(&snapshot._guard);
    let object_info = save_config_with_opts_and_metadata(api, &config_file, data, &options).await?;
    Ok(ServerConfigSaveResult {
        persisted: true,
        generation: object_info.data_dir.filter(|generation| !generation.is_nil()),
    })
}

/// Saves the server config while an upper layer holds the namespace write
/// lock for [`SERVER_CONFIG_OBJECT`].
pub async fn save_server_config_no_lock<S>(api: Arc<S>, cfg: &Config, guard: &crate::object_api::WriteCommitGuard) -> Result<()>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    save_server_config_inner(api, cfg, guard).await
}

async fn save_server_config_inner<S>(api: Arc<S>, cfg: &Config, guard: &crate::object_api::WriteCommitGuard) -> Result<()>
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        >,
{
    let config_file = get_config_file();
    let existing = match read_config_no_lock(api.clone(), &config_file).await {
        Ok(v) => Some(v),
        Err(Error::ConfigNotFound) => None,
        Err(err) => {
            warn!("read existing server config before save failed, continue with clean output: {:?}", err);
            None
        }
    };

    if let Some(current) = existing.as_deref()
        && is_standard_object_server_config(current)
        && let Ok(decoded_current) = decode_server_config_blob(current)
        && configs_semantically_equal(&decoded_current, cfg)
    {
        debug!("server config unchanged and already in standard object shape, skip write");
        return Ok(());
    }

    let data = encode_server_config_blob(cfg, existing.as_deref())?;
    if existing.as_deref().is_some_and(|current| current == data.as_slice()) {
        debug!("server config bytes unchanged after encode, skip write");
        return Ok(());
    }

    save_config_no_lock(api, &config_file, data, guard).await
}

pub async fn lookup_configs<S>(cfg: &mut Config, api: Arc<S>) -> Result<()>
where
    S: StorageAdminApi,
{
    apply_dynamic_config(cfg, api).await
}

async fn apply_dynamic_config<S>(cfg: &mut Config, api: Arc<S>) -> Result<()>
where
    S: StorageAdminApi,
{
    for key in SUB_SYSTEMS_DYNAMIC.iter() {
        apply_dynamic_config_for_sub_sys(cfg, api.clone(), key).await?;
    }

    Ok(())
}

async fn apply_dynamic_config_for_sub_sys<S>(cfg: &mut Config, api: Arc<S>, subsys: &str) -> Result<()>
where
    S: StorageAdminApi,
{
    apply_dynamic_config_for_sub_sys_with(
        cfg,
        api,
        subsys,
        storageclass::lookup_config_for_pools,
        runtime_sources::set_storage_class_config,
    )
    .await
}

async fn apply_dynamic_config_for_sub_sys_with<S, R, F>(
    cfg: &mut Config,
    api: Arc<S>,
    subsys: &str,
    resolve_storage_class: R,
    publish_storage_class: F,
) -> Result<()>
where
    S: StorageAdminApi,
    R: FnOnce(&KVS, &[usize]) -> Result<storageclass::Config>,
    F: FnOnce(storageclass::Config),
{
    let set_drive_counts = StorageAdminApi::set_drive_counts(api.as_ref());
    if subsys == STORAGE_CLASS_SUB_SYS {
        let kvs = cfg.get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER).unwrap_or_default();
        let candidate = resolve_storage_class(&kvs, &set_drive_counts)?;
        publish_storage_class(candidate);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        SERVER_CONFIG_LOCK, ServerConfigSnapshot, apply_dynamic_config_for_sub_sys_with, build_scalar_config_object,
        config_task_join_error, configs_semantically_equal, decode_server_config_blob, encode_server_config_blob,
        heal_config_descriptor, is_standard_object_server_config, lookup_configs, map_system_metadata_write_error,
        new_and_save_server_config, read_config, read_config_no_lock_preserve_empty_with_metadata,
        read_config_no_lock_preserve_empty_with_metadata_no_repair, read_config_preserve_empty, read_config_with_metadata,
        read_config_without_migrate, read_optional_server_config, read_server_config_snapshot, save_config_with_opts_inner,
        save_server_config, save_server_config_snapshot, save_server_config_snapshot_with_generation,
        server_config_transaction_lock_path, storage_class_kvs_mut,
    };
    use crate::config::{audit, heal, notify, oidc, scanner};
    use crate::disk::{RUSTFS_META_BUCKET, endpoint::Endpoint};
    use crate::error::{Error, Result};
    use crate::layout::endpoints::SetupType;
    use crate::object_api::{GetObjectReader, ObjectInfo, ObjectOptions, PutObjReader};
    use crate::runtime::sources as runtime_sources;
    use crate::set_disk::SetDisks;
    use crate::storage_api_contracts::{
        admin::StorageAdminApi, namespace::NamespaceLocking as _, object::HTTPPreconditions, range::HTTPRangeSpec,
    };
    use http::HeaderMap;
    use rustfs_config::audit::{AUDIT_AMQP_SUB_SYS, AUDIT_KAFKA_SUB_SYS, AUDIT_MQTT_SUB_SYS, AUDIT_WEBHOOK_SUB_SYS};
    use rustfs_config::notify::{
        NOTIFY_AMQP_SUB_SYS, NOTIFY_KAFKA_SUB_SYS, NOTIFY_MQTT_SUB_SYS, NOTIFY_MYSQL_SUB_SYS, NOTIFY_WEBHOOK_SUB_SYS,
    };
    use rustfs_config::oidc::IDENTITY_OPENID_SUB_SYS;
    use rustfs_config::server_config::{Config, KV, KVS};
    use rustfs_config::{
        DEFAULT_DELIMITER, ENABLE_KEY, EnableState, HEAL_BITROT_CYCLE, HEAL_SUB_SYS, MYSQL_DSN_STRING,
        MYSQL_MAX_OPEN_CONNECTIONS, MYSQL_QUEUE_DIR, MYSQL_TABLE, SCANNER_CYCLE, SCANNER_IDLE_MODE, SCANNER_KEYS, SCANNER_SPEED,
        SCANNER_SUB_SYS, SCANNER_WALKERS_PER_DISK,
    };

    #[test]
    fn config_trace_file_hides_sts_identity_and_mapping_names_only() {
        for (file, expected) in [
            ("config/iam/sts/session-id/identity.json", "config/iam/sts/[redacted]"),
            (
                "config/iam/policydb/sts-users/session-id.json",
                "config/iam/policydb/sts-users/[redacted]",
            ),
            ("config/iam/policydb/groups/operators.json", "config/iam/policydb/groups/operators.json"),
            ("config/config.json", "config/config.json"),
        ] {
            assert_eq!(super::config_trace_file(file), expected);
        }
    }

    #[test]
    fn vector_maintenance_config_roundtrips_without_losing_account() {
        let input = br#"{"version":"1","s3vectors_maintenance":{"enable":"on","execution_account":"maintenance-worker"}}"#;
        let config = decode_server_config_blob(input).expect("maintenance config must decode");
        let kvs = config
            .get_value("s3vectors_maintenance", "_")
            .expect("maintenance config must survive decoding");
        assert_eq!(kvs.get("enable"), "on");
        assert_eq!(kvs.get("execution_account"), "maintenance-worker");
        let encoded = encode_server_config_blob(&config, Some(input)).expect("maintenance config must encode");
        let decoded = decode_server_config_blob(&encoded).expect("saved maintenance config must decode");
        assert_eq!(decoded.get_value("s3vectors_maintenance", "_"), Some(kvs));

        let mut changed = config.clone();
        changed
            .0
            .get_mut("s3vectors_maintenance")
            .expect("subsystem")
            .get_mut("_")
            .expect("target")
            .insert("execution_account".into(), "another-maintenance-worker".into());
        assert!(!configs_semantically_equal(&config, &changed));
        let encoded = encode_server_config_blob(&changed, Some(&encoded)).expect("changed account must encode");
        let decoded = decode_server_config_blob(&encoded).expect("changed config must decode");
        assert_eq!(
            decoded
                .get_value("s3vectors_maintenance", "_")
                .expect("maintenance target")
                .get("execution_account"),
            "another-maintenance-worker"
        );
    }

    #[test]
    fn vector_maintenance_config_rejects_ambiguous_and_invalid_records() {
        for input in [
            r#"{"version":"1","s3vectors_maintenance":null}"#,
            r#"{"version":"1","s3vectors_maintenance":{"enable":true}}"#,
            r#"{"version":"1","s3vectors_maintenance":{"enable":"ON"}}"#,
            r#"{"version":"1","s3vectors_maintenance":{"enable":"on","execution_account":"sys:vector-maintenance"}}"#,
            r#"{"version":"1","s3vectors_maintenance":{"enable":"off","comment":"ignored"}}"#,
            r#"{"version":"1","s3vectors_maintenance":{"other":{"enable":"off"}}}"#,
            r#"{"version":"1","s3vectors_maintenance":{"enable":"off","enable":"on","execution_account":"worker"}}"#,
            r#"{"version":"1","s3vectors_maintenance":{"_":[],"enable":"off"}}"#,
            r#"{"version":"1","s3vectors_maintenance":{"enable":"off"},"s3vectors_maintenance":{"enable":"off"}}"#,
            r#"{"s3vectors_maintenance":{"_":[{"key":"enable","value":"off"},{"key":"enable","value":"on"}]}}"#,
            r#"{"s3vectors_maintenance":{"_":[{"key":"enable","value":"off","unknown":"value"}]}}"#,
        ] {
            assert!(
                decode_server_config_blob(input.as_bytes()).is_err(),
                "invalid maintenance record accepted: {input}"
            );
        }
    }

    #[test]
    fn vector_maintenance_config_accepts_canonical_kvs_and_enabled_defaults() {
        let input =
            br#"{"s3vectors_maintenance":{"_":[{"key":"enable","value":"on"},{"key":"execution_account","value":"worker"}]}}"#;
        let config = decode_server_config_blob(input).expect("canonical KVS must decode");
        assert_eq!(
            config
                .get_value("s3vectors_maintenance", "_")
                .expect("target")
                .get("execution_account"),
            "worker"
        );
        crate::config::init();
        let config = Config::new();
        let defaults = config
            .get_value("s3vectors_maintenance", "_")
            .expect("maintenance defaults must be registered");
        assert_eq!(defaults.get("enable"), "on");
        assert_eq!(defaults.get("execution_account"), "");
        for (input, expected_enable) in [
            (r#"{"version":"1"}"#, "on"),
            (r#"{"s3vectors_maintenance":{}}"#, "on"),
            (r#"{"s3vectors_maintenance":{"execution_account":"worker"}}"#, "on"),
            (r#"{"s3vectors_maintenance":{"enable":"off"}}"#, "off"),
        ] {
            let config = decode_server_config_blob(input.as_bytes()).expect("decode maintenance configuration");
            let kvs = config.get_value("s3vectors_maintenance", "_").expect("maintenance target");
            assert_eq!(kvs.get(ENABLE_KEY), expected_enable, "unexpected maintenance enable state for {input}");
        }
    }

    #[tokio::test]
    async fn config_task_join_error_does_not_expose_panic_payload() {
        let join_error = tokio::spawn(async { panic!("do-not-expose-payload") })
            .await
            .expect_err("test task should panic");

        let rendered = config_task_join_error("server config write", join_error).to_string();
        assert!(rendered.contains("panicked"));
        assert!(!rendered.contains("do-not-expose-payload"));
    }

    #[tokio::test]
    async fn config_tasks_preserve_operation_across_nested_spawns() {
        use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, current_s3_http_operation_name, observe_s3_http_operation};
        let mut request = S3HttpRequestGuard::new("PUT");
        let child = request.in_scope(|| {
            observe_s3_http_operation(rustfs_s3_ops::S3Operation::CreateBucket);
            super::spawn_config_task(async {
                assert_eq!(current_s3_http_operation_name(), Some("s3:CreateBucket"));
                super::spawn_config_task(async { current_s3_http_operation_name() })
                    .await
                    .expect("nested transaction task completes")
            })
        });
        drop(request);
        assert_eq!(child.await.expect("transaction task completes"), Some("s3:CreateBucket"));
        assert_eq!(current_s3_http_operation_name(), None);
        assert_eq!(
            super::spawn_config_task(async { current_s3_http_operation_name() })
                .await
                .expect("internal transaction task completes"),
            None
        );
    }

    #[tokio::test]
    async fn config_tasks_finish_after_the_waiter_drops() {
        use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, current_s3_http_operation_name, observe_s3_http_operation};
        let admission = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = admission.clone().acquire_owned().await.expect("admission permit");
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let mut request = S3HttpRequestGuard::new("DELETE");
        let child = request.in_scope(|| {
            observe_s3_http_operation(rustfs_s3_ops::S3Operation::DeleteBucket);
            super::spawn_config_task(async move {
                entered_tx.send(()).expect("waiter is still present");
                release_rx.await.expect("transaction may finish");
                assert_eq!(current_s3_http_operation_name(), Some("s3:DeleteBucket"));
                drop(permit);
                finished_tx.send(()).expect("completion observer is still present");
            })
        });
        entered_rx.await.expect("transaction started");
        drop(child);
        drop(request);
        assert_eq!(admission.available_permits(), 0);
        release_tx.send(()).expect("detached transaction remains alive");
        finished_rx.await.expect("detached transaction finished");
        assert_eq!(admission.available_permits(), 1);
        assert_eq!(current_s3_http_operation_name(), None);
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[tokio::test]
    async fn diagnostic_config_tasks_preserve_first_owner_across_nested_spawns() {
        use crate::cluster::rpc::runtime_sources::{
            current_read_version_entry_source, current_read_version_request_caller, with_read_version_entry,
            with_read_version_request_caller,
        };
        use rustfs_io_metrics::internode_metrics::{ReadVersionEntrySource, ReadVersionRequestCaller};
        use rustfs_io_metrics::s3_http_metrics::{
            S3HttpRequestGuard, current_s3_http_operation_context, current_s3_http_operation_name, observe_s3_http_operation,
            with_s3_http_operation_context,
        };

        let mut request = S3HttpRequestGuard::new("PUT");
        let operation = request.in_scope(|| {
            observe_s3_http_operation(rustfs_s3_ops::S3Operation::CreateBucket);
            current_s3_http_operation_context().expect("captured bucket operation")
        });
        let task = with_s3_http_operation_context(Some(operation), async {
            with_read_version_request_caller(ReadVersionRequestCaller::Object, async {
                with_read_version_entry(ReadVersionEntrySource::TierConfigReload, async {
                    super::spawn_config_task(async {
                        assert_eq!(current_s3_http_operation_name(), Some("s3:CreateBucket"));
                        assert_eq!(current_read_version_request_caller(), Some(ReadVersionRequestCaller::Object));
                        assert_eq!(current_read_version_entry_source(), Some(ReadVersionEntrySource::TierConfigReload));
                        with_read_version_entry(ReadVersionEntrySource::ConfigRead, async {
                            super::spawn_config_task(async {
                                assert_eq!(current_s3_http_operation_name(), Some("s3:CreateBucket"));
                                assert_eq!(current_read_version_request_caller(), Some(ReadVersionRequestCaller::Object));
                                assert_eq!(current_read_version_entry_source(), Some(ReadVersionEntrySource::TierConfigReload));
                                Err::<(), _>("config failure")
                            })
                            .await
                            .expect("nested config task joins")
                        })
                        .await
                    })
                })
                .await
            })
            .await
        })
        .await;
        drop(request);
        assert_eq!(task.await.expect("config task joins"), Err("config failure"));
        assert_eq!(current_s3_http_operation_name(), None);
        assert_eq!(current_read_version_request_caller(), None);
        assert_eq!(current_read_version_entry_source(), None);
        super::spawn_config_task(async {
            assert_eq!(current_s3_http_operation_name(), None);
            assert_eq!(current_read_version_request_caller(), None);
            assert_eq!(current_read_version_entry_source(), None, "internal work invents no entry owner");
            with_read_version_entry(ReadVersionEntrySource::ConfigRead, async {
                assert_eq!(current_read_version_entry_source(), Some(ReadVersionEntrySource::ConfigRead));
            })
            .await;
        })
        .await
        .expect("unscoped config task joins");
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[tokio::test]
    async fn diagnostic_config_tasks_keep_context_and_permit_after_waiter_drop() {
        use crate::cluster::rpc::runtime_sources::{
            current_read_version_entry_source, current_read_version_request_caller, with_read_version_entry,
            with_read_version_request_caller,
        };
        use rustfs_io_metrics::internode_metrics::{ReadVersionEntrySource, ReadVersionRequestCaller};

        let admission = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = admission.clone().acquire_owned().await.expect("config task permit");
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let task = with_read_version_request_caller(ReadVersionRequestCaller::MetadataRead, async {
            with_read_version_entry(ReadVersionEntrySource::ServerInfoPools, async {
                super::spawn_config_task(async move {
                    entered_tx.send(()).expect("waiter is present");
                    release_rx.await.expect("config task may finish");
                    let observed = (current_read_version_request_caller(), current_read_version_entry_source());
                    drop(permit);
                    finished_tx.send(observed).expect("completion observer is present");
                })
            })
            .await
        })
        .await;
        entered_rx.await.expect("config task started");
        drop(task);
        assert_eq!(admission.available_permits(), 0, "dropping the waiter keeps admission owned");
        release_tx.send(()).expect("detached config task remains alive");
        assert_eq!(
            finished_rx.await.expect("detached config task completes"),
            (
                Some(ReadVersionRequestCaller::MetadataRead),
                Some(ReadVersionEntrySource::ServerInfoPools)
            )
        );
        assert_eq!(admission.available_permits(), 1);
        assert_eq!(current_read_version_request_caller(), None);
        assert_eq!(current_read_version_entry_source(), None);
    }

    #[test]
    fn system_metadata_volume_failures_map_to_retryable_write_errors() {
        for error in [Error::VolumeNotFound, Error::BucketNotFound(RUSTFS_META_BUCKET.to_string())] {
            assert_eq!(
                map_system_metadata_write_error(error, "buckets/example/.metadata.bin"),
                Error::InsufficientWriteQuorum(RUSTFS_META_BUCKET.to_string(), "buckets/example/.metadata.bin".to_string())
            );
        }

        let other = Error::other("metadata encoding failed");
        assert_eq!(map_system_metadata_write_error(other.clone(), "buckets/example/.metadata.bin"), other);
    }

    #[derive(Debug, Default)]
    struct MetadataWriteStore {
        error: Option<Error>,
        #[cfg(feature = "diagnostic-read-version-caller")]
        observations:
            std::sync::Mutex<Vec<(Option<rustfs_io_metrics::internode_metrics::ReadVersionEntrySource>, Option<&'static str>)>>,
        #[cfg(feature = "diagnostic-read-version-caller")]
        pending: bool,
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::object::ObjectIO for MetadataWriteStore {
        type Error = Error;
        type RangeSpec = HTTPRangeSpec;
        type HeaderMap = HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            _bucket: &str,
            _object: &str,
            _range: Option<Self::RangeSpec>,
            _headers: Self::HeaderMap,
            _opts: &Self::ObjectOptions,
        ) -> core::result::Result<Self::GetObjectReader, Self::Error> {
            Err(Error::FileNotFound)
        }

        async fn put_object(
            &self,
            _bucket: &str,
            _object: &str,
            _data: &mut Self::PutObjectReader,
            _opts: &Self::ObjectOptions,
        ) -> core::result::Result<Self::ObjectInfo, Self::Error> {
            #[cfg(feature = "diagnostic-read-version-caller")]
            {
                self.observations.lock().expect("observations lock").push((
                    crate::cluster::rpc::runtime_sources::current_read_version_entry_source(),
                    rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_name(),
                ));
                if self.pending {
                    std::future::pending::<()>().await;
                }
            }
            match self.error.clone() {
                Some(error) => Err(error),
                None => Ok(ObjectInfo::default()),
            }
        }
    }

    #[tokio::test]
    async fn save_config_preserves_retryable_system_volume_errors() {
        let store = Arc::new(MetadataWriteStore {
            error: Some(Error::BucketNotFound(RUSTFS_META_BUCKET.to_string())),
            #[cfg(feature = "diagnostic-read-version-caller")]
            observations: Default::default(),
            #[cfg(feature = "diagnostic-read-version-caller")]
            pending: false,
        });
        let error =
            save_config_with_opts_inner(store, "buckets/example/.metadata.bin", Vec::new(), &ObjectOptions::default(), false)
                .await
                .expect_err("missing metadata volume must fail");

        assert_eq!(
            error,
            Error::InsufficientWriteQuorum(RUSTFS_META_BUCKET.to_string(), "buckets/example/.metadata.bin".to_string())
        );
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[tokio::test]
    async fn diagnostic_config_write_retains_origin_and_api_for_results_and_cancellation() {
        use crate::cluster::rpc::runtime_sources::{current_read_version_entry_source, with_read_version_entry};
        use rustfs_io_metrics::internode_metrics::ReadVersionEntrySource;
        use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, current_s3_http_operation_context};

        let mut guard = S3HttpRequestGuard::new("PUT");
        let put = guard.in_scope(|| {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::PutObject);
            current_s3_http_operation_context().expect("captured PutObject")
        });
        for earlier in [None, Some(ReadVersionEntrySource::TierConfigReload)] {
            for api in [None, Some(put)] {
                for case in ["success", "error", "cancelled"] {
                    let store = Arc::new(MetadataWriteStore {
                        error: (case == "error").then_some(Error::VolumeNotFound),
                        pending: case == "cancelled",
                        ..Default::default()
                    });
                    let opts = ObjectOptions::default();
                    let write = async {
                        let result = tokio::time::timeout(
                            std::time::Duration::from_secs(1),
                            save_config_with_opts_inner(store.clone(), "buckets/diagnostic/state", Vec::new(), &opts, false),
                        )
                        .await;
                        match case {
                            "success" => assert!(result.expect("write completes").is_ok()),
                            "error" => {
                                assert!(matches!(result.expect("error completes"), Err(Error::InsufficientWriteQuorum(_, _))))
                            }
                            _ => assert!(result.is_err(), "pending write is cancelled"),
                        }
                    };
                    rustfs_io_metrics::s3_http_metrics::with_isolated_s3_http_operation_context(api, async {
                        match earlier {
                            Some(source) => with_read_version_entry(source, write).await,
                            None => write.await,
                        }
                    })
                    .await;
                    assert_eq!(
                        *store.observations.lock().expect("observations lock"),
                        vec![(Some(earlier.unwrap_or(ReadVersionEntrySource::ConfigWrite)), api.map(|_| "s3:PutObject"))]
                    );
                    assert_eq!(current_read_version_entry_source(), None, "write scope restores: {case}");
                    assert_eq!(current_s3_http_operation_context(), None, "API scope restores: {case}");
                }
            }
        }
    }
    use rustfs_lock::client::LockClient;
    use rustfs_lock::client::local::LocalClient;
    use rustfs_lock::{LockError, LockInfo, LockResponse, LockStats};
    use serde_json::Value;
    use serial_test::serial;
    use std::collections::HashMap;
    use std::fmt::{Debug, Formatter};
    use std::io::Cursor;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use time::OffsetDateTime;
    use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
    use tokio::sync::RwLock;

    #[derive(Debug, Default)]
    struct FailingClient;

    #[async_trait::async_trait]
    impl LockClient for FailingClient {
        async fn acquire_lock(&self, _request: &rustfs_lock::LockRequest) -> rustfs_lock::Result<LockResponse> {
            Err(LockError::internal("simulated offline client"))
        }

        async fn release(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            Ok(false)
        }

        async fn refresh(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            Ok(false)
        }

        async fn force_release(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            Ok(false)
        }

        async fn check_status(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<Option<LockInfo>> {
            Ok(None)
        }

        async fn get_stats(&self) -> rustfs_lock::Result<LockStats> {
            Ok(LockStats::default())
        }

        async fn close(&self) -> rustfs_lock::Result<()> {
            Ok(())
        }

        async fn is_online(&self) -> bool {
            false
        }

        async fn is_local(&self) -> bool {
            false
        }
    }

    #[derive(Debug)]
    struct RefreshControlledClient {
        inner: LocalClient,
        refresh_allowed: AtomicBool,
    }

    impl RefreshControlledClient {
        fn new(manager: Arc<rustfs_lock::GlobalLockManager>) -> Self {
            Self {
                inner: LocalClient::with_manager(manager),
                refresh_allowed: AtomicBool::new(true),
            }
        }

        fn reject_refreshes(&self) {
            self.refresh_allowed.store(false, Ordering::Release);
        }
    }

    #[async_trait::async_trait]
    impl LockClient for RefreshControlledClient {
        async fn acquire_lock(&self, request: &rustfs_lock::LockRequest) -> rustfs_lock::Result<LockResponse> {
            self.inner.acquire_lock(request).await
        }

        async fn release(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            self.inner.release(lock_id).await
        }

        async fn refresh(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            if !self.refresh_allowed.load(Ordering::Acquire) {
                return Ok(false);
            }
            self.inner.refresh(lock_id).await
        }

        async fn force_release(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            self.inner.force_release(lock_id).await
        }

        async fn check_status(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<Option<LockInfo>> {
            self.inner.check_status(lock_id).await
        }

        async fn get_stats(&self) -> rustfs_lock::Result<LockStats> {
            self.inner.get_stats().await
        }

        async fn close(&self) -> rustfs_lock::Result<()> {
            self.inner.close().await
        }

        async fn is_online(&self) -> bool {
            self.inner.is_online().await
        }

        async fn is_local(&self) -> bool {
            self.inner.is_local().await
        }
    }

    struct GuardedCursor {
        inner: Cursor<Vec<u8>>,
        _guard: Option<rustfs_lock::NamespaceLockGuard>,
    }

    impl AsyncRead for GuardedCursor {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    struct LockingConfigStorage {
        set_disks: Arc<SetDisks>,
        data: Vec<u8>,
    }

    impl Debug for LockingConfigStorage {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("LockingConfigStorage").finish()
        }
    }

    struct SetupTypeGuard {
        previous: SetupType,
    }

    impl SetupTypeGuard {
        async fn switch_to(next: SetupType) -> Self {
            let previous = current_setup_type().await;
            runtime_sources::set_setup_type(next).await;
            Self { previous }
        }
    }

    impl Drop for SetupTypeGuard {
        fn drop(&mut self) {
            let previous = self.previous.clone();
            let handle = tokio::runtime::Handle::current();
            tokio::task::block_in_place(|| {
                handle.block_on(async move {
                    runtime_sources::set_setup_type(previous).await;
                });
            });
        }
    }

    async fn current_setup_type() -> SetupType {
        runtime_sources::current_setup_type().await
    }

    impl LockingConfigStorage {
        async fn new(lockers: Vec<Arc<dyn LockClient>>, data: Vec<u8>) -> Self {
            let endpoints = vec![
                Endpoint::try_from("http://127.0.0.1:9000/data").expect("first endpoint should parse"),
                Endpoint::try_from("http://127.0.0.1:9001/data").expect("second endpoint should parse"),
            ];

            let set_disks = SetDisks::new(
                "config-test-owner".to_string(),
                Arc::new(RwLock::new(vec![None, None])),
                2,
                1,
                0,
                0,
                endpoints,
                crate::disk::format::FormatV3::new(1, 2),
                lockers,
            )
            .await;

            Self { set_disks, data }
        }

        fn object_info(&self, bucket: &str, object: &str) -> ObjectInfo {
            ObjectInfo {
                bucket: bucket.to_string(),
                name: object.to_string(),
                storage_class: None,
                mod_time: Some(OffsetDateTime::now_utc()),
                size: self.data.len() as i64,
                actual_size: self.data.len() as i64,
                is_dir: false,
                user_defined: Arc::new(HashMap::new()),
                parity_blocks: 0,
                data_blocks: 0,
                version_id: None,
                data_dir: None,
                delete_marker: false,
                transitioned_object: Default::default(),
                transition_version_state: Default::default(),
                restore_ongoing: false,
                restore_expires: None,
                user_tags: Arc::new(String::new()),
                explicit_tag_clear: false,
                parts: Arc::new(Vec::new()),
                is_latest: true,
                content_type: Some("application/json".to_string()),
                content_encoding: None,
                expires: None,
                num_versions: 1,
                successor_mod_time: None,
                put_object_reader: None,
                etag: None,
                inlined: false,
                metadata_only: false,
                version_only: false,
                replication_status_internal: None,
                replication_status: Default::default(),
                version_purge_status_internal: None,
                version_purge_status: Default::default(),
                replication_decision: String::new(),
                checksum: None,
                multipart_completion_replayed: false,
                put_usage: None,
                deleted_version_time: None,
                backfilled_old_current_size: None,
                ec_block_size: None,
            }
        }
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::object::ObjectIO for LockingConfigStorage {
        type Error = Error;
        type RangeSpec = HTTPRangeSpec;
        type HeaderMap = HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            bucket: &str,
            object: &str,
            _range: Option<HTTPRangeSpec>,
            _h: HeaderMap,
            opts: &ObjectOptions,
        ) -> Result<GetObjectReader> {
            let guard = if opts.no_lock {
                None
            } else {
                Some(
                    self.set_disks
                        .new_ns_lock(bucket, object)
                        .await?
                        .get_read_lock(std::time::Duration::from_millis(100))
                        .await
                        .map_err(|err| Error::other(format!("lock failed: {err}")))?,
                )
            };

            Ok(GetObjectReader {
                stream: Box::new(GuardedCursor {
                    inner: Cursor::new(self.data.clone()),
                    _guard: guard,
                }),
                object_info: self.object_info(bucket, object),
                buffered_body: None,
                body_source: Default::default(),
            })
        }

        async fn put_object(
            &self,
            _bucket: &str,
            _object: &str,
            _data: &mut PutObjReader,
            _opts: &ObjectOptions,
        ) -> Result<ObjectInfo> {
            panic!("unused in test")
        }
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::namespace::NamespaceLocking for LockingConfigStorage {
        type Error = crate::error::Error;
        type NamespaceLock = rustfs_lock::NamespaceLockWrapper;

        async fn new_ns_lock(&self, bucket: &str, object: &str) -> Result<rustfs_lock::NamespaceLockWrapper> {
            self.set_disks.new_ns_lock(bucket, object).await
        }
    }

    #[async_trait::async_trait]
    impl StorageAdminApi for LockingConfigStorage {
        type BackendInfo = rustfs_madmin::BackendInfo;
        type StorageInfo = rustfs_madmin::StorageInfo;
        type Disk = crate::disk::DiskStore;
        type Error = Error;

        async fn backend_info(&self) -> rustfs_madmin::BackendInfo {
            panic!("unused in test")
        }

        async fn storage_info(&self) -> rustfs_madmin::StorageInfo {
            panic!("unused in test")
        }

        async fn local_storage_info(&self) -> rustfs_madmin::StorageInfo {
            panic!("unused in test")
        }

        async fn disk_set_inventory(
            &self,
            _selector: crate::storage_api_contracts::admin::DiskSetSelector,
        ) -> Result<Vec<Option<crate::disk::DiskStore>>> {
            panic!("unused in test")
        }

        fn set_drive_counts(&self) -> Vec<usize> {
            vec![self.set_disks.set_endpoints.len()]
        }
    }

    #[test]
    fn test_decode_server_config_accepts_legacy_hidden_if_empty_alias() {
        let input = r#"{"storage_class":{"_":[{"key":"standard","value":"EC:2","hiddenIfEmpty":true}]}}"#;
        let cfg = decode_server_config_blob(input.as_bytes()).expect("decode should succeed");
        let kvs = cfg.get_value("storage_class", "_").expect("storage_class should exist");
        assert!(kvs.0[0].hidden_if_empty);
    }

    #[test]
    fn test_encrypted_server_config_requires_decrypt_before_decode() {
        // Reproduces the MinIO drop-in migration gap for the server config: MinIO
        // encrypts config.json at rest, so decode fails outright. The migration's
        // decrypt callback must run first to recover it.
        let plaintext = r#"{"storage_class":{"_":[{"key":"standard","value":"EC:2"}]}}"#.as_bytes();
        let ciphertext = rustfs_crypto::encrypt_data(b"root-secret-key", plaintext).expect("encrypt config blob");

        // Old behavior: decode cannot parse ciphertext -> Err -> migration skipped.
        assert!(
            decode_server_config_blob(&ciphertext).is_err(),
            "ciphertext must not decode as a server config"
        );

        // With the decrypt callback recovering plaintext first, decode succeeds.
        let decrypt_fn: crate::bucket::migration::LegacyBlobDecryptFn =
            std::sync::Arc::new(|data: &[u8]| rustfs_crypto::decrypt_data(b"root-secret-key", data).ok());
        let recovered = decrypt_fn(&ciphertext).expect("callback should decrypt the config blob");
        assert_eq!(recovered, plaintext);
        let cfg = decode_server_config_blob(&recovered).expect("decode should succeed on decrypted plaintext");
        let kvs = cfg.get_value("storage_class", "_").expect("storage_class should exist");
        assert_eq!(kvs.0[0].value, "EC:2");
    }

    #[test]
    fn test_decode_server_config_accepts_missing_hidden_if_empty() {
        let input = r#"{"storage_class":{"_":[{"key":"standard","value":"EC:2"}]}}"#;
        let cfg = decode_server_config_blob(input.as_bytes()).expect("decode should succeed");
        let kvs = cfg.get_value("storage_class", "_").expect("storage_class should exist");
        assert!(!kvs.0[0].hidden_if_empty);
    }

    #[test]
    fn test_decode_server_config_accepts_v33_object_shape() {
        let input = r#"{
          "version":"33",
          "credential":{"accessKey":"test","secretKey":"testtesttest"},
          "region":"us-east-1",
          "worm":"off",
          "storageclass":{"standard":"EC:2","rrs":"EC:1"},
          "notify":{},
          "logger":{},
          "compress":{"enabled":false},
          "openid":{},
          "policy":{"opa":{}},
          "ldapserverconfig":{}
        }"#;

        let cfg = decode_server_config_blob(input.as_bytes()).expect("decode should succeed");
        let kvs = cfg.get_value("storage_class", "_").expect("storage_class should exist");
        assert_eq!(kvs.get("standard"), "EC:2");
        assert_eq!(kvs.get("rrs"), "EC:1");
        assert_eq!(kvs.get("optimize"), "availability");
    }

    #[test]
    fn test_decode_server_config_reads_openid_providers() {
        let input = r#"{
          "version":"33",
          "storageclass":{"standard":"EC:2","rrs":"EC:1"},
          "openid":{
            "default":{
              "enable":true,
              "config_url":"https://example.com/.well-known/openid-configuration",
              "client_id":"console",
              "client_secret":"secret-value",
              "scopes":["openid","profile","email"],
              "other_audiences":["aud1", "aud2"],
              "redirect_uri_dynamic":true,
              "display_name":"Default Provider"
            },
            "smoke":{
              "enable":false,
              "config_url":"https://issuer.example.com/.well-known/openid-configuration",
              "client_id":"smoke-client",
              "scopes":["openid"],
              "redirect_uri_dynamic":false
            }
          }
        }"#;

        let cfg = decode_server_config_blob(input.as_bytes()).expect("decode should succeed");

        let default_kvs = cfg
            .get_value(IDENTITY_OPENID_SUB_SYS, DEFAULT_DELIMITER)
            .expect("default oidc provider should exist");
        assert_eq!(
            default_kvs.get(rustfs_config::oidc::OIDC_CONFIG_URL),
            "https://example.com/.well-known/openid-configuration"
        );
        assert_eq!(default_kvs.get(rustfs_config::oidc::OIDC_CLIENT_ID), "console");
        assert_eq!(default_kvs.get(rustfs_config::oidc::OIDC_SCOPES), "openid,profile,email");
        assert_eq!(default_kvs.get(rustfs_config::oidc::OIDC_OTHER_AUDIENCES), "aud1,aud2");
        assert_eq!(default_kvs.get(ENABLE_KEY), EnableState::On.to_string());

        let smoke_kvs = cfg
            .get_value(IDENTITY_OPENID_SUB_SYS, "smoke")
            .expect("named oidc provider should exist");
        assert_eq!(smoke_kvs.get(rustfs_config::oidc::OIDC_CLIENT_ID), "smoke-client");
        assert_eq!(
            smoke_kvs.get(rustfs_config::oidc::OIDC_REDIRECT_URI_DYNAMIC),
            EnableState::Off.to_string()
        );
    }

    #[test]
    fn test_decode_server_config_reads_notify_targets() {
        let input = r#"{
          "version":"33",
          "storageclass":{"standard":"EC:2","rrs":"EC:1"},
          "notify":{
            "webhook":{
              "primary":{
                "enable":true,
                "endpoint":"https://example.com/hook",
                "queue_dir":"/tmp/webhook-queue"
              }
            },
            "mqtt":{
              "default":{
                "enable":true,
                "topic":"events"
              },
              "analytics":{
                "enable":true,
                "broker":"tcp://127.0.0.1:1883",
                "topic":"events",
                "queue_dir":""
              }
            },
            "kafka":{
              "streaming":{
                "enable":true,
                "brokers":"127.0.0.1:9092,127.0.0.1:9093",
                "topic":"events-kafka",
                "acks":"all",
                "tls_enable":true
              }
            },
            "amqp":{
              "primary":{
                "enable":true,
                "url":"amqp://127.0.0.1:5672/%2f",
                "exchange":"rustfs.events",
                "routing_key":"objects",
                "persistent":true
              }
            },
            "mysql":{
              "primary":{
                "enable":true,
                "dsn_string":"rustfs:password@tcp(127.0.0.1:3306)/rustfs_events",
                "table":"rustfs_events",
                "queue_dir":"/tmp/mysql-queue",
                "max_open_connections":"2"
              }
            }
          }
        }"#;

        let cfg = decode_server_config_blob(input.as_bytes()).expect("decode should succeed");

        let webhook = cfg
            .get_value(NOTIFY_WEBHOOK_SUB_SYS, "primary")
            .expect("webhook target should be decoded");
        assert_eq!(webhook.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(webhook.get(rustfs_config::WEBHOOK_ENDPOINT), "https://example.com/hook");
        assert_eq!(webhook.get(rustfs_config::WEBHOOK_QUEUE_DIR), "/tmp/webhook-queue");

        let mqtt_default = cfg
            .get_value(NOTIFY_MQTT_SUB_SYS, DEFAULT_DELIMITER)
            .expect("mqtt default should be decoded");
        assert_eq!(mqtt_default.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(mqtt_default.get(rustfs_config::MQTT_TOPIC), "events");
        assert_eq!(
            mqtt_default.get(rustfs_config::MQTT_QUEUE_DIR),
            notify::DEFAULT_NOTIFY_MQTT_KVS.get(rustfs_config::MQTT_QUEUE_DIR)
        );

        let mqtt = cfg
            .get_value(NOTIFY_MQTT_SUB_SYS, "analytics")
            .expect("mqtt target should be decoded");
        assert_eq!(mqtt.get(rustfs_config::MQTT_BROKER), "tcp://127.0.0.1:1883");
        assert_eq!(mqtt.get(rustfs_config::MQTT_QUEUE_DIR), "");

        let kafka = cfg
            .get_value(NOTIFY_KAFKA_SUB_SYS, "streaming")
            .expect("kafka target should be decoded");
        assert_eq!(kafka.get(rustfs_config::KAFKA_BROKERS), "127.0.0.1:9092,127.0.0.1:9093");
        assert_eq!(kafka.get(rustfs_config::KAFKA_TOPIC), "events-kafka");
        assert_eq!(kafka.get(rustfs_config::KAFKA_ACKS), "all");
        assert_eq!(kafka.get(rustfs_config::KAFKA_TLS_ENABLE), "true");

        let amqp = cfg
            .get_value(NOTIFY_AMQP_SUB_SYS, "primary")
            .expect("amqp target should be decoded");
        assert_eq!(amqp.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(amqp.get(rustfs_config::AMQP_URL), "amqp://127.0.0.1:5672/%2f");
        assert_eq!(amqp.get(rustfs_config::AMQP_EXCHANGE), "rustfs.events");
        assert_eq!(amqp.get(rustfs_config::AMQP_ROUTING_KEY), "objects");
        assert_eq!(amqp.get(rustfs_config::AMQP_PERSISTENT), "true");

        let mysql = cfg
            .get_value(NOTIFY_MYSQL_SUB_SYS, "primary")
            .expect("mysql target should be decoded");
        assert_eq!(mysql.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(mysql.get(MYSQL_DSN_STRING), "rustfs:password@tcp(127.0.0.1:3306)/rustfs_events");
        assert_eq!(mysql.get(MYSQL_TABLE), "rustfs_events");
        assert_eq!(mysql.get(MYSQL_QUEUE_DIR), "/tmp/mysql-queue");
        assert_eq!(mysql.get(MYSQL_MAX_OPEN_CONNECTIONS), "2");
    }

    #[test]
    fn test_decode_server_config_reads_notify_shorthand_default() {
        let input = r#"{
          "version":"33",
          "storageclass":{"standard":"EC:2","rrs":"EC:1"},
          "notify":{
            "webhook":{
              "enable":true,
              "endpoint":"https://example.com/shorthand"
            }
          }
        }"#;

        let cfg = decode_server_config_blob(input.as_bytes()).expect("decode should succeed");
        let webhook_default = cfg
            .get_value(NOTIFY_WEBHOOK_SUB_SYS, DEFAULT_DELIMITER)
            .expect("default webhook config should be decoded");
        assert_eq!(webhook_default.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(webhook_default.get(rustfs_config::WEBHOOK_ENDPOINT), "https://example.com/shorthand");
    }

    #[test]
    fn test_decode_server_config_keeps_instance_named_like_field() {
        let input = r#"{
          "version":"33",
          "storageclass":{"standard":"EC:2","rrs":"EC:1"},
          "notify":{
            "webhook":{
              "enable":{
                "enable":true,
                "endpoint":"https://example.com/instance-enable"
              }
            }
          }
        }"#;

        let cfg = decode_server_config_blob(input.as_bytes()).expect("decode should succeed");
        let named = cfg
            .get_value(NOTIFY_WEBHOOK_SUB_SYS, "enable")
            .expect("instance named 'enable' should be decoded");
        assert_eq!(named.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(named.get(rustfs_config::WEBHOOK_ENDPOINT), "https://example.com/instance-enable");
    }

    #[test]
    fn test_decode_server_config_reads_audit_targets() {
        let input = r#"{
          "version":"33",
          "storageclass":{"standard":"EC:2","rrs":"EC:1"},
          "logger":{
            "webhook":{
              "primary":{
                "enable":true,
                "endpoint":"https://example.com/audit-hook",
                "queue_dir":"/tmp/audit-queue"
              }
            },
            "amqp":{
              "primary":{
                "enable":true,
                "url":"amqp://127.0.0.1:5672/%2f",
                "exchange":"rustfs.audit",
                "routing_key":"audit",
                "persistent":true
              }
            },
            "mqtt":{
              "default":{
                "enable":true,
                "topic":"audit-events"
              },
              "analytics":{
                "enable":true,
                "broker":"tcp://127.0.0.1:1883",
                "topic":"audit-events"
              }
            },
            "kafka":{
              "auditlog":{
                "enable":true,
                "brokers":"127.0.0.1:9092",
                "topic":"audit-events-kafka",
                "acks":"1"
              }
            }
          }
        }"#;

        let cfg = decode_server_config_blob(input.as_bytes()).expect("decode should succeed");

        let webhook = cfg
            .get_value(AUDIT_WEBHOOK_SUB_SYS, "primary")
            .expect("audit webhook target should be decoded");
        assert_eq!(webhook.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(webhook.get(rustfs_config::WEBHOOK_ENDPOINT), "https://example.com/audit-hook");
        assert_eq!(webhook.get(rustfs_config::WEBHOOK_QUEUE_DIR), "/tmp/audit-queue");

        let amqp = cfg
            .get_value(AUDIT_AMQP_SUB_SYS, "primary")
            .expect("audit amqp target should be decoded");
        assert_eq!(amqp.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(amqp.get(rustfs_config::AMQP_URL), "amqp://127.0.0.1:5672/%2f");
        assert_eq!(amqp.get(rustfs_config::AMQP_EXCHANGE), "rustfs.audit");
        assert_eq!(amqp.get(rustfs_config::AMQP_ROUTING_KEY), "audit");
        assert_eq!(amqp.get(rustfs_config::AMQP_PERSISTENT), "true");

        let mqtt_default = cfg
            .get_value(AUDIT_MQTT_SUB_SYS, DEFAULT_DELIMITER)
            .expect("audit mqtt default should be decoded");
        assert_eq!(mqtt_default.get(ENABLE_KEY), EnableState::On.to_string());
        assert_eq!(mqtt_default.get(rustfs_config::MQTT_TOPIC), "audit-events");

        let mqtt = cfg
            .get_value(AUDIT_MQTT_SUB_SYS, "analytics")
            .expect("audit mqtt target should be decoded");
        assert_eq!(mqtt.get(rustfs_config::MQTT_BROKER), "tcp://127.0.0.1:1883");

        let kafka = cfg
            .get_value(AUDIT_KAFKA_SUB_SYS, "auditlog")
            .expect("audit kafka target should be decoded");
        assert_eq!(kafka.get(rustfs_config::KAFKA_BROKERS), "127.0.0.1:9092");
        assert_eq!(kafka.get(rustfs_config::KAFKA_TOPIC), "audit-events-kafka");
    }

    #[test]
    fn test_encode_server_config_writes_external_object_shape() {
        let mut cfg = Config::new();
        let kvs = storage_class_kvs_mut(&mut cfg);
        kvs.insert("standard".to_string(), "EC:2".to_string());
        kvs.insert("rrs".to_string(), "EC:1".to_string());

        let out = encode_server_config_blob(&cfg, None).expect("encode should succeed");
        let v: Value = serde_json::from_slice(&out).expect("output should be json");
        assert!(v.get("version").is_some(), "external object should have version");
        assert!(v.get("storageclass").is_some(), "external object should have storageclass");
        assert!(v.get("storage_class").is_none(), "should not write rustfs map shape");
    }

    fn config_with_scanner_cycle(cycle: &str) -> Config {
        let mut cfg = Config::new();
        let mut kvs = scanner::DEFAULT_KVS.clone();
        kvs.insert(SCANNER_CYCLE.to_string(), cycle.to_string());
        cfg.0
            .entry(SCANNER_SUB_SYS.to_string())
            .or_default()
            .insert(DEFAULT_DELIMITER.to_string(), kvs);
        cfg
    }

    fn config_with_heal_cycle(cycle: &str) -> Config {
        let mut cfg = Config::new();
        let mut kvs = heal::DEFAULT_KVS.clone();
        kvs.insert(HEAL_BITROT_CYCLE.to_string(), cycle.to_string());
        cfg.0
            .entry(HEAL_SUB_SYS.to_string())
            .or_default()
            .insert(DEFAULT_DELIMITER.to_string(), kvs);
        cfg
    }

    /// `Config::new()` (and every decode built on it) reads the process-global
    /// `rustfs_config::server_config::DEFAULT_KVS` OnceLock at call time, and
    /// other tests in this binary register it via `crate::config::init()`
    /// mid-run. Equality assertions must therefore normalize both sides with
    /// one snapshot taken after both configs exist, never against a later
    /// `Config::new()`.
    fn default_kvs_snapshot() -> Option<&'static std::collections::HashMap<String, KVS>> {
        rustfs_config::server_config::DEFAULT_KVS.get()
    }

    /// Fills the default sections `cfg` is missing from an explicit
    /// [`default_kvs_snapshot`], mirroring `Config::set_defaults`.
    fn filled_with_default_kvs(mut cfg: Config, snapshot: Option<&std::collections::HashMap<String, KVS>>) -> Config {
        if let Some(defaults) = snapshot {
            for (sub_sys, kvs) in defaults {
                cfg.0
                    .entry(sub_sys.clone())
                    .or_default()
                    .entry(DEFAULT_DELIMITER.to_string())
                    .or_insert_with(|| kvs.clone());
            }
        }
        cfg
    }

    #[test]
    fn test_external_scanner_config_decodes_with_defaults() {
        let cfg =
            decode_server_config_blob(br#"{"version":"33","storageclass":{"standard":"","rrs":""},"scanner":{"cycle":"61"}}"#)
                .expect("external scanner config should decode");
        let scanner_kvs = cfg
            .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
            .expect("scanner subsystem should be present");

        assert_eq!(scanner_kvs.get(SCANNER_CYCLE), "61");
        assert_eq!(scanner_kvs.get(SCANNER_SPEED), scanner::DEFAULT_KVS.get(SCANNER_SPEED));
    }

    #[test]
    fn test_scanner_config_roundtrip_in_external_shape() {
        let cfg = config_with_scanner_cycle("61");
        let encoded = encode_server_config_blob(&cfg, None).expect("scanner config should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        assert_eq!(
            value
                .get(SCANNER_SUB_SYS)
                .and_then(Value::as_object)
                .and_then(|section| section.get(SCANNER_CYCLE))
                .and_then(Value::as_str),
            Some("61")
        );

        let decoded = decode_server_config_blob(&encoded).expect("encoded scanner config should decode");
        assert_eq!(
            decoded
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("scanner config should survive roundtrip")
                .get(SCANNER_CYCLE),
            "61"
        );
    }

    #[test]
    fn test_heal_config_roundtrip_in_external_shape() {
        let cfg = config_with_heal_cycle("off");
        let encoded = encode_server_config_blob(&cfg, None).expect("heal config should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        assert_eq!(
            value
                .get(HEAL_SUB_SYS)
                .and_then(Value::as_object)
                .and_then(|section| section.get(HEAL_BITROT_CYCLE))
                .and_then(Value::as_str),
            Some("off")
        );

        let decoded = decode_server_config_blob(&encoded).expect("encoded heal config should decode");
        assert_eq!(
            decoded
                .get_value(HEAL_SUB_SYS, DEFAULT_DELIMITER)
                .expect("heal config should survive roundtrip")
                .get(HEAL_BITROT_CYCLE),
            "off"
        );
    }

    #[test]
    fn root_heal_null_decodes_as_no_override_and_is_canonicalized_on_save() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "heal":null,
          "future_root":{"mode":"keep"},
          "openid":{"default":{
            "config_url":"https://issuer.example/.well-known/openid-configuration",
            "client_id":"console",
            "client_secret":"oidc-secret",
            "future_provider_control":"keep"
          }},
          "notify":{"webhook":{"primary":{
            "enable":true,
            "endpoint":"https://notify.example/hook",
            "auth_token":"notify-secret",
            "future_notify_control":"keep"
          }}},
          "logger":{"webhook":{"primary":{
            "enable":true,
            "endpoint":"https://audit.example/hook",
            "auth_token":"audit-secret",
            "future_audit_control":"keep"
          }}}
        }"#;

        let cfg = decode_server_config_blob(seed).expect("root heal null should mean no persisted override");
        // The heal section may hold registered defaults, so assert on the
        // semantic diff instead of the section's presence.
        assert!(build_scalar_config_object(&cfg, heal_config_descriptor()).is_empty());
        assert!(!is_standard_object_server_config(seed));

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("legacy seed should canonicalize on an authorized save");
        let value: Value = serde_json::from_slice(&encoded).expect("canonical config should be valid JSON");
        assert!(value.get(HEAL_SUB_SYS).is_none());
        assert_eq!(value["future_root"]["mode"].as_str(), Some("keep"));
        assert_eq!(value["openid"]["default"]["client_secret"].as_str(), Some("oidc-secret"));
        assert_eq!(value["openid"]["default"]["future_provider_control"].as_str(), Some("keep"));
        assert_eq!(value["notify"]["webhook"]["primary"]["auth_token"].as_str(), Some("notify-secret"));
        assert_eq!(value["notify"]["webhook"]["primary"]["future_notify_control"].as_str(), Some("keep"));
        assert_eq!(value["logger"]["webhook"]["primary"]["auth_token"].as_str(), Some("audit-secret"));
        assert_eq!(value["logger"]["webhook"]["primary"]["future_audit_control"].as_str(), Some("keep"));
        assert!(is_standard_object_server_config(&encoded));
    }

    #[test]
    fn legacy_scalar_section_shapes_decode_as_no_override_and_canonicalize_on_save() {
        let base = decode_server_config_blob(br#"{"version":"33","storageclass":{"standard":"","rrs":""}}"#)
            .expect("base config should decode");

        let ignorable_sections = [
            (SCANNER_SUB_SYS, r#""scanner":null"#),
            (SCANNER_SUB_SYS, r#""scanner":"cycle=61""#),
            (HEAL_SUB_SYS, r#""heal":"""#),
            (HEAL_SUB_SYS, r#""heal":false"#),
            (HEAL_SUB_SYS, r#""heal":0"#),
            (HEAL_SUB_SYS, r#""heal":{"default":null}"#),
            (HEAL_SUB_SYS, r#""heal":{"_":null}"#),
        ];

        for (section_key, section) in ignorable_sections {
            let input = format!(r#"{{"version":"33","storageclass":{{"standard":"","rrs":""}},{section}}}"#);
            let cfg = decode_server_config_blob(input.as_bytes())
                .unwrap_or_else(|err| panic!("legacy scalar section {section} should be ignored, got: {err}"));
            let snapshot = default_kvs_snapshot();
            assert_eq!(
                filled_with_default_kvs(cfg.clone(), snapshot),
                filled_with_default_kvs(base.clone(), snapshot),
                "ignored section {section} must contribute no overrides"
            );
            assert!(
                !is_standard_object_server_config(input.as_bytes()),
                "seed with {section} must not count as standard so a save rewrites it"
            );

            let encoded =
                encode_server_config_blob(&cfg, Some(input.as_bytes())).expect("legacy seed should canonicalize on save");
            let value: Value = serde_json::from_slice(&encoded).expect("canonical config should be valid JSON");
            assert!(
                value.get(section_key).is_none(),
                "canonical save must scrub the {section} remnant, got: {value}"
            );
            assert!(is_standard_object_server_config(&encoded));
            decode_server_config_blob(&encoded).expect("canonicalized config must decode cleanly");
        }
    }

    #[test]
    fn scrubbing_ignorable_nested_member_preserves_unknown_section_fields() {
        let input = br#"{"version":"33","storageclass":{"standard":"","rrs":""},"heal":{"_":null,"future_flag":"keep"}}"#;

        let cfg = decode_server_config_blob(input).expect("ignorable nested member should not fail decode");
        assert!(!is_standard_object_server_config(input));

        let encoded = encode_server_config_blob(&cfg, Some(input)).expect("seed should canonicalize on save");
        let value: Value = serde_json::from_slice(&encoded).expect("canonical config should be valid JSON");
        assert!(value[HEAL_SUB_SYS].get(DEFAULT_DELIMITER).is_none(), "null member must be scrubbed");
        assert_eq!(
            value[HEAL_SUB_SYS]["future_flag"].as_str(),
            Some("keep"),
            "unknown section fields must survive the scrub"
        );
        assert!(is_standard_object_server_config(&encoded));
        decode_server_config_blob(&encoded).expect("canonicalized config must decode cleanly");
    }

    #[test]
    fn value_level_scalar_config_errors_remain_rejected() {
        let invalid_sections = [
            r#""heal":{"bitrot_cycle":null}"#,
            r#""heal":[{"key":"bitrot_cycle","value":null}]"#,
        ];

        for section in invalid_sections {
            let input = format!(r#"{{"version":"33","storageclass":{{"standard":"","rrs":""}},{section}}}"#);
            let err = decode_server_config_blob(input.as_bytes())
                .expect_err("value-level errors inside object/array shapes must remain rejected");
            assert!(
                err.to_string().contains("expected a scalar"),
                "invalid section {section} returned an unrelated error: {err}"
            );
        }
    }

    #[test]
    fn ignored_scalar_sections_do_not_defeat_unrecognized_config_detection() {
        let err = decode_server_config_blob(br#"{"scanner":"","heal":null}"#)
            .expect_err("a config with only ignorable sections and no recognized header is still unrecognized");
        assert!(
            err.to_string().contains("unrecognized external server config shape"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn valid_heal_object_and_kvs_array_shapes_remain_accepted() {
        let empty_object = br#"{"version":"33","storageclass":{"standard":"","rrs":""},"heal":{}}"#;
        let cfg = decode_server_config_blob(empty_object).expect("empty heal object should decode as no override");
        // The heal section may hold registered defaults, so assert on the
        // semantic diff instead of the section's presence.
        assert!(build_scalar_config_object(&cfg, heal_config_descriptor()).is_empty());

        let kvs_array =
            br#"{"version":"33","storageclass":{"standard":"","rrs":""},"heal":[{"key":"bitrot_cycle","value":"off"}]}"#;
        let cfg = decode_server_config_blob(kvs_array).expect("heal KVS array should decode");
        assert_eq!(
            build_scalar_config_object(&cfg, heal_config_descriptor())
                .get(HEAL_BITROT_CYCLE)
                .and_then(Value::as_str),
            Some("off")
        );
    }

    #[test]
    fn scanner_update_preserves_unknown_root_and_oidc_provider_fields() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "future_root":{"mode":"keep"},
          "openid":{"default":{
            "config_url":"https://issuer.example/.well-known/openid-configuration",
            "client_id":"console",
            "future_provider_control":"keep"
          }}
        }"#;
        let mut cfg = decode_server_config_blob(seed).expect("seed config should decode");
        cfg.0
            .entry(SCANNER_SUB_SYS.to_string())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_string())
            .or_insert_with(|| scanner::DEFAULT_KVS.clone())
            .insert(SCANNER_CYCLE.to_string(), "61".to_string());

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("scanner update should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        assert_eq!(value["future_root"]["mode"].as_str(), Some("keep"));
        assert_eq!(value["openid"]["default"]["future_provider_control"].as_str(), Some("keep"));
        assert_eq!(value["openid"]["default"]["client_id"].as_str(), Some("console"));
    }

    #[test]
    fn storageclass_reset_removes_stale_inline_block_from_seed() {
        let seed = br#"{
          "version":"33",
          "storageclass":{
            "standard":"EC:2",
            "rrs":"EC:1",
            "optimize":"availability",
            "inline_block":"64KiB",
            "future_storage_control":"keep"
          }
        }"#;

        let encoded = encode_server_config_blob(&Config::new(), Some(seed)).expect("storageclass reset should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let storageclass = value["storageclass"].as_object().expect("storageclass object");

        assert!(storageclass.get(crate::config::storageclass::INLINE_BLOCK).is_none());
        assert_eq!(storageclass["future_storage_control"].as_str(), Some("keep"));
    }

    #[test]
    fn target_update_preserves_unknown_fields_without_restoring_removed_instances() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "notify":{"webhook":{
            "primary":{
              "enable":true,
              "endpoint":"https://notify.example/old",
              "auth_token":"notify-secret",
              "future_control":"keep"
            },
            "removed":{"enable":true,"endpoint":"https://notify.example/removed"},
            "retained":{"enable":true,"endpoint":"https://notify.example/retained","future_control":"keep"},
            "enable":{"enable":true,"endpoint":"https://notify.example/named-enable","future_control":"keep"}
          }}
        }"#;
        let mut cfg = decode_server_config_blob(seed).expect("target seed should decode");
        let webhook = cfg
            .0
            .get_mut(NOTIFY_WEBHOOK_SUB_SYS)
            .expect("notify webhook subsystem should exist");
        webhook
            .get_mut("primary")
            .expect("primary target should exist")
            .insert(rustfs_config::WEBHOOK_ENDPOINT.to_string(), "https://notify.example/new".to_string());
        webhook.remove("removed");
        webhook.remove("retained");

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("target update should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let webhook = value["notify"]["webhook"].as_object().expect("webhook section");

        assert_eq!(webhook["primary"]["endpoint"].as_str(), Some("https://notify.example/new"));
        assert_eq!(webhook["primary"]["auth_token"].as_str(), Some("notify-secret"));
        assert_eq!(webhook["primary"]["future_control"].as_str(), Some("keep"));
        assert!(webhook.get("removed").is_none());
        assert_eq!(webhook["retained"]["future_control"].as_str(), Some("keep"));
        assert!(webhook["retained"].get("enable").is_none());
        assert!(webhook["retained"].get("endpoint").is_none());
        assert_eq!(webhook["enable"]["endpoint"].as_str(), Some("https://notify.example/named-enable"));
        assert_eq!(webhook["enable"]["future_control"].as_str(), Some("keep"));
    }

    #[test]
    fn shorthand_target_update_preserves_shape_and_unknown_nested_fields() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "notify":{"webhook":{
            "enable":true,
            "endpoint":"https://notify.example/old",
            "future_control":{"endpoint":"leave-untouched","mode":"keep"}
          }}
        }"#;
        let mut cfg = decode_server_config_blob(seed).expect("shorthand target should decode");
        cfg.0
            .get_mut(NOTIFY_WEBHOOK_SUB_SYS)
            .and_then(|targets| targets.get_mut(DEFAULT_DELIMITER))
            .expect("default webhook target should exist")
            .insert(rustfs_config::WEBHOOK_ENDPOINT.to_string(), "https://notify.example/new".to_string());

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("shorthand target update should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let webhook = value["notify"]["webhook"].as_object().expect("webhook shorthand object");

        assert_eq!(webhook["endpoint"].as_str(), Some("https://notify.example/new"));
        assert!(webhook.get("default").is_none());
        assert_eq!(webhook["future_control"]["endpoint"].as_str(), Some("leave-untouched"));
        assert_eq!(webhook["future_control"]["mode"].as_str(), Some("keep"));
        let decoded = decode_server_config_blob(&encoded).expect("updated shorthand target should remain decodable");
        assert_eq!(
            decoded
                .get_value(NOTIFY_WEBHOOK_SUB_SYS, DEFAULT_DELIMITER)
                .expect("updated default webhook target")
                .get(rustfs_config::WEBHOOK_ENDPOINT),
            "https://notify.example/new"
        );
    }

    #[test]
    fn target_comments_roundtrip_and_clear_without_changing_delivery_settings() {
        let seed = br#"{
          "version":"33",
          "notify":{"webhook":{"primary":{"enable":true,"endpoint":"https://example.test/hook","auth_token":"sample"}}},
          "audit":{"webhook":{"primary":{"enable":true,"endpoint":"https://example.test/hook","auth_token":"sample","comment":""}}}
        }"#;
        let initial = decode_server_config_blob(seed).unwrap();
        for subsystem in [NOTIFY_WEBHOOK_SUB_SYS, AUDIT_WEBHOOK_SUB_SYS] {
            let mut changed = initial.clone();
            changed
                .0
                .get_mut(subsystem)
                .unwrap()
                .get_mut("primary")
                .unwrap()
                .insert(rustfs_config::COMMENT_KEY.into(), "  routing update  ".into());
            assert!(!configs_semantically_equal(&initial, &changed));
            let encoded = encode_server_config_blob(&changed, Some(seed)).unwrap();
            let mut restored = decode_server_config_blob(&encoded).unwrap();
            assert!(configs_semantically_equal(&changed, &restored));
            let instance = restored.0.get_mut(subsystem).unwrap().get_mut("primary").unwrap();
            assert_eq!(instance.get(rustfs_config::COMMENT_KEY), "  routing update  ");
            assert_eq!(instance.get(rustfs_config::WEBHOOK_ENDPOINT), "https://example.test/hook");
            assert_eq!(instance.get(rustfs_config::WEBHOOK_AUTH_TOKEN), "sample");
            instance.insert(rustfs_config::COMMENT_KEY.into(), String::new());
            let cleared = encode_server_config_blob(&restored, Some(&encoded)).unwrap();
            assert!(configs_semantically_equal(&initial, &decode_server_config_blob(&cleared).unwrap()));
        }
    }

    #[test]
    fn target_comments_cannot_materialize_an_instance_from_enabled_defaults() {
        let seed = br#"{
          "version":"33",
          "notify":{"webhook":{
            "default":{"enable":true,"endpoint":"https://example.test/hook"},
            "ignored":{"comment":"legacy note"},
            "primary":{"enable":true,"comment":"explicit instance"}
          }}
        }"#;
        let initial = decode_server_config_blob(seed).unwrap();
        let encoded = encode_server_config_blob(&initial, Some(seed)).unwrap();
        let restored = decode_server_config_blob(&encoded).unwrap();
        for cfg in [&initial, &restored] {
            assert!(cfg.get_value(NOTIFY_WEBHOOK_SUB_SYS, "ignored").is_none());
            let primary = cfg.get_value(NOTIFY_WEBHOOK_SUB_SYS, "primary").unwrap();
            assert_eq!(primary.get(ENABLE_KEY), EnableState::On.to_string());
            assert_eq!(primary.get(rustfs_config::COMMENT_KEY), "explicit instance");
        }
    }

    #[test]
    fn target_kvs_update_preserves_unknown_entries_and_attributes() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "notify":{"webhook":{"primary":[
            {"key":"enable","value":"on","hidden_if_empty":false},
            {"key":"endpoint","value":"https://notify.example/old","future_attribute":"keep-endpoint"},
            {"key":"comment","value":"old","future_attribute":"keep-note"},
            {"key":"future_control","value":"keep","future_attribute":"keep-control"}
          ]}}
        }"#;
        let mut cfg = decode_server_config_blob(seed).expect("target KVS seed should decode");
        let target = cfg
            .0
            .get_mut(NOTIFY_WEBHOOK_SUB_SYS)
            .and_then(|targets| targets.get_mut("primary"))
            .expect("primary webhook target should exist");
        assert_eq!(target.get(rustfs_config::COMMENT_KEY), "old");
        target.insert(rustfs_config::COMMENT_KEY.to_string(), " new note ".to_string());
        target.insert(rustfs_config::WEBHOOK_ENDPOINT.to_string(), "https://notify.example/new".to_string());

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("target KVS update should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let entries = value["notify"]["webhook"]["primary"]
            .as_array()
            .expect("target KVS shape should be preserved");
        let note = entries
            .iter()
            .find(|entry| entry["key"] == rustfs_config::COMMENT_KEY)
            .unwrap();
        assert_eq!(note["value"], " new note ");
        assert_eq!(note["future_attribute"], "keep-note");
        let endpoint = entries
            .iter()
            .find(|entry| entry["key"].as_str() == Some(rustfs_config::WEBHOOK_ENDPOINT))
            .expect("endpoint entry should remain");
        let future = entries
            .iter()
            .find(|entry| entry["key"].as_str() == Some("future_control"))
            .expect("unknown target entry should remain");

        assert_eq!(endpoint["value"].as_str(), Some("https://notify.example/new"));
        assert_eq!(endpoint["future_attribute"].as_str(), Some("keep-endpoint"));
        assert_eq!(future["value"].as_str(), Some("keep"));
        assert_eq!(future["future_attribute"].as_str(), Some("keep-control"));
    }

    #[test]
    fn target_default_aliases_keep_unknown_fields_at_their_original_paths() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "notify":{"webhook":{
            "_":{"enable":false,"endpoint":"https://notify.example/alias","future_alias":"keep"},
            "default":{"enable":true,"endpoint":"https://notify.example/default","future_default":"keep"}
          }}
        }"#;
        let cfg = decode_server_config_blob(seed).expect("dual default aliases should decode");
        let expected_endpoint = cfg
            .get_value(NOTIFY_WEBHOOK_SUB_SYS, DEFAULT_DELIMITER)
            .expect("default webhook target should exist")
            .get(rustfs_config::WEBHOOK_ENDPOINT);

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("default alias should canonicalize");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let webhook = value["notify"]["webhook"].as_object().expect("webhook section");

        assert_eq!(webhook[DEFAULT_DELIMITER]["endpoint"].as_str(), Some(expected_endpoint.as_str()));
        assert_eq!(webhook["default"]["endpoint"].as_str(), Some(expected_endpoint.as_str()));
        assert_eq!(webhook[DEFAULT_DELIMITER]["future_alias"].as_str(), Some("keep"));
        assert_eq!(webhook["default"]["future_default"].as_str(), Some("keep"));
    }

    #[test]
    fn test_scanner_config_changes_are_semantically_significant() {
        let baseline = Config::new();
        let scanner_changed = config_with_scanner_cycle("61");
        let heal_changed = config_with_heal_cycle("off");

        assert!(!configs_semantically_equal(&baseline, &scanner_changed));
        assert!(!configs_semantically_equal(&baseline, &heal_changed));
    }

    #[test]
    fn test_scanner_config_reset_removes_override_and_preserves_unknown_fields() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "scanner":{"cycle":"61","future_control":"keep"}
        }"#;
        let cfg = config_with_scanner_cycle("");

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("reset scanner config should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let scanner = value
            .get(SCANNER_SUB_SYS)
            .and_then(Value::as_object)
            .expect("unknown scanner fields should be preserved");

        assert!(scanner.get(SCANNER_CYCLE).is_none(), "default cycle must not remain persisted");
        assert_eq!(scanner.get("future_control").and_then(Value::as_str), Some("keep"));
    }

    #[test]
    fn test_encode_decode_roundtrip_preserves_all_scanner_keys() {
        let mut cfg = Config::new();
        let scanner_kvs = cfg
            .0
            .entry(SCANNER_SUB_SYS.to_string())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_string())
            .or_insert_with(|| scanner::DEFAULT_KVS.clone());

        for key in SCANNER_KEYS {
            let value = match *key {
                SCANNER_SPEED => "fast",
                SCANNER_IDLE_MODE => "false",
                // "1" is this key's default, which the diff encoding omits.
                SCANNER_WALKERS_PER_DISK => "2",
                _ => "1",
            };
            scanner_kvs.insert((*key).to_string(), value.to_string());
        }

        let encoded = encode_server_config_blob(&cfg, None).expect("scanner config should encode");
        let external: Value = serde_json::from_slice(&encoded).expect("encoded scanner config should be valid json");
        let external_scanner = external
            .get(SCANNER_SUB_SYS)
            .and_then(Value::as_object)
            .expect("encoded scanner config should exist");
        assert!(SCANNER_KEYS.iter().all(|key| external_scanner.contains_key(*key)));

        let decoded = decode_server_config_blob(&encoded).expect("scanner config should decode");
        let decoded_scanner = decoded
            .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
            .expect("decoded scanner config should exist");
        for key in SCANNER_KEYS {
            let expected = match *key {
                SCANNER_SPEED => "fast",
                SCANNER_IDLE_MODE => "false",
                // "1" is this key's default, which the diff encoding omits.
                SCANNER_WALKERS_PER_DISK => "2",
                _ => "1",
            };
            assert_eq!(decoded_scanner.get(key), expected, "scanner key {key} should survive roundtrip");
        }
    }

    #[test]
    fn test_decode_accepts_scanner_only_external_config() {
        let decoded = decode_server_config_blob(br#"{"scanner":{"cycle":"61"}}"#).expect("scanner-only config should decode");

        assert_eq!(
            decoded
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("decoded scanner config should exist")
                .get(SCANNER_CYCLE),
            "61"
        );
    }

    #[test]
    fn test_decode_accepts_nested_scanner_config() {
        let decoded =
            decode_server_config_blob(br#"{"scanner":{"default":{"cycle":"61"}}}"#).expect("nested scanner config should decode");

        assert_eq!(
            decoded
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("decoded scanner config should exist")
                .get(SCANNER_CYCLE),
            "61"
        );
    }

    #[test]
    fn test_decode_accepts_scanner_kvs_array() {
        let decoded = decode_server_config_blob(br#"{"scanner":[{"key":"cycle","value":"61","hidden_if_empty":false}]}"#)
            .expect("scanner KVS array should decode");

        assert_eq!(
            decoded
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("decoded scanner config should exist")
                .get(SCANNER_CYCLE),
            "61"
        );
    }

    #[test]
    fn test_scanner_config_preserves_unknown_nested_fields() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "scanner":{
            "default":{"cycle":"61","future_control":"keep"},
            "future_section":{"mode":"keep"}
          }
        }"#;
        let cfg = config_with_scanner_cycle("62");

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("nested scanner config should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let scanner = value
            .get(SCANNER_SUB_SYS)
            .and_then(Value::as_object)
            .expect("nested scanner config should remain an object");
        let default = scanner
            .get("default")
            .and_then(Value::as_object)
            .expect("nested default scanner config should remain an object");

        assert_eq!(default.get(SCANNER_CYCLE).and_then(Value::as_str), Some("62"));
        assert_eq!(default.get("future_control").and_then(Value::as_str), Some("keep"));
        assert_eq!(
            scanner
                .get("future_section")
                .and_then(Value::as_object)
                .and_then(|section| section.get("mode"))
                .and_then(Value::as_str),
            Some("keep")
        );
    }

    #[test]
    fn test_scanner_config_reset_clears_nested_override_without_losing_unknown_fields() {
        let seed = br#"{
          "version":"33",
          "scanner":{
            "default":{"cycle":"61","future_control":"keep"},
            "future_section":{"mode":"keep"}
          }
        }"#;
        let cfg = config_with_scanner_cycle("");

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("nested scanner reset should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let scanner = value[SCANNER_SUB_SYS].as_object().expect("scanner object");
        let default = scanner["default"].as_object().expect("nested default scanner object");

        assert!(default.get(SCANNER_CYCLE).is_none());
        assert_eq!(default.get("future_control").and_then(Value::as_str), Some("keep"));
        assert_eq!(scanner["future_section"]["mode"].as_str(), Some("keep"));
    }

    #[test]
    fn test_direct_scanner_shape_clears_stale_nested_known_keys() {
        let seed = br#"{
          "version":"33",
          "scanner":{
            "cycle":"61",
            "default":{"cycle":"59","future_control":"keep"}
          }
        }"#;
        let cfg = config_with_scanner_cycle("62");

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("mixed scanner shape should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let scanner = value[SCANNER_SUB_SYS].as_object().expect("scanner object");

        assert_eq!(scanner.get(SCANNER_CYCLE).and_then(Value::as_str), Some("62"));
        assert!(scanner["default"].get(SCANNER_CYCLE).is_none());
        assert_eq!(scanner["default"]["future_control"].as_str(), Some("keep"));
        let decoded = decode_server_config_blob(&encoded).expect("mixed scanner shape should decode");
        assert_eq!(
            decoded
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("decoded scanner")
                .get(SCANNER_CYCLE),
            "62"
        );
    }

    #[test]
    fn test_scanner_config_preserves_unknown_kvs_entries() {
        let seed = br#"{
          "version":"33",
          "storageclass":{"standard":"","rrs":""},
          "scanner":[
            {"key":"cycle","value":"61","hidden_if_empty":false,"future_attribute":"keep-cycle"},
            {"key":"future_control","value":"keep","future_attribute":"keep"}
          ]
        }"#;
        let cfg = config_with_scanner_cycle("62");

        let encoded = encode_server_config_blob(&cfg, Some(seed)).expect("scanner KVS array should encode");
        let value: Value = serde_json::from_slice(&encoded).expect("encoded config should be valid json");
        let scanner = value
            .get(SCANNER_SUB_SYS)
            .and_then(Value::as_array)
            .expect("scanner KVS config should remain an array");
        let cycle = scanner
            .iter()
            .find(|entry| entry.get("key").and_then(Value::as_str) == Some(SCANNER_CYCLE))
            .expect("updated scanner cycle should remain in the KVS array");
        let future = scanner
            .iter()
            .find(|entry| entry.get("key").and_then(Value::as_str) == Some("future_control"))
            .expect("unknown scanner KVS entry should be preserved");

        assert_eq!(cycle.get("value").and_then(Value::as_str), Some("62"));
        assert_eq!(cycle.get("hidden_if_empty").and_then(Value::as_bool), Some(false));
        assert_eq!(cycle.get("future_attribute").and_then(Value::as_str), Some("keep-cycle"));
        assert_eq!(future.get("value").and_then(Value::as_str), Some("keep"));
        assert_eq!(future.get("future_attribute").and_then(Value::as_str), Some("keep"));
    }

    #[test]
    fn test_decode_rejects_non_scalar_known_scanner_value() {
        let err = decode_server_config_blob(br#"{"version":"33","scanner":{"cycle":{"seconds":61}}}"#)
            .expect_err("non-scalar scanner values should be rejected");

        assert!(
            err.to_string()
                .contains("invalid external scanner config value for cycle: expected a scalar"),
            "unexpected scanner decode error: {err}"
        );
    }

    #[test]
    fn test_decode_rejects_malformed_known_scanner_kvs_value() {
        let err = decode_server_config_blob(br#"{"scanner":[{"key":"cycle","value":{"seconds":61}}]}"#)
            .expect_err("non-scalar scanner KVS values should be rejected");

        assert!(
            err.to_string()
                .contains("invalid external scanner config value for cycle: expected a scalar"),
            "unexpected scanner decode error: {err}"
        );
    }

    #[test]
    fn test_encode_server_config_writes_openid_object_shape() {
        let mut cfg = Config::new();
        let mut oidc_section = std::collections::HashMap::new();
        let mut default_provider = oidc::DEFAULT_IDENTITY_OPENID_KVS.clone();
        default_provider.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        default_provider.insert(
            rustfs_config::oidc::OIDC_CONFIG_URL.to_string(),
            "https://example.com/.well-known/openid-configuration".to_string(),
        );
        default_provider.insert(rustfs_config::oidc::OIDC_CLIENT_ID.to_string(), "console".to_string());
        default_provider.insert(rustfs_config::oidc::OIDC_SCOPES.to_string(), "openid,profile,email".to_string());
        default_provider.insert(rustfs_config::oidc::OIDC_OTHER_AUDIENCES.to_string(), "aud1,aud2".to_string());
        oidc_section.insert(DEFAULT_DELIMITER.to_string(), default_provider);
        cfg.0.insert(IDENTITY_OPENID_SUB_SYS.to_string(), oidc_section);

        let out = encode_server_config_blob(&cfg, None).expect("encode should succeed");
        let v: Value = serde_json::from_slice(&out).expect("output should be json");
        let openid = v
            .get("openid")
            .and_then(Value::as_object)
            .expect("output should include openid object");
        let default_provider = openid
            .get("default")
            .and_then(Value::as_object)
            .expect("default provider should be encoded");

        assert_eq!(
            default_provider
                .get(rustfs_config::oidc::OIDC_CLIENT_ID)
                .and_then(Value::as_str),
            Some("console")
        );
        assert_eq!(
            default_provider
                .get(rustfs_config::oidc::OIDC_SCOPES)
                .and_then(Value::as_array)
                .map(|values| values.iter().filter_map(Value::as_str).collect::<Vec<_>>()),
            Some(vec!["openid", "profile", "email"])
        );
        assert_eq!(
            default_provider
                .get(rustfs_config::oidc::OIDC_OTHER_AUDIENCES)
                .and_then(Value::as_array)
                .map(|values| values.iter().filter_map(Value::as_str).collect::<Vec<_>>()),
            Some(vec!["aud1", "aud2"])
        );
        assert_eq!(default_provider.get(ENABLE_KEY).and_then(Value::as_bool), Some(true));
    }

    #[test]
    fn test_encode_server_config_writes_notify_object_shape() {
        let mut cfg = Config::new();
        let mut webhook_section = std::collections::HashMap::new();
        webhook_section.insert(DEFAULT_DELIMITER.to_string(), notify::DEFAULT_NOTIFY_WEBHOOK_KVS.clone());
        webhook_section.insert(
            "primary".to_string(),
            KVS(vec![
                KV {
                    key: ENABLE_KEY.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::WEBHOOK_ENDPOINT.to_string(),
                    value: "https://example.com/hook".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::WEBHOOK_QUEUE_DIR.to_string(),
                    value: "/tmp/webhook-queue".to_string(),
                    hidden_if_empty: false,
                },
            ]),
        );
        cfg.0.insert(NOTIFY_WEBHOOK_SUB_SYS.to_string(), webhook_section);

        let mut mqtt_default = notify::DEFAULT_NOTIFY_MQTT_KVS.clone();
        mqtt_default.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        mqtt_default.insert(rustfs_config::MQTT_TOPIC.to_string(), "events".to_string());
        let mut mqtt_section = std::collections::HashMap::new();
        mqtt_section.insert(DEFAULT_DELIMITER.to_string(), mqtt_default);
        mqtt_section.insert(
            "analytics".to_string(),
            KVS(vec![
                KV {
                    key: ENABLE_KEY.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::MQTT_BROKER.to_string(),
                    value: "tcp://127.0.0.1:1883".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::MQTT_QUEUE_DIR.to_string(),
                    value: "".to_string(),
                    hidden_if_empty: false,
                },
            ]),
        );
        cfg.0.insert(NOTIFY_MQTT_SUB_SYS.to_string(), mqtt_section);

        let mut kafka_default = notify::DEFAULT_NOTIFY_KAFKA_KVS.clone();
        kafka_default.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        kafka_default.insert(rustfs_config::KAFKA_TOPIC.to_string(), "events-kafka".to_string());
        let mut kafka_section = std::collections::HashMap::new();
        kafka_section.insert(DEFAULT_DELIMITER.to_string(), kafka_default);
        kafka_section.insert(
            "streaming".to_string(),
            KVS(vec![
                KV {
                    key: ENABLE_KEY.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::KAFKA_BROKERS.to_string(),
                    value: "127.0.0.1:9092,127.0.0.1:9093".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::KAFKA_ACKS.to_string(),
                    value: "all".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::KAFKA_TLS_ENABLE.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
            ]),
        );
        cfg.0.insert(NOTIFY_KAFKA_SUB_SYS.to_string(), kafka_section);

        let mut amqp_section = std::collections::HashMap::new();
        amqp_section.insert(
            "primary".to_string(),
            KVS(vec![
                KV {
                    key: ENABLE_KEY.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_URL.to_string(),
                    value: "amqp://127.0.0.1:5672/%2f".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_EXCHANGE.to_string(),
                    value: "rustfs.events".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_ROUTING_KEY.to_string(),
                    value: "objects".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_MANDATORY.to_string(),
                    value: "false".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_PERSISTENT.to_string(),
                    value: "false".to_string(),
                    hidden_if_empty: false,
                },
            ]),
        );
        cfg.0.insert(NOTIFY_AMQP_SUB_SYS.to_string(), amqp_section);

        let out = encode_server_config_blob(&cfg, None).expect("encode should succeed");
        let v: Value = serde_json::from_slice(&out).expect("output should be json");
        let notify = v
            .get("notify")
            .and_then(Value::as_object)
            .expect("notify object should be present");
        let webhook = notify
            .get("webhook")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("primary"))
            .and_then(Value::as_object)
            .expect("webhook target should be encoded");
        assert_eq!(
            webhook.get(rustfs_config::WEBHOOK_ENDPOINT).and_then(Value::as_str),
            Some("https://example.com/hook")
        );
        assert_eq!(webhook.get(ENABLE_KEY).and_then(Value::as_bool), Some(true));

        let mqtt_default = notify
            .get("mqtt")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("default"))
            .and_then(Value::as_object)
            .expect("mqtt default should be encoded");
        assert_eq!(mqtt_default.get(ENABLE_KEY).and_then(Value::as_bool), Some(true));
        assert_eq!(mqtt_default.get(rustfs_config::MQTT_TOPIC).and_then(Value::as_str), Some("events"));

        let mqtt = notify
            .get("mqtt")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("analytics"))
            .and_then(Value::as_object)
            .expect("mqtt target should be encoded");
        assert_eq!(mqtt.get(rustfs_config::MQTT_BROKER).and_then(Value::as_str), Some("tcp://127.0.0.1:1883"));
        assert_eq!(mqtt.get(rustfs_config::MQTT_QUEUE_DIR).and_then(Value::as_str), Some(""));

        let kafka = notify
            .get("kafka")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("streaming"))
            .and_then(Value::as_object)
            .expect("kafka target should be encoded");
        assert_eq!(
            kafka.get(rustfs_config::KAFKA_BROKERS).and_then(Value::as_str),
            Some("127.0.0.1:9092,127.0.0.1:9093")
        );
        assert_eq!(kafka.get(rustfs_config::KAFKA_ACKS).and_then(Value::as_str), Some("all"));
        assert_eq!(kafka.get(rustfs_config::KAFKA_TLS_ENABLE).and_then(Value::as_bool), Some(true));

        let amqp = notify
            .get("amqp")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("primary"))
            .and_then(Value::as_object)
            .expect("amqp target should be encoded");
        assert_eq!(
            amqp.get(rustfs_config::AMQP_URL).and_then(Value::as_str),
            Some("amqp://127.0.0.1:5672/%2f")
        );
        assert_eq!(amqp.get(rustfs_config::AMQP_EXCHANGE).and_then(Value::as_str), Some("rustfs.events"));
        assert_eq!(amqp.get(rustfs_config::AMQP_ROUTING_KEY).and_then(Value::as_str), Some("objects"));
        assert!(!amqp.contains_key(rustfs_config::AMQP_MANDATORY));
        assert_eq!(amqp.get(rustfs_config::AMQP_PERSISTENT).and_then(Value::as_bool), Some(false));
    }

    #[test]
    fn test_encode_server_config_writes_audit_object_shape() {
        let mut cfg = Config::new();
        let mut webhook_section = std::collections::HashMap::new();
        webhook_section.insert(DEFAULT_DELIMITER.to_string(), audit::DEFAULT_AUDIT_WEBHOOK_KVS.clone());
        webhook_section.insert(
            "primary".to_string(),
            KVS(vec![
                KV {
                    key: ENABLE_KEY.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::WEBHOOK_ENDPOINT.to_string(),
                    value: "https://example.com/audit-hook".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::WEBHOOK_QUEUE_DIR.to_string(),
                    value: "/tmp/audit-queue".to_string(),
                    hidden_if_empty: false,
                },
            ]),
        );
        cfg.0.insert(AUDIT_WEBHOOK_SUB_SYS.to_string(), webhook_section);

        let mut amqp_section = std::collections::HashMap::new();
        amqp_section.insert(
            "primary".to_string(),
            KVS(vec![
                KV {
                    key: ENABLE_KEY.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_URL.to_string(),
                    value: "amqp://127.0.0.1:5672/%2f".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_EXCHANGE.to_string(),
                    value: "rustfs.audit".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_ROUTING_KEY.to_string(),
                    value: "audit".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_MANDATORY.to_string(),
                    value: "false".to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::AMQP_PERSISTENT.to_string(),
                    value: "false".to_string(),
                    hidden_if_empty: false,
                },
            ]),
        );
        cfg.0.insert(AUDIT_AMQP_SUB_SYS.to_string(), amqp_section);

        let mut mqtt_default = audit::DEFAULT_AUDIT_MQTT_KVS.clone();
        mqtt_default.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        mqtt_default.insert(rustfs_config::MQTT_TOPIC.to_string(), "audit-events".to_string());
        let mut mqtt_section = std::collections::HashMap::new();
        mqtt_section.insert(DEFAULT_DELIMITER.to_string(), mqtt_default);
        mqtt_section.insert(
            "analytics".to_string(),
            KVS(vec![
                KV {
                    key: ENABLE_KEY.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::MQTT_BROKER.to_string(),
                    value: "tcp://127.0.0.1:1883".to_string(),
                    hidden_if_empty: false,
                },
            ]),
        );
        cfg.0.insert(AUDIT_MQTT_SUB_SYS.to_string(), mqtt_section);

        let mut kafka_default = audit::DEFAULT_AUDIT_KAFKA_KVS.clone();
        kafka_default.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        kafka_default.insert(rustfs_config::KAFKA_TOPIC.to_string(), "audit-events-kafka".to_string());
        let mut kafka_section = std::collections::HashMap::new();
        kafka_section.insert(DEFAULT_DELIMITER.to_string(), kafka_default);
        kafka_section.insert(
            "auditlog".to_string(),
            KVS(vec![
                KV {
                    key: ENABLE_KEY.to_string(),
                    value: EnableState::On.to_string(),
                    hidden_if_empty: false,
                },
                KV {
                    key: rustfs_config::KAFKA_BROKERS.to_string(),
                    value: "127.0.0.1:9092".to_string(),
                    hidden_if_empty: false,
                },
            ]),
        );
        cfg.0.insert(AUDIT_KAFKA_SUB_SYS.to_string(), kafka_section);

        let out = encode_server_config_blob(&cfg, None).expect("encode should succeed");
        let v: Value = serde_json::from_slice(&out).expect("output should be json");
        let logger = v
            .get("logger")
            .and_then(Value::as_object)
            .expect("logger object should be present");
        let webhook = logger
            .get("webhook")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("primary"))
            .and_then(Value::as_object)
            .expect("audit webhook target should be encoded");
        assert_eq!(
            webhook.get(rustfs_config::WEBHOOK_ENDPOINT).and_then(Value::as_str),
            Some("https://example.com/audit-hook")
        );
        assert_eq!(webhook.get(ENABLE_KEY).and_then(Value::as_bool), Some(true));

        let amqp = logger
            .get("amqp")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("primary"))
            .and_then(Value::as_object)
            .expect("audit amqp target should be encoded");
        assert_eq!(
            amqp.get(rustfs_config::AMQP_URL).and_then(Value::as_str),
            Some("amqp://127.0.0.1:5672/%2f")
        );
        assert_eq!(amqp.get(rustfs_config::AMQP_EXCHANGE).and_then(Value::as_str), Some("rustfs.audit"));
        assert_eq!(amqp.get(rustfs_config::AMQP_ROUTING_KEY).and_then(Value::as_str), Some("audit"));
        assert!(!amqp.contains_key(rustfs_config::AMQP_MANDATORY));
        assert_eq!(amqp.get(rustfs_config::AMQP_PERSISTENT).and_then(Value::as_bool), Some(false));

        let mqtt_default = logger
            .get("mqtt")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("default"))
            .and_then(Value::as_object)
            .expect("audit mqtt default should be encoded");
        assert_eq!(mqtt_default.get(ENABLE_KEY).and_then(Value::as_bool), Some(true));
        assert_eq!(mqtt_default.get(rustfs_config::MQTT_TOPIC).and_then(Value::as_str), Some("audit-events"));

        let kafka = logger
            .get("kafka")
            .and_then(Value::as_object)
            .and_then(|targets| targets.get("auditlog"))
            .and_then(Value::as_object)
            .expect("audit kafka target should be encoded");
        assert_eq!(kafka.get(rustfs_config::KAFKA_BROKERS).and_then(Value::as_str), Some("127.0.0.1:9092"));
    }

    #[test]
    fn test_is_standard_object_server_config_detection() {
        let external = br#"{"version":"33","storageclass":{"standard":"EC:2","rrs":"EC:1"}}"#;
        assert!(is_standard_object_server_config(external));

        let legacy = br#"{"storage_class":{"_":[{"key":"standard","value":"EC:2"}]}}"#;
        assert!(!is_standard_object_server_config(legacy));
    }

    #[test]
    fn test_configs_semantically_equal_for_equivalent_shapes() {
        let external = br#"{"version":"33","storageclass":{"standard":"EC:2","rrs":"EC:1","optimize":"availability"}}"#;
        let legacy = br#"{"storage_class":{"_":[{"key":"standard","value":"EC:2"},{"key":"rrs","value":"EC:1"},{"key":"optimize","value":"availability"}]}}"#;
        let lhs = decode_server_config_blob(external).expect("decode external");
        let rhs = decode_server_config_blob(legacy).expect("decode legacy");
        assert!(configs_semantically_equal(&lhs, &rhs));
    }

    #[test]
    fn test_configs_semantically_equal_accounts_for_openid() {
        let external = br#"{
          "version":"33",
          "storageclass":{"standard":"EC:2","rrs":"EC:1","optimize":"availability"},
          "openid":{
            "default":{
              "enable":true,
              "config_url":"https://example.com/.well-known/openid-configuration",
              "client_id":"console",
              "scopes":["openid","profile","email"],
              "redirect_uri_dynamic":true
            }
          }
        }"#;
        let legacy = br#"{
          "storage_class":{"_":[
            {"key":"standard","value":"EC:2"},
            {"key":"rrs","value":"EC:1"},
            {"key":"optimize","value":"availability"}
          ]},
          "identity_openid":{"_":[
            {"key":"enable","value":"on"},
            {"key":"config_url","value":"https://example.com/.well-known/openid-configuration"},
            {"key":"client_id","value":"console"},
            {"key":"scopes","value":"openid,profile,email"},
            {"key":"redirect_uri_dynamic","value":"on"}
          ]}
        }"#;

        let lhs = decode_server_config_blob(external).expect("decode external");
        let rhs = decode_server_config_blob(legacy).expect("decode legacy");
        assert!(configs_semantically_equal(&lhs, &rhs));
    }

    #[test]
    fn test_configs_semantically_equal_accounts_for_notify() {
        let external = br#"{
          "version":"33",
          "storageclass":{"standard":"EC:2","rrs":"EC:1","optimize":"availability"},
          "notify":{
            "webhook":{
              "primary":{
                "enable":true,
                "endpoint":"https://example.com/hook"
              }
            }
          }
        }"#;
        let legacy = br#"{
          "storage_class":{"_":[
            {"key":"standard","value":"EC:2"},
            {"key":"rrs","value":"EC:1"},
            {"key":"optimize","value":"availability"}
          ]},
          "notify_webhook":{
            "_":[
              {"key":"enable","value":"off"},
              {"key":"endpoint","value":""},
              {"key":"queue_limit","value":"100000"},
              {"key":"queue_dir","value":"/opt/rustfs/events"},
              {"key":"client_cert","value":""},
              {"key":"client_key","value":""},
              {"key":"comment","value":""},
              {"key":"client_ca","value":""},
              {"key":"skip_tls_verify","value":"off"}
            ],
            "primary":[
              {"key":"enable","value":"on"},
              {"key":"endpoint","value":"https://example.com/hook"}
            ]
          }
        }"#;

        let lhs = decode_server_config_blob(external).expect("decode external");
        let rhs = decode_server_config_blob(legacy).expect("decode legacy");
        assert!(configs_semantically_equal(&lhs, &rhs));
    }

    #[test]
    fn test_configs_semantically_equal_detects_notify_changes() {
        let lhs = decode_server_config_blob(
            br#"{"version":"33","storageclass":{"standard":"EC:2","rrs":"EC:1"},"notify":{"webhook":{"primary":{"enable":true,"endpoint":"https://example.com/a"}}}}"#,
        )
        .expect("decode lhs");
        let rhs = decode_server_config_blob(
            br#"{"version":"33","storageclass":{"standard":"EC:2","rrs":"EC:1"},"notify":{"webhook":{"primary":{"enable":true,"endpoint":"https://example.com/b"}}}}"#,
        )
        .expect("decode rhs");

        assert!(!configs_semantically_equal(&lhs, &rhs));
    }

    #[test]
    fn test_configs_semantically_equal_accounts_for_audit() {
        let external = br#"{
          "version":"33",
          "storageclass":{"standard":"EC:2","rrs":"EC:1","optimize":"availability"},
          "logger":{
            "webhook":{
              "primary":{
                "enable":true,
                "endpoint":"https://example.com/audit-hook"
              }
            }
          }
        }"#;
        let legacy = br#"{
          "storage_class":{"_":[
            {"key":"standard","value":"EC:2"},
            {"key":"rrs","value":"EC:1"},
            {"key":"optimize","value":"availability"}
          ]},
          "audit_webhook":{
            "_":[
              {"key":"enable","value":"off"},
              {"key":"endpoint","value":""},
              {"key":"auth_token","value":""},
              {"key":"client_cert","value":""},
              {"key":"client_key","value":""},
              {"key":"client_ca","value":""},
              {"key":"skip_tls_verify","value":"off"},
              {"key":"batch_size","value":"1"},
              {"key":"queue_limit","value":"100000"},
              {"key":"queue_dir","value":"/opt/rustfs/events"},
              {"key":"max_retry","value":"0"},
              {"key":"retry_interval","value":"3s"},
              {"key":"http_timeout","value":"5s"},
              {"key":"comment","value":""}
            ],
            "primary":[
              {"key":"enable","value":"on"},
              {"key":"endpoint","value":"https://example.com/audit-hook"}
            ]
          }
        }"#;

        let lhs = decode_server_config_blob(external).expect("decode external");
        let rhs = decode_server_config_blob(legacy).expect("decode legacy");
        assert!(configs_semantically_equal(&lhs, &rhs));
    }

    #[tokio::test(flavor = "multi_thread")]
    #[serial]
    async fn test_read_config_with_metadata_succeeds_with_one_healthy_locker_in_two_node_dist_setup() {
        let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;

        let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
        let healthy_client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager));
        let failing_client: Arc<dyn LockClient> = Arc::new(FailingClient);
        let storage = Arc::new(LockingConfigStorage::new(vec![healthy_client, failing_client], br#"{"ok":true}"#.to_vec()).await);

        let (data, object_info) = read_config_with_metadata(storage, "config/test.json", &ObjectOptions::default())
            .await
            .expect("config read should succeed with one healthy locker");

        assert_eq!(data, br#"{"ok":true}"#.to_vec());
        assert_eq!(object_info.bucket, crate::disk::RUSTFS_META_BUCKET);
        assert_eq!(object_info.name, "config/test.json");
    }

    #[test]
    fn test_encode_decode_roundtrip_preserves_storage_class() {
        use crate::config::STORAGE_CLASS_SUB_SYS;

        // Create a config with custom storage class values
        let mut cfg = Config::new();
        let kvs = storage_class_kvs_mut(&mut cfg);
        kvs.insert("standard".to_string(), "EC:4".to_string());
        kvs.insert("rrs".to_string(), "EC:2".to_string());
        kvs.insert("optimize".to_string(), "availability".to_string());

        // Encode to external format (what save_server_config produces)
        let encoded = encode_server_config_blob(&cfg, None).expect("encode should succeed");

        // Verify the encoded data uses "storageclass" (no underscore)
        let v: serde_json::Value = serde_json::from_slice(&encoded).expect("should be valid json");
        assert!(v.get("storageclass").is_some(), "encoded should have 'storageclass' key");
        assert!(v.get("storage_class").is_none(), "encoded should NOT have 'storage_class' key");

        // Decode back (what load_server_config_from_store produces)
        let decoded = decode_server_config_blob(&encoded).expect("decode should succeed");

        // Verify the decoded config has "storage_class" (with underscore) subsystem
        let kvs = decoded
            .get_value(STORAGE_CLASS_SUB_SYS, rustfs_config::DEFAULT_DELIMITER)
            .expect("decoded config should have storage_class subsystem");
        assert_eq!(kvs.get("standard"), "EC:4", "standard should be EC:4");
        assert_eq!(kvs.get("rrs"), "EC:2", "rrs should be EC:2");
        assert_eq!(kvs.get("optimize"), "availability", "optimize should be availability");
    }

    #[test]
    fn test_set_then_load_preserves_storage_class_values() {
        use crate::config::STORAGE_CLASS_SUB_SYS;

        // Step 1: Start with a fresh config (simulates initial server state)
        let mut cfg = Config::new();

        // Step 2: Apply set directives (simulates "mc admin config set storage_class standard=EC:4 rrs=EC:2")
        let kvs = cfg
            .0
            .entry(STORAGE_CLASS_SUB_SYS.to_string())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_string())
            .or_default();
        kvs.insert("standard".to_string(), "EC:4".to_string());
        kvs.insert("rrs".to_string(), "EC:2".to_string());
        cfg.set_defaults();

        // Step 3: Save (encode to external format)
        let encoded = encode_server_config_blob(&cfg, None).expect("encode should succeed");

        // Step 4: Load (decode from external format)
        let loaded = decode_server_config_blob(&encoded).expect("decode should succeed");

        // Step 5: Verify the values are preserved
        let loaded_kvs = loaded
            .get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER)
            .expect("should have storage_class");
        assert_eq!(loaded_kvs.get("standard"), "EC:4");
        assert_eq!(loaded_kvs.get("rrs"), "EC:2");

        // Step 6: Verify the subsystem is accessible by name (what render_selected_config does)
        let targets = loaded
            .0
            .get(STORAGE_CLASS_SUB_SYS)
            .expect("storage_class subsystem should exist");
        let target_kvs = targets.get(DEFAULT_DELIMITER).expect("default target should exist");
        assert_eq!(target_kvs.get("standard"), "EC:4");
        assert_eq!(target_kvs.get("rrs"), "EC:2");
    }

    #[test]
    fn test_config_unmarshal_fails_on_external_format() {
        // This verifies that the external "storageclass" format cannot be
        // mistakenly parsed by Config::unmarshal (which expects internal format).
        // If unmarshal succeeds, the config would have "storageclass" instead of
        // "storage_class", causing render_selected_config to fail.
        let external_json = r#"{"version":"33","storageclass":{"standard":"EC:4","rrs":"EC:2"}}"#;
        let result = Config::unmarshal(external_json.as_bytes());
        assert!(result.is_err(), "Config::unmarshal should fail on external format, but got: {:?}", result);
    }

    // ── Corrupted server config recovery (issue #4156) ─────────────────

    use super::{
        ENV_CONFIG_RECOVER_ON_CORRUPTION, STORAGE_CLASS_SUB_SYS, ServerConfigCorruptError, config_read_failure_is_retryable,
        decode_persisted_server_config, fallback_server_config_after_corruption, is_server_config_corrupt_error,
        read_config_without_migrate_with_recovery, replace_server_config_decrypt_fn_for_test,
    };
    use rustfs_heal_contracts::heal_channel::HealOpts;
    use std::sync::Mutex;

    /// Bytes mirroring issue #4156: a bitrot-corrupted `config.json` whose
    /// shards decoded into garbage that is valid neither as the internal nor
    /// the external config shape.
    fn corrupt_config_blob() -> Vec<u8> {
        let mut blob = br#"{"version":"33","credential""#.to_vec();
        blob.extend_from_slice(&[0u8, 0xFF, 0x13, 0x37]);
        blob
    }

    fn corrupt_config_error() -> Error {
        decode_persisted_server_config(&corrupt_config_blob()).expect_err("corrupt blob must not decode")
    }

    #[test]
    fn test_decode_persisted_server_config_marks_corruption() {
        let err = corrupt_config_error();
        assert!(is_server_config_corrupt_error(&err), "decode failures must be marked corrupt: {err:?}");
        assert!(!config_read_failure_is_retryable(&err), "corruption is deterministic, not retryable");
    }

    #[test]
    fn test_is_server_config_corrupt_error_ignores_other_errors() {
        assert!(!is_server_config_corrupt_error(&Error::other("boom")));
        assert!(!is_server_config_corrupt_error(&Error::ErasureReadQuorum));
        assert!(!is_server_config_corrupt_error(&Error::ConfigNotFound));
        assert!(is_server_config_corrupt_error(&Error::other(ServerConfigCorruptError("bad".to_string()))));
    }

    #[test]
    fn test_fallback_returns_default_config_when_recovery_enabled() {
        let cfg = fallback_server_config_after_corruption(corrupt_config_error(), "config/config.json", true)
            .expect("recovery enabled must fall back to the default config");
        let snapshot = default_kvs_snapshot();
        assert!(
            configs_semantically_equal(
                &filled_with_default_kvs(cfg, snapshot),
                &filled_with_default_kvs(Config(std::collections::HashMap::new()), snapshot)
            ),
            "fallback config should be the default server config"
        );
    }

    #[test]
    fn test_fallback_propagates_error_when_recovery_disabled() {
        let err = fallback_server_config_after_corruption(corrupt_config_error(), "config/config.json", false)
            .expect_err("recovery disabled must propagate the corruption error");
        assert!(is_server_config_corrupt_error(&err));
    }

    #[test]
    fn test_fallback_propagates_retryable_availability_errors() {
        for err in [Error::ErasureReadQuorum, Error::FaultyDisk, Error::DiskNotFound] {
            let out = fallback_server_config_after_corruption(err, "config/config.json", true)
                .expect_err("availability errors must stay retryable, not masked by defaults");
            assert!(config_read_failure_is_retryable(&out));
        }
    }

    /// What reads of the config object currently return.
    enum RecoveryReadState {
        Missing,
        Blob(Vec<u8>),
        QuorumError,
    }

    /// Minimal storage stub for the startup recovery path: serves the config
    /// object from memory and lets `heal_object` swap in repaired bytes.
    struct RecoveryMockStore {
        state: Mutex<RecoveryReadState>,
        heal_replacement: Option<Vec<u8>>,
        heal_calls: AtomicUsize,
        write_calls: AtomicUsize,
        last_get_no_lock: AtomicBool,
        last_get_suppress_read_repair: AtomicBool,
        last_put_no_lock: AtomicBool,
        last_put_preconditions: Mutex<Option<HTTPPreconditions>>,
        revision: AtomicUsize,
        drive_counts: Vec<usize>,
        lock_manager: Arc<rustfs_lock::GlobalLockManager>,
        lock_resources: Mutex<Vec<String>>,
    }

    impl RecoveryMockStore {
        fn new(state: RecoveryReadState, heal_replacement: Option<Vec<u8>>) -> Self {
            Self {
                state: Mutex::new(state),
                heal_replacement,
                heal_calls: AtomicUsize::new(0),
                write_calls: AtomicUsize::new(0),
                last_get_no_lock: AtomicBool::new(false),
                last_get_suppress_read_repair: AtomicBool::new(false),
                last_put_no_lock: AtomicBool::new(false),
                last_put_preconditions: Mutex::new(None),
                revision: AtomicUsize::new(1),
                drive_counts: vec![2],
                lock_manager: Arc::new(rustfs_lock::GlobalLockManager::new()),
                lock_resources: Mutex::new(Vec::new()),
            }
        }

        fn with_drive_counts(mut self, drive_counts: Vec<usize>) -> Self {
            self.drive_counts = drive_counts;
            self
        }
    }

    struct ServerConfigDecryptHookGuard {
        previous: Option<crate::bucket::migration::LegacyBlobDecryptFn>,
    }

    impl ServerConfigDecryptHookGuard {
        fn replace(decrypt_fn: crate::bucket::migration::LegacyBlobDecryptFn) -> Self {
            Self {
                previous: replace_server_config_decrypt_fn_for_test(Some(decrypt_fn)),
            }
        }
    }

    impl Drop for ServerConfigDecryptHookGuard {
        fn drop(&mut self) {
            replace_server_config_decrypt_fn_for_test(self.previous.take());
        }
    }

    impl Debug for RecoveryMockStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("RecoveryMockStore").finish()
        }
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::object::ObjectIO for RecoveryMockStore {
        type Error = Error;
        type RangeSpec = HTTPRangeSpec;
        type HeaderMap = HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            _bucket: &str,
            _object: &str,
            _range: Option<HTTPRangeSpec>,
            _h: HeaderMap,
            opts: &ObjectOptions,
        ) -> Result<GetObjectReader> {
            self.last_get_no_lock.store(opts.no_lock, Ordering::SeqCst);
            self.last_get_suppress_read_repair
                .store(opts.suppress_read_repair, Ordering::SeqCst);
            let data = match &*self.state.lock().expect("state lock poisoned") {
                RecoveryReadState::Missing => return Err(Error::ConfigNotFound),
                RecoveryReadState::Blob(data) => data.clone(),
                RecoveryReadState::QuorumError => return Err(Error::ErasureReadQuorum),
            };
            let object_info = ObjectInfo {
                size: data.len() as i64,
                actual_size: data.len() as i64,
                etag: Some(format!("config-{}", self.revision.load(Ordering::SeqCst))),
                data_dir: Some(uuid::Uuid::from_u128(
                    u128::try_from(self.revision.load(Ordering::SeqCst)).expect("test revision should fit in u128"),
                )),
                ..Default::default()
            };
            Ok(GetObjectReader {
                stream: Box::new(Cursor::new(data)),
                object_info,
                buffered_body: None,
                body_source: Default::default(),
            })
        }

        async fn put_object(
            &self,
            _bucket: &str,
            _object: &str,
            data: &mut PutObjReader,
            opts: &ObjectOptions,
        ) -> Result<ObjectInfo> {
            let current_etag = format!("config-{}", self.revision.load(Ordering::SeqCst));
            let object_exists = matches!(&*self.state.lock().expect("state lock poisoned"), RecoveryReadState::Blob(_));
            if let Some(preconditions) = &opts.http_preconditions
                && (preconditions
                    .if_match_value()
                    .is_some_and(|etag| !object_exists || etag != current_etag)
                    || (object_exists && preconditions.if_none_match_value() == Some("*")))
            {
                return Err(Error::PreconditionFailed);
            }
            let mut body = Vec::new();
            data.stream.read_to_end(&mut body).await?;
            self.last_put_no_lock.store(opts.no_lock, Ordering::SeqCst);
            *self.last_put_preconditions.lock().expect("preconditions lock poisoned") = opts.http_preconditions.clone();
            self.write_calls.fetch_add(1, Ordering::SeqCst);
            *self.state.lock().expect("state lock poisoned") = RecoveryReadState::Blob(body.clone());
            let revision = self.revision.fetch_add(1, Ordering::SeqCst) + 1;
            Ok(ObjectInfo {
                size: i64::try_from(body.len()).expect("test config should fit in i64"),
                actual_size: i64::try_from(body.len()).expect("test config should fit in i64"),
                etag: Some(format!("config-{revision}")),
                data_dir: Some(uuid::Uuid::from_u128(u128::try_from(revision).expect("test revision should fit in u128"))),
                ..Default::default()
            })
        }
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::namespace::NamespaceLocking for RecoveryMockStore {
        type Error = Error;
        type NamespaceLock = rustfs_lock::NamespaceLockWrapper;

        async fn new_ns_lock(&self, bucket: &str, object: &str) -> Result<Self::NamespaceLock> {
            self.lock_resources
                .lock()
                .expect("lock resources mutex poisoned")
                .push(object.to_string());
            Ok(rustfs_lock::NamespaceLockWrapper::new(
                rustfs_lock::NamespaceLock::with_local_manager(
                    "server-config-recovery-mock".to_string(),
                    Arc::clone(&self.lock_manager),
                ),
                rustfs_lock::ObjectKey::new(bucket, object),
                "server-config-recovery-mock".to_string(),
            ))
        }
    }

    #[tokio::test]
    async fn save_server_config_persists_scanner_only_changes() {
        let baseline = encode_server_config_blob(&Config::new(), None).expect("baseline config should encode");
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(baseline), None));
        let cfg = config_with_scanner_cycle("61");

        save_server_config(store.clone(), &cfg)
            .await
            .expect("scanner-only config change should be persisted");

        assert_eq!(store.write_calls.load(Ordering::SeqCst), 1);
        assert!(!store.last_put_no_lock.load(Ordering::SeqCst));
        let preconditions = store
            .last_put_preconditions
            .lock()
            .expect("preconditions lock poisoned")
            .clone()
            .expect("existing config update must be conditional");
        assert_eq!(preconditions.if_match_value(), Some("config-1"));
        assert_eq!(preconditions.if_none_match_value(), None);
        assert_eq!(
            store.lock_resources.lock().expect("lock resources mutex poisoned").as_slice(),
            &[server_config_transaction_lock_path()]
        );
        let decoded = read_config_without_migrate(store)
            .await
            .expect("persisted scanner config should reload");
        assert_eq!(
            decoded
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("persisted config should contain scanner settings")
                .get(SCANNER_CYCLE),
            "61"
        );
    }

    #[tokio::test]
    async fn alias_snapshot_reset_is_conditional_and_second_save_does_not_write() {
        let seed =
            br#"{"version":"33","scanner":{"default":{"cycle":"61","future":"preferred"},"_":{"cycle":"59","future":"shadow"}}}"#
                .to_vec();
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(seed), None));
        let snapshot = read_server_config_snapshot(store.clone()).await.expect("read alias snapshot");
        let mut reset = snapshot.config.clone();
        reset.0.remove(SCANNER_SUB_SYS);
        assert!(
            save_server_config_snapshot(store.clone(), &reset, &snapshot)
                .await
                .expect("save reset")
        );
        assert_eq!(
            store
                .last_put_preconditions
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .if_match_value(),
            Some("config-1")
        );
        drop(snapshot);
        let snapshot = read_server_config_snapshot(store.clone())
            .await
            .expect("reload reset snapshot");
        assert!(build_scalar_config_object(&snapshot.config, super::scanner_config_descriptor()).is_empty());
        assert!(
            !save_server_config_snapshot(store.clone(), &snapshot.config, &snapshot)
                .await
                .expect("save unchanged aliases")
        );
        assert_eq!(store.write_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn server_config_snapshot_save_returns_committed_generation() {
        let baseline = encode_server_config_blob(&Config::new(), None).expect("baseline config should encode");
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(baseline), None));
        let snapshot = read_server_config_snapshot(store.clone())
            .await
            .expect("server config snapshot");

        let result = save_server_config_snapshot_with_generation(store, &config_with_scanner_cycle("61"), &snapshot)
            .await
            .expect("conditional config save");

        assert!(result.persisted());
        assert_eq!(result.generation(), Some(uuid::Uuid::from_u128(2)));
    }

    #[tokio::test]
    async fn console_storage_units_patch_preserves_aliases_unknown_sections_and_conditional_generation() {
        use serde_json::json;
        let original = json!({
            "version":"33",
            "scanner":{"default":{"cycle":"61","extra":"preferred"},"_":{"cycle":"59","extra":"alternate"}},
            "storage_class":{"standard":"EC:4", "rrs":"EC:2"},
            "unknown":{"opaque":[1,true,null]},
            "console_storage_units":{"mode":"binary","extension":true}
        });
        let seed = serde_json::to_vec(&original).expect("encode seed");
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(seed), None));
        let snapshot = read_server_config_snapshot(store.clone()).await.expect("read settings");
        let prepared = snapshot.prepare_storage_unit_mode("decimal").expect("prepare narrow patch");
        let saved = prepared.save(store.clone()).await.expect("commit narrow patch");
        assert!(saved.persisted());
        assert_eq!(saved.generation(), Some(uuid::Uuid::from_u128(2)));
        assert_eq!(
            store
                .last_put_preconditions
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .if_match_value(),
            Some("config-1")
        );
        let mut expected = original;
        expected["console_storage_units"]["mode"] = json!("decimal");
        {
            let state = store.state.lock().expect("read storage");
            let RecoveryReadState::Blob(bytes) = &*state else { panic!("expected persisted config") };
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(bytes).expect("decode saved document"),
                expected
            );
        }
        let stale = snapshot.prepare_storage_unit_mode("decimal").expect("prepare stale patch");
        assert!(matches!(stale.save(store.clone()).await, Err(Error::PreconditionFailed)));
        assert_eq!(store.write_calls.load(Ordering::SeqCst), 1);
        drop(snapshot);
        let observed = read_server_config_snapshot(store).await.expect("read committed generation");
        assert_eq!(observed.generation(), saved.generation());
    }

    #[tokio::test]
    async fn console_storage_units_patch_initializes_conditionally_and_keeps_legacy_kvs() {
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Missing, None));
        let snapshot = read_server_config_snapshot(store.clone()).await.expect("read absence");
        assert!(!snapshot.object_exists());
        snapshot
            .prepare_storage_unit_mode("decimal")
            .expect("valid setting")
            .save(store.clone())
            .await
            .expect("first save");
        assert_eq!(
            store
                .last_put_preconditions
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .if_none_match_value(),
            Some("*")
        );
        let stale = snapshot.prepare_storage_unit_mode("binary").expect("stale copy");
        assert!(matches!(stale.save(store.clone()).await, Err(Error::PreconditionFailed)));
        drop(snapshot);
        let reloaded = read_server_config_snapshot(store).await.expect("reload setting");
        assert_eq!(
            reloaded
                .config
                .get_value(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS, DEFAULT_DELIMITER)
                .expect("storage units")
                .get(rustfs_config::CONSOLE_STORAGE_UNITS_MODE),
            "decimal"
        );

        let input = br#"{"scanner":{"_":[{"key":"cycle","value":"61"}]},"console_storage_units":{"_":[{"key":"mode","value":"binary","future":true}]}}"#;
        let patched = super::patch_storage_unit_mode(Some(input), "decimal").expect("preserve legacy layout");
        let mut expected: serde_json::Value = serde_json::from_slice(input).expect("decode KVS");
        expected["console_storage_units"]["_"][0]["value"] = serde_json::json!("decimal");
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&patched).expect("decode patched KVS"),
            expected
        );
        let config = Config::unmarshal(&patched).expect("old KVS reader");
        assert_eq!(
            config
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("scanner")
                .get(SCANNER_CYCLE),
            "61"
        );
        let duplicate = br#"{"console_storage_units":{"_":[{"key":"mode","value":"binary"},{"key":"mode","value":"decimal"}]}}"#;
        assert!(super::patch_storage_unit_mode(Some(duplicate), "decimal").is_err());
        assert!(super::patch_storage_unit_mode(None, "bogus").is_err());
    }

    #[tokio::test]
    #[serial]
    async fn console_storage_units_patch_never_downgrades_an_encrypted_config() {
        let store = Arc::new(RecoveryMockStore::new(
            RecoveryReadState::Blob(encrypted_current_server_config_blob()),
            None,
        ));
        let decrypt_fn: crate::bucket::migration::LegacyBlobDecryptFn =
            Arc::new(|data: &[u8]| rustfs_crypto::decrypt_data(b"root-secret-key", data).ok());
        let _hook = ServerConfigDecryptHookGuard::replace(decrypt_fn);
        let snapshot = read_server_config_snapshot(store.clone())
            .await
            .expect("read encrypted configuration");
        assert!(snapshot.prepare_storage_unit_mode("decimal").is_err());
        assert_eq!(store.write_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn console_storage_units_snapshot_persists_and_preserves_other_settings() {
        let baseline =
            encode_server_config_blob(&config_with_scanner_cycle("61"), None).expect("baseline scanner config should encode");
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(baseline), None));
        let snapshot = read_server_config_snapshot(store.clone())
            .await
            .expect("read shared config snapshot");
        let mut updated = snapshot.config.clone();
        updated
            .0
            .entry(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS.to_owned())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_owned())
            .or_default()
            .insert(rustfs_config::CONSOLE_STORAGE_UNITS_MODE.to_owned(), "decimal".to_owned());
        assert!(
            save_server_config_snapshot(store.clone(), &updated, &snapshot)
                .await
                .expect("save unit preference")
        );
        drop(snapshot);

        let reloaded = read_server_config_snapshot(store.clone())
            .await
            .expect("reload shared preference from object store");
        assert_eq!(
            reloaded
                .config
                .get_value(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS, DEFAULT_DELIMITER)
                .expect("persisted preference target")
                .get(rustfs_config::CONSOLE_STORAGE_UNITS_MODE),
            "decimal"
        );
        assert_eq!(
            reloaded
                .config
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("scanner config preserved")
                .get(SCANNER_CYCLE),
            "61"
        );
        let read = super::read_optional_server_config_with_generation(store.clone())
            .await
            .expect("read without acquiring the transaction lock")
            .expect("saved config exists");
        assert_eq!(read.generation, reloaded.generation());
        assert!(read.generation.is_some());
        assert_eq!(
            read.config
                .get_value(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS, DEFAULT_DELIMITER)
                .expect("preference")
                .get(rustfs_config::CONSOLE_STORAGE_UNITS_MODE),
            "decimal"
        );
        assert!(
            !save_server_config_snapshot(store, &reloaded.config, &reloaded)
                .await
                .expect("unchanged preference is not rewritten")
        );
    }

    #[tokio::test]
    async fn console_storage_units_config_reads_propagate_quorum_failure() {
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::QuorumError, None));
        let read = read_optional_server_config(store.clone())
            .await
            .expect_err("an unreadable config must not be treated as absent on GET");
        assert_eq!(read, Error::ErasureReadQuorum);
        let snapshot = read_server_config_snapshot(store.clone())
            .await
            .expect_err("an unreadable config must not seed an empty PUT transaction");
        assert_eq!(snapshot, Error::ErasureReadQuorum);
        assert_eq!(store.write_calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn console_storage_units_codec_isolates_malformed_section_from_other_config() {
        for invalid in [
            r#"{"version":"33","console_storage_units":{"mode":"bogus"}}"#,
            r#"{"version":"33","console_storage_units":{"mode":1}}"#,
            r#"{"version":"33","console_storage_units":null}"#,
            r#"{"version":"33","console_storage_units":{}}"#,
        ] {
            let mut config =
                decode_server_config_blob(invalid.as_bytes()).expect("presentation corruption must not break server config");
            let mode = config
                .get_value(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS, DEFAULT_DELIMITER)
                .expect("malformed section must be marked present")
                .get(rustfs_config::CONSOLE_STORAGE_UNITS_MODE);
            assert_ne!(mode, "binary");
            assert_ne!(mode, "decimal");
            config
                .0
                .entry(SCANNER_SUB_SYS.to_owned())
                .or_default()
                .entry(DEFAULT_DELIMITER.to_owned())
                .or_default()
                .insert(SCANNER_CYCLE.to_owned(), "61".to_owned());
            let encoded =
                encode_server_config_blob(&config, Some(invalid.as_bytes())).expect("unrelated scanner update must not fail");
            let original: serde_json::Value = serde_json::from_str(invalid).expect("original JSON");
            let rewritten: serde_json::Value = serde_json::from_slice(&encoded).expect("rewritten JSON");
            assert_eq!(rewritten["console_storage_units"], original["console_storage_units"]);
            assert_eq!(
                decode_server_config_blob(&encoded)
                    .expect("rewritten server config")
                    .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                    .expect("scanner target")
                    .get(SCANNER_CYCLE),
                "61"
            );
        }
    }

    #[tokio::test]
    async fn optional_server_config_read_does_not_lock_or_initialize_and_rejects_empty_object() {
        let missing = Arc::new(RecoveryMockStore::new(RecoveryReadState::Missing, None));
        let transaction = read_server_config_snapshot(missing.clone()).await.expect("missing snapshot");
        let absent = tokio::time::timeout(std::time::Duration::from_secs(1), read_optional_server_config(missing.clone()))
            .await
            .expect("ordinary read must not wait for transaction")
            .expect("missing config is not a storage failure");
        assert!(absent.is_none());
        assert_eq!(missing.write_calls.load(Ordering::SeqCst), 0);
        drop(transaction);

        let empty = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(Vec::new()), None));
        assert!(
            read_optional_server_config(empty).await.is_err(),
            "existing empty object is corrupt, not absent"
        );
    }

    #[test]
    fn valid_update_repairs_malformed_presentation_seed() {
        let raw = br#"{"version":"33","console_storage_units":null}"#;
        let mut config = decode_server_config_blob(raw).expect("other server settings still decode");
        config
            .0
            .entry(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS.to_owned())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_owned())
            .or_default()
            .insert(rustfs_config::CONSOLE_STORAGE_UNITS_MODE.to_owned(), "decimal".to_owned());
        let encoded = encode_server_config_blob(&config, Some(raw)).expect("valid update repairs section");
        let value: serde_json::Value = serde_json::from_slice(&encoded).expect("repaired JSON");
        assert_eq!(value["console_storage_units"]["mode"], "decimal");
        assert_eq!(
            decode_server_config_blob(&encoded)
                .expect("repaired server config decodes")
                .get_value(rustfs_config::CONSOLE_STORAGE_UNITS_SUB_SYS, DEFAULT_DELIMITER)
                .expect("repaired target")
                .get(rustfs_config::CONSOLE_STORAGE_UNITS_MODE),
            "decimal"
        );
    }

    #[tokio::test]
    async fn missing_server_config_is_created_with_if_none_match() {
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Missing, None));
        let cfg = config_with_scanner_cycle("61");

        save_server_config(store.clone(), &cfg)
            .await
            .expect("missing config should be created conditionally");

        assert_eq!(store.write_calls.load(Ordering::SeqCst), 1);
        assert!(!store.last_put_no_lock.load(Ordering::SeqCst));
        let preconditions = store
            .last_put_preconditions
            .lock()
            .expect("preconditions lock poisoned")
            .clone()
            .expect("missing config create must be conditional");
        assert_eq!(preconditions.if_match_value(), None);
        assert_eq!(preconditions.if_none_match_value(), Some("*"));
        let persisted = read_config_without_migrate(store)
            .await
            .expect("created config should reload");
        assert_eq!(
            persisted
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("persisted scanner config")
                .get(SCANNER_CYCLE),
            "61"
        );
    }

    #[tokio::test]
    async fn missing_config_initialization_recheck_preserves_concurrent_config() {
        let existing = config_with_scanner_cycle("73");
        let baseline = encode_server_config_blob(&existing, None).expect("existing config should encode");
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(baseline), None));

        let observed = new_and_save_server_config(store.clone())
            .await
            .expect("initialization recheck should return the config created by another writer");

        assert_eq!(store.write_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            observed
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("concurrent scanner config")
                .get(SCANNER_CYCLE),
            "73"
        );
    }

    #[tokio::test]
    async fn stale_server_config_snapshot_cannot_overwrite_newer_update() {
        let baseline = encode_server_config_blob(&Config::new(), None).expect("baseline config should encode");
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(baseline), None));
        let stale = read_server_config_snapshot(store.clone())
            .await
            .expect("stale config snapshot");

        let newer = encode_server_config_blob(&config_with_scanner_cycle("61"), None).expect("newer config should encode");
        *store.state.lock().expect("state lock") = RecoveryReadState::Blob(newer);
        store.revision.fetch_add(1, Ordering::SeqCst);
        let err = save_server_config_snapshot(store.clone(), &config_with_scanner_cycle("62"), &stale)
            .await
            .expect_err("stale conditional update must fail");
        drop(stale);

        assert_eq!(err, Error::PreconditionFailed);
        let persisted = read_config_without_migrate(store)
            .await
            .expect("persisted config should reload");
        assert_eq!(
            persisted
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .expect("persisted scanner config")
                .get(SCANNER_CYCLE),
            "61"
        );
    }

    #[tokio::test]
    async fn server_config_snapshot_serializes_read_modify_write_transactions() {
        let baseline = encode_server_config_blob(&Config::new(), None).expect("baseline config should encode");
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(baseline.clone()), None));
        let first = read_server_config_snapshot(store.clone())
            .await
            .expect("first config snapshot");

        let blocked =
            tokio::time::timeout(std::time::Duration::from_millis(20), read_server_config_snapshot(store.clone())).await;
        assert!(blocked.is_err(), "a second config transaction must wait for the first snapshot guard");

        drop(first);
        let second = tokio::time::timeout(std::time::Duration::from_secs(1), read_server_config_snapshot(store))
            .await
            .expect("second transaction should acquire after the first snapshot is dropped")
            .expect("second config snapshot");
        // Compare raw bytes against the baseline blob rather than a fresh
        // Config::new(): the process-global DEFAULT_KVS can be registered by a
        // sibling test mid-run, which would make a Config::new() evaluated here
        // diverge from the baseline encoded above.
        assert_eq!(second.raw.as_deref(), Some(baseline.as_slice()));
    }

    #[tokio::test]
    async fn server_config_snapshot_rejects_write_after_distributed_lease_loss() {
        let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
        let client = Arc::new(RefreshControlledClient::new(manager));
        let lock = rustfs_lock::NamespaceLock::new("server-config-lease-loss".to_string(), client.clone());
        let guard = lock
            .lock_guard(
                rustfs_lock::ObjectKey::new(crate::disk::RUSTFS_META_BUCKET, server_config_transaction_lock_path()),
                "server-config-lease-loss",
                std::time::Duration::from_secs(1),
                std::time::Duration::from_millis(120),
            )
            .await
            .expect("distributed config lock acquisition should not error")
            .expect("distributed config lock should be acquired");
        let baseline = encode_server_config_blob(&Config::new(), None).expect("baseline config should encode");
        let local_guard = SERVER_CONFIG_LOCK.clone().write_owned().await;
        let snapshot = ServerConfigSnapshot {
            config: Config::new(),
            raw: Some(baseline.clone()),
            seed: None,
            etag: Some("config-0".to_string()),
            generation: Some(uuid::Uuid::from_u128(1)),
            _local_guard: local_guard,
            _guard: guard,
        };
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(baseline), None));

        client.reject_refreshes();
        tokio::time::timeout(std::time::Duration::from_secs(2), snapshot._guard.lock_lost_notified())
            .await
            .expect("heartbeat should report the removed backend lease");

        let err = save_server_config_snapshot(store.clone(), &config_with_scanner_cycle("62"), &snapshot)
            .await
            .expect_err("a lost config lease must fence persistence");

        assert!(
            matches!(err, Error::Lock(rustfs_lock::LockError::Internal { message }) if message.contains("transaction lock was lost"))
        );
        assert_eq!(store.write_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn read_config_preserve_empty_distinguishes_empty_object() {
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(Vec::new()), None));

        let err = read_config(store.clone(), "config/empty.json")
            .await
            .expect_err("the existing config contract treats empty objects as missing");
        assert!(matches!(err, Error::ConfigNotFound));

        let data = read_config_preserve_empty(store.clone(), "config/empty.json")
            .await
            .expect("payload-validating callers must observe the empty object");
        assert!(data.is_empty());

        let (data, _) = read_config_no_lock_preserve_empty_with_metadata(store, "config/empty.json")
            .await
            .expect("no-lock payload-validating callers must observe the empty object");
        assert!(data.is_empty());
    }

    #[tokio::test]
    async fn read_config_no_lock_preserve_empty_with_metadata_no_repair_sets_suppress_read_repair() {
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(Vec::new()), None));

        let (data, _) = read_config_no_lock_preserve_empty_with_metadata(store.clone(), "pool.bin")
            .await
            .expect("no-lock read must preserve empty payload");
        assert!(data.is_empty());
        assert!(store.last_get_no_lock.load(Ordering::SeqCst));
        assert!(
            !store.last_get_suppress_read_repair.load(Ordering::SeqCst),
            "existing no-lock helper must keep read-repair behavior unchanged"
        );

        let (data, _) = read_config_no_lock_preserve_empty_with_metadata_no_repair(store.clone(), "pool.bin")
            .await
            .expect("no-repair no-lock read must preserve empty payload");
        assert!(data.is_empty());
        assert!(store.last_get_no_lock.load(Ordering::SeqCst));
        assert!(
            store.last_get_suppress_read_repair.load(Ordering::SeqCst),
            "no-repair probe helper must suppress read-repair"
        );
    }

    #[async_trait::async_trait]
    impl StorageAdminApi for RecoveryMockStore {
        type BackendInfo = rustfs_madmin::BackendInfo;
        type StorageInfo = rustfs_madmin::StorageInfo;
        type Disk = crate::disk::DiskStore;
        type Error = Error;

        async fn backend_info(&self) -> rustfs_madmin::BackendInfo {
            panic!("unused in test")
        }

        async fn storage_info(&self) -> rustfs_madmin::StorageInfo {
            panic!("unused in test")
        }

        async fn local_storage_info(&self) -> rustfs_madmin::StorageInfo {
            panic!("unused in test")
        }

        async fn disk_set_inventory(
            &self,
            _selector: crate::storage_api_contracts::admin::DiskSetSelector,
        ) -> Result<Vec<Option<crate::disk::DiskStore>>> {
            panic!("unused in test")
        }

        fn set_drive_counts(&self) -> Vec<usize> {
            self.drive_counts.clone()
        }
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::heal::HealOperations for RecoveryMockStore {
        type Error = Error;
        type HealResultItem = ();
        type HealOptions = HealOpts;

        async fn heal_format(&self, _dry_run: bool) -> Result<((), Option<Error>)> {
            panic!("unused in test")
        }

        async fn heal_bucket(&self, _bucket: &str, _opts: &HealOpts) -> Result<()> {
            panic!("unused in test")
        }

        async fn heal_object(
            &self,
            _bucket: &str,
            _object: &str,
            _version_id: &str,
            _opts: &HealOpts,
        ) -> Result<((), Option<Error>)> {
            self.heal_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(repaired) = &self.heal_replacement {
                *self.state.lock().expect("state lock poisoned") = RecoveryReadState::Blob(repaired.clone());
            }
            Ok(((), None))
        }

        async fn get_pool_and_set(&self, _id: &str) -> Result<(Option<usize>, Option<usize>, Option<usize>)> {
            panic!("unused in test")
        }

        async fn check_abandoned_parts(&self, _bucket: &str, _object: &str, _opts: &HealOpts) -> Result<()> {
            panic!("unused in test")
        }
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn invalid_later_pool_does_not_partially_publish_storage_class() {
        temp_env::async_with_vars(
            [
                (crate::config::storageclass::STANDARD_ENV, None::<&str>),
                (crate::config::storageclass::RRS_ENV, None::<&str>),
                (crate::config::storageclass::OPTIMIZE_ENV, None::<&str>),
                (crate::config::storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                let mut cfg = Config::new();
                storage_class_kvs_mut(&mut cfg)
                    .insert(crate::config::storageclass::CLASS_STANDARD.to_string(), "EC:2".to_string());
                let store =
                    Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(Vec::new()), None).with_drive_counts(vec![4, 2]));

                let result = lookup_configs(&mut cfg, store.clone()).await;
                assert!(result.is_err(), "public lookup entry must propagate an invalid later pool");

                let mut publish_count = 0;
                let result = apply_dynamic_config_for_sub_sys_with(
                    &mut cfg,
                    store,
                    STORAGE_CLASS_SUB_SYS,
                    crate::config::storageclass::lookup_config_for_pools_without_env,
                    |_| {
                        publish_count += 1;
                    },
                )
                .await;
                assert!(result.is_err(), "invalid later pool must fail the complete candidate");
                assert_eq!(publish_count, 0, "failed reload must not publish any candidate");
            },
        )
        .await;
    }

    #[tokio::test]
    async fn dynamic_storage_class_publishes_one_multi_pool_snapshot() {
        let mut cfg = Config::new();
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(Vec::new()), None).with_drive_counts(vec![4, 2]));

        let mut published = None;
        let result = apply_dynamic_config_for_sub_sys_with(
            &mut cfg,
            store,
            STORAGE_CLASS_SUB_SYS,
            crate::config::storageclass::lookup_config_for_pools_without_env,
            |candidate| {
                published = Some(candidate);
            },
        )
        .await;

        result.expect("valid multi-pool candidate should publish");
        assert_eq!(
            published.and_then(|cfg| cfg.parities_for_sc(crate::config::storageclass::STANDARD)),
            Some(vec![2, 1])
        );
    }

    fn encrypted_current_server_config_blob() -> Vec<u8> {
        let mut cfg = Config::new();
        let kvs = storage_class_kvs_mut(&mut cfg);
        kvs.insert("standard".to_string(), "EC:4".to_string());
        kvs.insert("rrs".to_string(), "EC:2".to_string());

        let plain = encode_server_config_blob(&cfg, None).expect("encode current server config");
        rustfs_crypto::encrypt_data(b"root-secret-key", &plain).expect("encrypt current server config")
    }

    #[tokio::test]
    #[serial]
    async fn test_read_config_decrypts_current_server_config_blob() {
        let store = Arc::new(RecoveryMockStore::new(
            RecoveryReadState::Blob(encrypted_current_server_config_blob()),
            None,
        ));
        let decrypt_fn: crate::bucket::migration::LegacyBlobDecryptFn =
            Arc::new(|data: &[u8]| rustfs_crypto::decrypt_data(b"root-secret-key", data).ok());
        let _decrypt_hook = ServerConfigDecryptHookGuard::replace(decrypt_fn);

        let cfg = read_config_without_migrate_with_recovery(store.clone())
            .await
            .expect("encrypted current config should decrypt");

        assert_eq!(store.heal_calls.load(Ordering::SeqCst), 0, "decrypt should avoid corruption recovery");
        let kvs = cfg
            .get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER)
            .expect("decrypted config should preserve storage_class");
        assert_eq!(kvs.get("standard"), "EC:4");
        assert_eq!(kvs.get("rrs"), "EC:2");
    }

    #[tokio::test]
    #[serial]
    async fn test_read_config_decrypt_failure_does_not_fallback_to_default() {
        let store = Arc::new(RecoveryMockStore::new(
            RecoveryReadState::Blob(encrypted_current_server_config_blob()),
            None,
        ));
        let decrypt_fn: crate::bucket::migration::LegacyBlobDecryptFn = Arc::new(|_data: &[u8]| None);
        let _decrypt_hook = ServerConfigDecryptHookGuard::replace(decrypt_fn);

        let err = read_config_without_migrate_with_recovery(store.clone())
            .await
            .expect_err("decrypt failure must not fall back to the default config");

        assert_eq!(store.heal_calls.load(Ordering::SeqCst), 1, "heal is still attempted before failing");
        assert!(
            !is_server_config_corrupt_error(&err),
            "decrypt failure must not be treated as defaultable corruption"
        );
    }

    #[tokio::test]
    async fn test_recovery_uses_healed_config_object() {
        // Heal reconstructs a valid config from parity: no fallback needed.
        let valid = br#"{"version":"33","storageclass":{"standard":"EC:4","rrs":"EC:2"}}"#.to_vec();
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(corrupt_config_blob()), Some(valid)));

        let cfg = read_config_without_migrate_with_recovery(store.clone())
            .await
            .expect("healed config should be readable");

        assert_eq!(store.heal_calls.load(Ordering::SeqCst), 1, "heal should run exactly once");
        let kvs = cfg
            .get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER)
            .expect("healed config should have storage_class");
        assert_eq!(kvs.get("standard"), "EC:4", "healed settings must be preserved, not replaced by defaults");
    }

    #[tokio::test]
    #[serial]
    async fn test_recovery_falls_back_to_default_config_when_blob_stays_corrupt() {
        // Heal cannot repair the blob (all shards corrupt): boot with the
        // default config instead of crash-looping (issue #4156).
        // RUSTFS_CONFIG_RECOVER_ON_CORRUPTION is unset, so the default (on) applies.
        // `#[serial]` keeps this off-by-default read from racing the sibling test
        // that toggles ENV_CONFIG_RECOVER_ON_CORRUPTION via a process-wide env var.
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(corrupt_config_blob()), None));

        let cfg = read_config_without_migrate_with_recovery(store.clone())
            .await
            .expect("unrecoverable corruption should fall back to the default config");

        assert_eq!(store.heal_calls.load(Ordering::SeqCst), 1, "heal should be attempted before falling back");
        let snapshot = default_kvs_snapshot();
        assert!(
            configs_semantically_equal(
                &filled_with_default_kvs(cfg, snapshot),
                &filled_with_default_kvs(Config(std::collections::HashMap::new()), snapshot)
            ),
            "fallback config should be the default server config"
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_recovery_respects_disabled_corruption_fallback_env() {
        temp_env::async_with_vars([(ENV_CONFIG_RECOVER_ON_CORRUPTION, Some("off"))], async {
            let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::Blob(corrupt_config_blob()), None));

            let err = read_config_without_migrate_with_recovery(store.clone())
                .await
                .expect_err("disabled fallback must propagate persistent config corruption");

            assert!(is_server_config_corrupt_error(&err), "expected corrupt config error, got {err:?}");
            assert_eq!(store.heal_calls.load(Ordering::SeqCst), 1, "heal should run before failing");
        })
        .await;
    }

    #[tokio::test]
    async fn test_recovery_propagates_persistent_quorum_errors() {
        // Lost read quorum is an availability problem, not corruption: the
        // startup retry loop must keep retrying instead of booting defaults.
        let store = Arc::new(RecoveryMockStore::new(RecoveryReadState::QuorumError, None));

        let err = read_config_without_migrate_with_recovery(store.clone())
            .await
            .expect_err("quorum errors must propagate to the startup retry loop");

        assert!(err.is_quorum_error(), "expected quorum error, got {err:?}");
        assert_eq!(store.heal_calls.load(Ordering::SeqCst), 1, "heal should still be attempted");
    }

    #[test]
    fn test_encode_server_config_blob_omits_default_s3vectors_maintenance_and_preserves_explicit() {
        super::super::init();
        let default_cfg = Config::new();
        assert!(
            default_cfg.0.contains_key(rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS),
            "Config::new() after config::init() populates default KVS"
        );

        let blob = encode_server_config_blob(&default_cfg, None).expect("encode default server config");
        let parsed: serde_json::Map<String, Value> = serde_json::from_slice(&blob).expect("parse encoded config");
        assert!(
            !parsed.contains_key(rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS),
            "unrelated config saves must not inject default s3vectors_maintenance"
        );

        let mut disabled_cfg = Config::new();
        let mut kvs = super::super::vector_maintenance::DEFAULT_KVS.clone();
        kvs.insert(rustfs_config::ENABLE_KEY.into(), "off".into());
        kvs.insert(rustfs_config::S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT.into(), "vec-maint-user".into());
        super::super::vector_maintenance::install(&mut disabled_cfg, kvs);

        let disabled_blob = encode_server_config_blob(&disabled_cfg, None).expect("encode disabled vector maintenance");
        let disabled_parsed: serde_json::Map<String, Value> =
            serde_json::from_slice(&disabled_blob).expect("parse disabled config");
        assert_eq!(
            disabled_parsed[rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS]["enable"],
            Value::String("off".into())
        );

        let reset_blob = encode_server_config_blob(&default_cfg, Some(&disabled_blob)).expect("reset configured maintenance");
        let reset: Value = serde_json::from_slice(&reset_blob).expect("parse reset config");
        assert_eq!(
            reset[rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS],
            serde_json::json!({"enable": "on", "execution_account": ""})
        );
        let decoded = decode_server_config_blob(&reset_blob).expect("decode reset vector maintenance");
        assert_eq!(
            decoded
                .get_value(rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS, DEFAULT_DELIMITER)
                .expect("explicit maintenance configuration")
                .get(ENABLE_KEY),
            "on"
        );
    }
}
