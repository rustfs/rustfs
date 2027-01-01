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

//! Locking primitive for the site-replication state object (P1-15,
//! rustfs/backlog#1675 B2).
//!
//! `config/site-replication/state.json` is mutated by read-modify-write
//! sequences spread over many call sites: admin handlers, the retry-event
//! writers on every hook broadcast path, and the service-side reload driven
//! over node RPC.
//!
//! `with_site_replication_state_lock` is the single transaction boundary:
//! it holds the distributed config-object write lock (the pattern proven by
//! the repair state, `update_site_replication_repair_state`) for the
//! duration of the caller's closure. The object lock is the sole mechanism —
//! it is the only thing that can serialize two nodes of the same site, so a
//! process-local lock must never be reintroduced in front of it as if it
//! added protection. All IO inside the closure must use the `*_no_lock`
//! config helpers — the locked variants would self-deadlock on the same
//! object lock. Write-lock closures must not perform peer network calls or
//! take other config locks. A read-lock closure may carry bounded peer
//! delivery only when the receiver cannot write this state. Peer-edit and
//! retry-replay delivery must run after the read lock is released.
//!
//! Lock order: lifecycle -> initial sync -> bucket-mutation admission ->
//! per-bucket mutation -> bucket operation -> repair admission -> state object
//! lock -> per-bucket metadata. Registration writers take the shared state
//! lock, then the management registry and required revisions in that order. A
//! path may skip levels, but must not acquire an earlier level while holding a
//! later one.
//!
//! A transaction in which members leave the group takes the bucket-mutation
//! admission writer, because bucket deletions are sent after the state lock is
//! released, to the members read under it.

use crate::host::{
    BoxedAny, ConfigLockError, ConfigObjectReadTx, ConfigObjectWriteTx, ConfigReadLockOp, ConfigWriteLockOp, SiteReplicationHost,
};
use crate::state::{SiteReplicationState, load_site_replication_state_no_lock};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};

/// Config object holding the whole site-replication state, including the
/// retry-event queue. Shared by the typed handler-side accessors and the
/// byte-level tolerant reload on the service side.
pub const SITE_REPLICATION_STATE_PATH: &str = "config/site-replication/state.json";

/// Lock of the one initial sync that a site may run at a time, on whichever node. It is held while
/// the sync sends requests for every bucket, so nothing but another initial sync may wait for it,
/// and that one leaves its work on record when it does not get the lock.
pub const SITE_REPLICATION_INITIAL_SYNC_LOCK_PATH: &str = "config/site-replication/initial-sync.lock";

fn downcast_erased_result<T: Send + 'static>(boxed: BoxedAny) -> S3Result<T> {
    boxed
        .downcast::<T>()
        .map(|value| *value)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "site replication state lock type mismatch"))
}

fn map_state_lock_error(err: ConfigLockError) -> S3Error {
    match err {
        ConfigLockError::NotInit => S3Error::with_message(S3ErrorCode::InternalError, "Not init"),
        ConfigLockError::Storage { detail, .. } => {
            S3Error::with_message(S3ErrorCode::InternalError, format!("lock site replication state failed: {detail}"))
        }
    }
}

fn with_site_replication_state_lock_erased(
    host: &'static dyn SiteReplicationHost,
    operation: ConfigWriteLockOp,
) -> BoxFuture<'static, S3Result<BoxedAny>> {
    async move {
        host.with_config_write_lock(SITE_REPLICATION_STATE_PATH.to_string(), operation)
            .await
            .map_err(map_state_lock_error)?
    }
    .boxed()
}

fn with_site_replication_state_read_lock_erased(
    host: &'static dyn SiteReplicationHost,
    operation: ConfigReadLockOp,
) -> BoxFuture<'static, S3Result<BoxedAny>> {
    async move {
        host.with_config_read_lock(SITE_REPLICATION_STATE_PATH.to_string(), operation)
            .await
            .map_err(map_state_lock_error)?
    }
    .boxed()
}

/// Run `operation` under the site-replication state transaction boundary:
/// the distributed state-object write lock.
pub fn with_site_replication_state_lock<T, F, Fut>(
    host: &'static dyn SiteReplicationHost,
    operation: F,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(Box<dyn ConfigObjectWriteTx>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<T>> + Send + 'static,
{
    Box::pin(async move {
        let erased: ConfigWriteLockOp = Box::new(move |tx| {
            async move {
                let value = operation(tx).await?;
                Ok(Box::new(value) as BoxedAny)
            }
            .boxed()
        });
        let boxed = with_site_replication_state_lock_erased(host, erased).await?;
        downcast_erased_result(boxed)
    })
}

/// Hold the distributed state-object read lock while `operation` validates a
/// topology snapshot. The closure may carry a bounded peer delivery only when
/// its receiver cannot write site replication state; peer-edit delivery must
/// run after this lock is released. Topology writers use the matching write
/// lock through [`with_site_replication_state_lock`].
pub fn with_site_replication_state_read_lock<T, F, Fut>(
    host: &'static dyn SiteReplicationHost,
    operation: F,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(SiteReplicationState) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<T>> + Send + 'static,
{
    with_site_replication_read_tx(host, move |tx| async move {
        let state = load_site_replication_state_no_lock(tx.as_ref()).await?;
        operation(state).await
    })
}

pub(crate) fn with_site_replication_read_tx<T, F, Fut>(
    host: &'static dyn SiteReplicationHost,
    operation: F,
) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(Box<dyn ConfigObjectReadTx>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<T>> + Send + 'static,
{
    Box::pin(async move {
        let erased: ConfigReadLockOp = Box::new(move |tx| {
            async move {
                let value = operation(tx).await?;
                Ok(Box::new(value) as BoxedAny)
            }
            .boxed()
        });
        let boxed = with_site_replication_state_read_lock_erased(host, erased).await?;
        downcast_erased_result(boxed)
    })
}
