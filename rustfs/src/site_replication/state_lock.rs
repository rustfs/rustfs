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
//! delivery only when the receiver cannot write this state. Peer-edit
//! delivery must run after the read lock is released.
//!
//! Lock order: lifecycle -> bucket-mutation admission -> per-bucket mutation
//! -> bucket operation -> repair admission -> state object lock ->
//! per-bucket metadata. A path may skip levels, but must not acquire an
//! earlier level while holding a later one.

use super::{S3Error, S3ErrorCode, S3Result, SiteReplicationState, load_site_replication_state_no_lock};
use crate::storage_api::site_replication::{ECStore, with_config_object_read_lock, with_config_object_write_lock};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use std::any::Any;
use std::sync::Arc;

use crate::runtime_sources::current_object_store_handle;

/// Config object holding the whole site-replication state, including the
/// retry-event queue. Shared by the typed handler-side accessors and the
/// byte-level tolerant reload on the service side.
pub(crate) const SITE_REPLICATION_STATE_PATH: &str = "config/site-replication/state.json";

type BoxedAny = Box<dyn Any + Send>;
type ErasedWriteOp =
    Box<dyn FnOnce(crate::storage_api::site_replication::WriteCommitGuard) -> BoxFuture<'static, S3Result<BoxedAny>> + Send>;
type ErasedReadOp = Box<dyn FnOnce(SiteReplicationState) -> BoxFuture<'static, S3Result<BoxedAny>> + Send>;

fn downcast_erased_result<T: Send + 'static>(boxed: BoxedAny) -> S3Result<T> {
    boxed
        .downcast::<T>()
        .map(|value| *value)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "site replication state lock type mismatch"))
}

fn with_site_replication_state_lock_on_erased(
    store: Arc<ECStore>,
    operation: ErasedWriteOp,
) -> BoxFuture<'static, S3Result<BoxedAny>> {
    async move {
        with_config_object_write_lock(store, SITE_REPLICATION_STATE_PATH.to_string(), operation)
            .await
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("lock site replication state failed: {e}")))?
    }
    .boxed()
}

fn with_site_replication_state_read_lock_erased(operation: ErasedReadOp) -> BoxFuture<'static, S3Result<BoxedAny>> {
    async move {
        let store = current_object_store_handle().ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Not init"))?;
        let read_store = store.clone();
        with_config_object_read_lock(store, SITE_REPLICATION_STATE_PATH.to_string(), move || async move {
            let state = load_site_replication_state_no_lock(read_store).await?;
            operation(state).await
        })
        .await
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("lock site replication state failed: {e}")))?
    }
    .boxed()
}

/// Run `operation` under the site-replication state transaction boundary:
/// the distributed state-object write lock.
pub(crate) fn with_site_replication_state_lock<T, F, Fut>(operation: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(crate::storage_api::site_replication::WriteCommitGuard) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<T>> + Send + 'static,
{
    Box::pin(async move {
        let store = current_object_store_handle().ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Not init"))?;
        with_site_replication_state_lock_on(store, operation).await
    })
}

/// Hold the distributed state-object read lock while `operation` validates a
/// topology snapshot. The closure may carry a bounded peer delivery only when
/// its receiver cannot write site replication state; peer-edit delivery must
/// run after this lock is released. Topology writers use the matching write
/// lock through [`with_site_replication_state_lock`].
pub(crate) fn with_site_replication_state_read_lock<T, F, Fut>(operation: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(SiteReplicationState) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<T>> + Send + 'static,
{
    Box::pin(async move {
        let erased: ErasedReadOp = Box::new(move |state| {
            async move {
                let value = operation(state).await?;
                Ok(Box::new(value) as BoxedAny)
            }
            .boxed()
        });
        let boxed = with_site_replication_state_read_lock_erased(erased).await?;
        downcast_erased_result(boxed)
    })
}

/// Context-store variant for callers that resolve their store from an
/// explicit [`AppContext`] (the service-side reload driven over node RPC).
///
/// This is the whole boundary: a state-object write lock serializes writers
/// in *different* processes, which is what two nodes of one site are and
/// what a process mutex could never cover.
pub(crate) fn with_site_replication_state_lock_on<T, F, Fut>(store: Arc<ECStore>, operation: F) -> BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: FnOnce(crate::storage_api::site_replication::WriteCommitGuard) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<T>> + Send + 'static,
{
    Box::pin(async move {
        let erased: ErasedWriteOp = Box::new(move |guard| {
            async move {
                let value = operation(guard).await?;
                Ok(Box::new(value) as BoxedAny)
            }
            .boxed()
        });
        let boxed = with_site_replication_state_lock_on_erased(store, erased).await?;
        downcast_erased_result(boxed)
    })
}
