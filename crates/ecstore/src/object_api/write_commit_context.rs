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

use super::{ObjectOptions, WriteCompletion};
use crate::error::{Error, Result};
use rustfs_utils::path::object_name_disk_identity;
use std::sync::Arc;
use std::time::Duration;

/// A real write guard shared with an inner commit, never a lock-loss signal alone.
///
/// Callers cannot fabricate a guard without acquiring its namespace lock.
///
/// ```compile_fail,E0451
/// use rustfs_ecstore::api::object::WriteCommitGuard;
/// use std::sync::Arc;
///
/// fn fabricate(guard: Arc<rustfs_lock::NamespaceLockGuard>) -> WriteCommitGuard {
///     WriteCommitGuard { bucket: "bucket".into(), object: "object".into(), guard, backend: None }
/// }
/// ```
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct WriteCommitGuard {
    bucket: Arc<str>,
    object: Arc<str>,
    guard: Arc<rustfs_lock::NamespaceLockGuard>,
    backend: Option<BorrowedWriteBackend>,
}

#[derive(Clone, Debug)]
enum BorrowedWriteBackend {
    Object(rustfs_lock::namespace::WriteLockBackend),
    Version,
}

impl WriteCommitGuard {
    /// Acquire the key recorded by the namespace wrapper and retain its owner.
    pub async fn acquire(
        lock: &rustfs_lock::NamespaceLockWrapper,
        timeout: Duration,
    ) -> std::result::Result<Self, rustfs_lock::LockError> {
        let guard = Arc::new(lock.get_write_lock_extending(timeout, &[]).await?);
        let key = lock.resource();
        let mut owner = Self::from_guard(guard, &key.bucket, &key.object);
        owner.backend = Some(if key.version.is_none() {
            BorrowedWriteBackend::Object(lock.write_backend())
        } else {
            BorrowedWriteBackend::Version
        });
        Ok(owner)
    }

    pub(crate) fn from_guard(guard: Arc<rustfs_lock::NamespaceLockGuard>, bucket: &str, object: &str) -> Self {
        Self {
            bucket: bucket.into(),
            object: object_name_disk_identity(object).as_ref().into(),
            guard,
            backend: None,
        }
    }

    /// Return the loss signal of the namespace owner retained by acquisition.
    #[doc(hidden)]
    pub fn lock_lost_signal(&self) -> Option<Arc<rustfs_lock::distributed_lock::LockLostSignal>> {
        self.guard.lock_lost_signal()
    }

    pub fn is_lock_lost(&self) -> bool {
        self.guard.is_lock_lost() || self.guard.is_released()
    }

    fn owners_for(guards: &[Self], bucket: &str, object: &str) -> Vec<Arc<rustfs_lock::NamespaceLockGuard>> {
        guards
            .iter()
            .filter(|guard| guard.matches(bucket, object))
            .map(|guard| Arc::clone(&guard.guard))
            .collect()
    }

    /// Namespace locks key the disk identity of the name (see `new_ns_lock`),
    /// so a guard proves every spelling that resolves to the same file.
    fn matches(&self, bucket: &str, object: &str) -> bool {
        self.bucket.as_ref() == bucket && self.object.as_ref() == object_name_disk_identity(object).as_ref()
    }
}

/// Opaque boundary capability; only real acquisitions or offline startup construct it.
///
/// ```compile_fail
/// use rustfs_ecstore::object_api::WriteLockContext;
///
/// let context = WriteLockContext {};
/// ```
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct WriteLockContext {
    mode: WriteLockMode,
}

#[derive(Clone, Debug)]
enum WriteLockMode {
    Borrowed(Vec<WriteCommitGuard>),
    OfflineRecovery,
    /// A PUT into a lockless cache bucket (`crate::bucket::lockless_cache`).
    LocklessCache,
}

pub(crate) enum WriteCommitContext {
    Owned,
    Borrowed(Vec<WriteCommitGuard>),
    Publication,
    OfflineRecovery,
    LocklessCache,
    #[cfg(test)]
    UnlockedFixture,
}

impl WriteCommitContext {
    pub(crate) fn from_options(opts: &ObjectOptions, bucket: &str, object: &str, publication: bool) -> Result<Self> {
        if publication {
            if let Some(WriteLockContext {
                mode: WriteLockMode::Borrowed(guards),
            }) = opts.write_lock_context.as_ref()
                && !guards.iter().any(|guard| guard.matches(bucket, object))
            {
                return Err(Error::InvalidArgument(
                    bucket.to_owned(),
                    object.to_owned(),
                    "publication carries a different borrowed namespace".to_owned(),
                ));
            }
            return Ok(Self::Publication);
        }
        match (opts.no_lock, opts.write_lock_context.as_ref().map(|context| &context.mode)) {
            (false, None | Some(WriteLockMode::Borrowed(_))) => Ok(Self::Owned),
            (true, Some(WriteLockMode::Borrowed(guards))) if guards.iter().any(|guard| guard.matches(bucket, object)) => {
                Ok(Self::Borrowed(guards.clone()))
            }
            (true, Some(WriteLockMode::OfflineRecovery)) => Ok(Self::OfflineRecovery),
            (true, Some(WriteLockMode::LocklessCache)) if crate::bucket::lockless_cache::is_lockless_cache_bucket(bucket) => {
                Ok(Self::LocklessCache)
            }
            #[cfg(test)]
            (true, None) if !opts.metadata_cache_safe => Ok(Self::UnlockedFixture),
            _ => Err(Error::InvalidArgument(
                bucket.to_owned(),
                object.to_owned(),
                "write lock context does not prove the target namespace".to_owned(),
            )),
        }
    }

    pub(crate) fn acquires_namespace(&self) -> bool {
        matches!(self, Self::Owned)
    }

    pub(crate) fn has_borrowed_owner(&self) -> bool {
        matches!(self, Self::Borrowed(_))
    }

    pub(crate) fn borrowed_write_guards(&self, bucket: &str, object: &str) -> Vec<Arc<rustfs_lock::NamespaceLockGuard>> {
        match self {
            Self::Borrowed(guards) => WriteCommitGuard::owners_for(guards, bucket, object),
            _ => Vec::new(),
        }
    }

    pub(crate) fn is_lock_lost(&self) -> bool {
        matches!(self, Self::Borrowed(guards) if guards.iter().any(WriteCommitGuard::is_lock_lost))
    }

    pub(crate) fn allows_early_ack(&self, completion: WriteCompletion) -> bool {
        completion == WriteCompletion::Quorum && matches!(self, Self::Owned | Self::Borrowed(_) | Self::Publication)
    }
}

impl ObjectOptions {
    pub(crate) fn borrowed_write_guards(&self, bucket: &str, object: &str) -> Vec<Arc<rustfs_lock::NamespaceLockGuard>> {
        match self.write_lock_context.as_ref().map(|context| &context.mode) {
            Some(WriteLockMode::Borrowed(guards)) => WriteCommitGuard::owners_for(guards, bucket, object),
            _ => Vec::new(),
        }
    }

    pub(crate) fn borrows_fixed_write_lock(
        &self,
        bucket: &str,
        object: &str,
        lock: &rustfs_lock::NamespaceLockWrapper,
    ) -> Result<bool> {
        let Some(WriteLockContext {
            mode: WriteLockMode::Borrowed(guards),
        }) = self.write_lock_context.as_ref()
        else {
            return Ok(false);
        };
        let mut borrowed = false;
        for guard in guards.iter().filter(|guard| guard.matches(bucket, object)) {
            if let Some(backend) = &guard.backend {
                if !matches!(backend, BorrowedWriteBackend::Object(held) if held.matches(lock)) {
                    return Err(Error::InvalidArgument(
                        bucket.to_owned(),
                        object.to_owned(),
                        "borrowed write guard does not own the fixed object namespace".to_owned(),
                    ));
                }
                if guard.is_lock_lost() {
                    return Err(Error::NamespaceLockQuorumUnavailable {
                        mode: "put_object_outer_lock",
                        bucket: bucket.to_owned(),
                        object: object.to_owned(),
                        required: 1,
                        achieved: 0,
                    });
                }
                borrowed = true;
            }
        }
        Ok(borrowed)
    }

    /// Returns whether `self` already carries a live borrowed write lock covering
    /// `lock`'s write backend for `(bucket, object)`.
    ///
    /// Guards attached via [`Self::add_owned_write_lock`] have no explicit backend
    /// because only internal multi-pool commit admission constructs them after
    /// locking the fixed and target namespaces. External `WriteCommitGuard`s carry
    /// their backend and must match `lock`.
    pub(crate) fn borrows_target_write_lock(
        &self,
        bucket: &str,
        object: &str,
        lock: &rustfs_lock::NamespaceLockWrapper,
    ) -> Result<bool> {
        let Some(WriteLockContext {
            mode: WriteLockMode::Borrowed(guards),
        }) = self.write_lock_context.as_ref()
        else {
            return Ok(false);
        };
        for guard in guards.iter().filter(|guard| guard.matches(bucket, object)) {
            let covers_lock = match &guard.backend {
                Some(BorrowedWriteBackend::Object(held)) => held.matches(lock),
                Some(BorrowedWriteBackend::Version) => false,
                None => true,
            };
            if covers_lock {
                if guard.is_lock_lost() {
                    return Err(Error::NamespaceLockQuorumUnavailable {
                        mode: "put_object_metadata_commit",
                        bucket: bucket.to_owned(),
                        object: object.to_owned(),
                        required: 1,
                        achieved: 0,
                    });
                }
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub fn add_write_commit_guard(&mut self, guard: &WriteCommitGuard) {
        self.add_namespace_lock_guard(&guard.guard);
        let mut guards = match self.write_lock_context.as_ref() {
            Some(WriteLockContext {
                mode: WriteLockMode::Borrowed(existing),
            }) => existing.clone(),
            _ => Vec::new(),
        };
        if !guards
            .iter()
            .any(|held| Arc::ptr_eq(&held.guard, &guard.guard) && held.matches(&guard.bucket, &guard.object))
        {
            guards.push(guard.clone());
        }
        self.no_lock = true;
        self.write_lock_context = Some(WriteLockContext {
            mode: WriteLockMode::Borrowed(guards),
        });
    }

    pub(crate) fn add_owned_write_lock(&mut self, guard: Arc<rustfs_lock::NamespaceLockGuard>, bucket: &str, object: &str) {
        self.add_write_commit_guard(&WriteCommitGuard::from_guard(guard, bucket, object));
    }

    /// Commit a PUT into `bucket` without a namespace owner when the server lists
    /// it as a lockless cache bucket; returns whether the lockless path applies.
    pub fn use_lockless_cache_write(&mut self, bucket: &str) -> bool {
        if !crate::bucket::lockless_cache::is_lockless_cache_bucket(bucket) || self.write_lock_context.is_some() {
            return false;
        }
        self.no_lock = true;
        self.write_lock_context = Some(WriteLockContext {
            mode: WriteLockMode::LocklessCache,
        });
        true
    }

    /// Return a lockless cache PUT to the locked path (for example once it is
    /// known to need replication).
    pub fn drop_lockless_cache_write(&mut self) {
        if self.is_lockless_cache_write() {
            self.no_lock = false;
            self.write_lock_context = None;
        }
    }

    pub fn is_lockless_cache_write(&self) -> bool {
        matches!(
            self.write_lock_context.as_ref().map(|context| &context.mode),
            Some(WriteLockMode::LocklessCache)
        )
    }

    /// Only startup migration may publish without a running namespace owner.
    pub(crate) fn use_offline_recovery_write(&mut self) {
        self.no_lock = true;
        self.write_lock_context = Some(WriteLockContext {
            mode: WriteLockMode::OfflineRecovery,
        });
        self.write_completion = WriteCompletion::TailDrained;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unlisted_bucket_never_takes_the_lockless_write_path() {
        let mut opts = ObjectOptions::default();
        assert!(
            !opts.use_lockless_cache_write("ordinary-bucket"),
            "only buckets named in the server's lockless list may skip the namespace lock"
        );
        assert!(!opts.is_lockless_cache_write());
        assert!(!opts.no_lock, "a refused lockless request must leave the locked path intact");
        assert!(matches!(
            WriteCommitContext::from_options(&opts, "ordinary-bucket", "object", false),
            Ok(WriteCommitContext::Owned)
        ));
    }
}
