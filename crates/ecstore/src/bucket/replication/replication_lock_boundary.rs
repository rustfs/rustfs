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

use rustfs_lock::{LockError, NamespaceLockGuard, NamespaceLockWrapper};
use std::time::Duration;

pub(crate) struct ReplicationLockTiming;

impl ReplicationLockTiming {
    pub(crate) fn acquire_timeout() -> Duration {
        crate::set_disk::get_lock_acquire_timeout()
    }
}

pub(super) async fn acquire_object_write_lock(
    lock: &NamespaceLockWrapper,
    timeout: Duration,
    resync_existing: bool,
) -> rustfs_lock::error::Result<NamespaceLockGuard> {
    match lock.get_write_lock(timeout).await {
        // Recovery can race scanner and MRF work for the same version. Give
        // an explicit resync one bounded, ordered wait before reporting a miss.
        Err(LockError::Timeout { .. }) if resync_existing => lock.get_write_lock_with_contended_hint(timeout, true).await,
        result => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_lock::{GlobalLockManager, NamespaceLock, ObjectKey};
    use std::sync::Arc;

    #[tokio::test]
    async fn resync_can_recover_from_one_lock_timeout() {
        let timeout = Duration::from_millis(250);
        for (resync_existing, release_after_first_timeout, expected_timeouts) in
            [(true, true, 1), (false, false, 1), (true, false, 2)]
        {
            let manager = Arc::new(GlobalLockManager::new());
            let resource = ObjectKey::new("bucket", "/[replicate]/object");
            let holder = NamespaceLockWrapper::new(
                NamespaceLock::with_local_manager("replication".to_string(), manager.clone()),
                resource.clone(),
                "holder".to_string(),
            );
            let worker = NamespaceLockWrapper::new(
                NamespaceLock::with_local_manager("replication".to_string(), manager.clone()),
                resource,
                "worker".to_string(),
            );
            let guard = holder.get_write_lock(timeout).await.expect("hold the replication lock");
            let fast_lock = manager.as_fast_lock_manager().expect("test lock manager");
            let acquire = acquire_object_write_lock(&worker, timeout, resync_existing);
            let acquired = tokio::time::timeout(timeout * 4, async {
                if release_after_first_timeout {
                    let (acquired, ()) = tokio::join!(acquire, async {
                        while fast_lock.get_metrics().shard_metrics.timeouts == 0 {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        drop(guard);
                    });
                    acquired
                } else {
                    let acquired = acquire.await;
                    drop(guard);
                    acquired
                }
            })
            .await
            .expect("replication lock acquisition must be bounded");
            assert_eq!(acquired.is_ok(), release_after_first_timeout);
            assert_eq!(fast_lock.get_metrics().shard_metrics.timeouts, expected_timeouts);
        }
    }
}
