// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A conditional reset must compare and claim the observation under the same
//! scanner leader lock as the existing reset protocol, including legacy writers.
use super::*;
use crate::storage_api::owner::ObjectOperations as _;

/// Hash the fixed set of scanner state objects, without downloading the usage
/// snapshots. A corrupt body must remain addressable by an explicit reset.
///
/// # Errors
/// Returns an error when any slot cannot be distinguished from an absent one.
pub async fn scanner_reset_revision(store: &ECStore) -> Result<[u8; 32], ScannerError> {
    let mut hash = Sha256::new();
    hash.update(b"rustfs.scanner.reset.generation.v1");
    let paths = [
        DATA_USAGE_BLOOM_NAME_PATH.to_string(),
        DATA_USAGE_BLOOM_RECOVERY_PATH.to_string(),
    ];
    for path in paths.into_iter().chain(scanner_usage_state_reset_paths()) {
        let info = match store
            .get_object_info(RUSTFS_META_BUCKET, &path, &ScannerObjectOptions::default())
            .await
        {
            Ok(info) => info,
            Err(
                EcstoreError::FileNotFound
                | EcstoreError::VolumeNotFound
                | EcstoreError::ObjectNotFound(_, _)
                | EcstoreError::BucketNotFound(_)
                | EcstoreError::ConfigNotFound,
            ) => {
                hash.update([0]);
                continue;
            }
            Err(_) => return Err(ScannerError::Other("scanner reset state is unavailable".into())),
        };
        let Some(etag) = info.etag.filter(|value| !value.is_empty()) else {
            return Err(ScannerError::Other("scanner reset state has no revision".into()));
        };
        let generation = info.data_dir.filter(|id| !id.is_nil());
        let modified = info.mod_time.map(|time| time.unix_timestamp_nanos());
        if info.is_dir || generation.is_none() && modified.is_none() {
            return Err(ScannerError::Other("scanner reset state has no generation".into()));
        }
        hash.update([1]);
        hash.update(generation.unwrap_or_default().as_bytes());
        hash.update(modified.unwrap_or_default().to_be_bytes());
        hash.update(Sha256::digest(etag.as_bytes()));
    }
    Ok(hash.finalize().into())
}

/// Validate a full usage rebuild without yielding the live scanner or writing a
/// marker, cycle fence, recovery intent, or usage snapshot.
///
/// # Errors
/// Returns an error if the current state does not admit a full rebuild.
pub async fn validate_scanner_usage_reset(store: Arc<ECStore>) -> Result<(), ScannerError> {
    prepare_usage_reset(store).await.map(|_| ())
}

/// One-shot ownership of the scanner writer, shared with normal publication,
/// legacy operator resets and startup cleanup. Dropping it releases the yield.
pub struct ScannerResetGuard {
    store: Arc<ECStore>,
    leader: NamespaceLockGuard,
    lease: super::super::ScannerResetYieldLeaseGuard,
}

impl ScannerResetGuard {
    /// Yield the active scanner and acquire its leader lock.
    ///
    /// # Errors
    /// Returns an error if the writer is unavailable or data movement is active.
    pub async fn acquire(store: Arc<ECStore>) -> Result<Self, ScannerError> {
        let lease = Box::pin(super::super::coordinate_scanner_reset_yield(&store)).await;
        let leader = acquire_reset_lock(&store, super::super::SCANNER_RESET_LEADER_LOCK_TIMEOUT).await?;
        if leader.is_lock_lost() || scanner_publication_epoch(store.clone()).await.is_none() {
            return Err(ScannerError::Other("scanner reset is unavailable".into()));
        }
        Ok(Self { store, leader, lease })
    }

    /// Whether the caller may still publish its conditional reset claim.
    #[must_use]
    pub fn is_lock_lost(&self) -> bool {
        self.leader.is_lock_lost()
    }

    /// Execute the existing cycle recovery protocol without relinquishing leadership.
    ///
    /// # Errors
    /// Returns an error if the cycle fence or recovery marker cannot be reconciled.
    pub async fn reset_cycle(self) -> Result<(), ScannerError> {
        let result = Box::pin(reset_cycle_under_lock(CancellationToken::new(), self.store, None, None, self.leader)).await;
        self.lease.release().await;
        result
    }

    /// Execute the existing usage recovery protocol without relinquishing leadership.
    ///
    /// # Errors
    /// Returns an error if the rebuild cannot be safely published.
    pub async fn reset_usage(self) -> Result<ScannerUsageStateResetResult, ScannerError> {
        let result = Box::pin(reset_usage_under_lock(CancellationToken::new(), self.store, self.leader)).await;
        self.lease.release().await;
        result
    }
}
