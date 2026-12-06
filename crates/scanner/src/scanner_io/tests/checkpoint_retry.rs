// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Test-only seam that makes a real checkpoint persistence request a bucket
//! reload, so the worker's `RetryBucket` disposition is exercised through the
//! checkpoint channel without waiting for a real CAS conflict.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

static FORCED: LazyLock<Mutex<HashMap<String, usize>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

pub(crate) struct ForcedCheckpointRetry(String);

impl Drop for ForcedCheckpointRetry {
    fn drop(&mut self) {
        FORCED.lock().expect("checkpoint retry test lock").remove(&self.0);
    }
}

/// Makes the next `retries` checkpoint persistences for `bucket` request a reload.
pub(crate) fn force(bucket: &str, retries: usize) -> ForcedCheckpointRetry {
    FORCED
        .lock()
        .expect("checkpoint retry test lock")
        .insert(bucket.to_owned(), retries);
    ForcedCheckpointRetry(bucket.to_owned())
}

pub(crate) fn pending(bucket: &str) -> bool {
    FORCED
        .lock()
        .expect("checkpoint retry test lock")
        .get(bucket)
        .is_some_and(|remaining| *remaining > 0)
}

pub(crate) fn take(bucket: &str) -> bool {
    let mut forced = FORCED.lock().expect("checkpoint retry test lock");
    let Some(remaining) = forced.get_mut(bucket) else {
        return false;
    };
    if *remaining == 0 {
        return false;
    }
    *remaining -= 1;
    true
}
