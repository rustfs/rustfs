// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Test-only seam that forces one checkpoint persistence to request a bucket
//! reload, so the local worker's retry disposition is exercised without waiting
//! for a real CAS conflict.

use std::collections::HashSet;
use std::sync::{LazyLock, Mutex};

static FORCED: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(|| Mutex::new(HashSet::new()));

pub(crate) struct ForcedCheckpointRetry(String);

impl Drop for ForcedCheckpointRetry {
    fn drop(&mut self) {
        FORCED.lock().expect("checkpoint retry test lock").remove(&self.0);
    }
}

pub(crate) fn force(bucket: &str) -> ForcedCheckpointRetry {
    FORCED.lock().expect("checkpoint retry test lock").insert(bucket.to_owned());
    ForcedCheckpointRetry(bucket.to_owned())
}

pub(crate) fn take(bucket: &str) -> bool {
    FORCED.lock().expect("checkpoint retry test lock").remove(bucket)
}
