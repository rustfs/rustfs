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

//! The cap on concurrent replication uploads to one remote endpoint.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Upload slots of one remote endpoint, shared by every client of it on this
/// node.
///
/// A slot is held while an object version is uploaded. A claim is held for the
/// whole attempt, from before its locks are taken, so a replication worker can
/// tell up front that an attempt would queue for a slot and set it aside
/// instead of waiting. Claims never grant or delay a slot.
#[derive(Debug)]
pub(crate) struct EndpointUploadSlots {
    endpoint: String,
    limit: usize,
    slots: Arc<Semaphore>,
    claims: AtomicUsize,
}

impl EndpointUploadSlots {
    pub(crate) fn new(endpoint: String, limit: usize) -> Self {
        let limit = limit.min(Semaphore::MAX_PERMITS);
        Self {
            endpoint,
            limit,
            slots: Arc::new(Semaphore::new(limit)),
            claims: AtomicUsize::new(0),
        }
    }

    /// `scheme://host:port` of the endpoint.
    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// Wait for an upload slot. Dropping the future gives up the place in line.
    pub(crate) async fn acquire(&self) -> Option<OwnedSemaphorePermit> {
        // Acquiring fails only on a closed semaphore, and this one is never closed.
        Arc::clone(&self.slots).acquire_owned().await.ok()
    }

    /// Claim a share of the cap, or `None` when attempts already claim all of it.
    pub(crate) fn try_claim(self: &Arc<Self>) -> Option<UploadClaim> {
        self.claims
            .try_update(Ordering::AcqRel, Ordering::Acquire, |claims| (claims < self.limit).then_some(claims + 1))
            .ok()
            .map(|_| UploadClaim(Arc::clone(self)))
    }

    /// Claim past the cap, for an attempt that may wait for its slot.
    pub(crate) fn claim(self: &Arc<Self>) -> UploadClaim {
        self.claims.fetch_add(1, Ordering::AcqRel);
        UploadClaim(Arc::clone(self))
    }

    #[cfg(test)]
    pub(crate) fn available(&self) -> usize {
        self.slots.available_permits()
    }
}

/// Releases its share of the endpoint's cap when dropped.
#[derive(Debug)]
pub(crate) struct UploadClaim(Arc<EndpointUploadSlots>);

impl Drop for UploadClaim {
    fn drop(&mut self) {
        self.0.claims.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claims_stop_at_the_cap_and_return_when_dropped() {
        let slots = Arc::new(EndpointUploadSlots::new("http://target:9000".to_string(), 2));
        let first = slots.try_claim().expect("first share");
        let _second = slots.try_claim().expect("second share");
        assert!(slots.try_claim().is_none(), "the cap is claimed");

        let waiting = slots.claim();
        drop(first);
        assert!(slots.try_claim().is_none(), "an attempt waiting past the cap keeps its claim");
        drop(waiting);
        assert!(slots.try_claim().is_some(), "dropped claims are free again");
    }
}
