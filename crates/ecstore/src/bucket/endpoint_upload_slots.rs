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
/// A slot is held while an object version is uploaded. A claim is held from
/// before the operation takes its locks until it is done with the endpoint, so a
/// replication worker can tell up front that an operation would queue for a slot
/// and set it aside instead of waiting. Claims never grant or delay a slot.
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

    /// Uploads that may run at once.
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// Wait for an upload slot. Dropping the future gives up the place in line.
    pub(crate) async fn acquire(&self) -> Option<OwnedSemaphorePermit> {
        // Acquiring fails only on a closed semaphore, and this one is never closed.
        Arc::clone(&self.slots).acquire_owned().await.ok()
    }

    /// Claim a share of the cap, or `None` when operations already claim all of it.
    pub(crate) fn try_claim(self: &Arc<Self>) -> Option<UploadClaim> {
        self.claims
            .try_update(Ordering::AcqRel, Ordering::Acquire, |claims| (claims < self.limit).then_some(claims + 1))
            .ok()
            .map(|_| UploadClaim(Arc::clone(self)))
    }

    /// Claim past the cap, for an operation that may wait for its slot.
    pub(crate) fn claim(self: &Arc<Self>) -> UploadClaim {
        self.claims.fetch_add(1, Ordering::AcqRel);
        UploadClaim(Arc::clone(self))
    }

    #[cfg(test)]
    pub(crate) fn claimed(&self) -> usize {
        self.claims.load(Ordering::Acquire)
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

/// One operation's claims, one per endpoint.
#[derive(Debug, Default)]
pub(crate) struct UploadClaims(Vec<Arc<UploadClaim>>);

impl UploadClaims {
    /// Claim a share of every endpoint's cap, or none when one has no room.
    pub(crate) fn try_new(endpoints: &[Arc<EndpointUploadSlots>]) -> Option<Self> {
        endpoints
            .iter()
            .map(|slots| slots.try_claim().map(Arc::new))
            .collect::<Option<_>>()
            .map(Self)
    }

    /// Claim past the caps, for an operation that may wait for its slots.
    pub(crate) fn new(endpoints: &[Arc<EndpointUploadSlots>]) -> Self {
        Self(endpoints.iter().map(|slots| Arc::new(slots.claim())).collect())
    }

    /// The claim that a target behind `slots` holds until its own upload is done.
    /// Targets on one endpoint share it. Drop the set once every target has its
    /// claim: an endpoint whose targets are done must not stay claimed while the
    /// operation waits for a slower one.
    pub(crate) fn share(&self, slots: Option<&Arc<EndpointUploadSlots>>) -> Option<Arc<UploadClaim>> {
        let slots = slots?;
        self.0.iter().find(|claim| Arc::ptr_eq(&claim.0, slots)).cloned()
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
    #[test]
    fn an_endpoint_is_free_once_the_last_target_behind_it_is_done() {
        let endpoint = |name: &str| Arc::new(EndpointUploadSlots::new(name.to_string(), 1));
        let (fast, slow, other) = (endpoint("fast"), endpoint("slow"), endpoint("other"));
        let endpoints = [Arc::clone(&fast), Arc::clone(&slow)];
        let claims = UploadClaims::try_new(&endpoints).expect("both have room");
        let first = claims.share(Some(&fast)).expect("claimed");
        let second = claims.share(Some(&fast)).expect("shared by targets on one endpoint");
        let _slow = claims.share(Some(&slow)).expect("claimed");
        assert!(claims.share(Some(&other)).is_none() && claims.share(None).is_none());
        drop(claims);

        drop(first);
        assert!(fast.try_claim().is_none(), "another target still uploads there");
        drop(second);
        assert!(
            UploadClaims::try_new(&endpoints).is_none(),
            "the slow endpoint is claimed until its target is done"
        );
        assert!(fast.try_claim().is_some(), "and the failed attempt left no claim behind");
    }
}
