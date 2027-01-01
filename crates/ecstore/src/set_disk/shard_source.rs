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

use crate::diagnostics::get::{
    GET_SHARD_READ_COST_LOCAL, GET_SHARD_READ_COST_REMOTE, GET_SHARD_READ_COST_SAME_NODE, GET_SHARD_READ_COST_UNKNOWN,
};
use crate::disk::error::Error;
use crate::erasure::codec::shard_buf::ShardBuf;
use crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT;
use bytes::Bytes;
use smallvec::SmallVec;
use std::sync::atomic::{AtomicU8, Ordering};

/// Generic codec callers may exceed the production set limit; `SmallVec` then
/// spills without changing slot semantics.
pub(crate) const INLINE_SHARD_SLOTS: usize = MAX_ERASURE_SET_DRIVE_COUNT;
pub(crate) type ShardBuffers = SmallVec<Option<ShardBuf>, INLINE_SHARD_SLOTS>;
pub(crate) type ShardErrors = SmallVec<Option<Error>, INLINE_SHARD_SLOTS>;

/// Repair evidence is independent of reconstruction quorum. Successful shards
/// must not vote away a minority's observed corruption. Streaming decoders
/// share this small accumulator with the reader that completes the response.
#[derive(Debug, Default)]
pub(crate) struct ShardReadRepair {
    observed: AtomicU8,
}

impl ShardReadRepair {
    pub(crate) fn snapshot(&self) -> Self {
        Self {
            observed: AtomicU8::new(self.observed.load(Ordering::Acquire)),
        }
    }

    pub(crate) fn observe(&self, errors: &[Option<Error>]) {
        let flags = errors.iter().flatten().fold(0, |flags, error| {
            flags
                | match error {
                    Error::FileCorrupt => 1,
                    Error::FileNotFound => 2,
                    _ => 0,
                }
        });
        if flags != 0 {
            self.observed.fetch_or(flags, Ordering::Relaxed);
        }
    }

    pub(crate) fn needed(&self, allow_missing: bool) -> bool {
        let mask = if allow_missing { 3 } else { 1 };
        self.observed.load(Ordering::Relaxed) & mask != 0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShardReadCost {
    Local,
    SameNode,
    Remote,
    Unknown,
}

impl ShardReadCost {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Local => GET_SHARD_READ_COST_LOCAL,
            Self::SameNode => GET_SHARD_READ_COST_SAME_NODE,
            Self::Remote => GET_SHARD_READ_COST_REMOTE,
            Self::Unknown => GET_SHARD_READ_COST_UNKNOWN,
        }
    }

    pub(crate) const fn is_low_cost(self) -> bool {
        matches!(self, Self::Local | Self::SameNode)
    }
    pub(crate) const fn is_remote(self) -> bool {
        matches!(self, Self::Remote)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StripeReadState {
    shards: ShardBuffers,
    errors: ShardErrors,
    read_quorum: usize,
    pub(crate) integrity: Option<crate::io_support::shard_integrity::ReconstructionProof>,
}

impl StripeReadState {
    #[cfg(test)]
    pub(crate) fn from_parts(shards: Vec<Option<Vec<u8>>>, errors: Vec<Option<Error>>, read_quorum: usize) -> Self {
        let mut shards: ShardBuffers = shards.into_iter().map(|shard| shard.map(ShardBuf::from)).collect();
        let mut errors = SmallVec::from(errors);
        let slot_count = shards.len().max(errors.len());
        shards.resize_with(slot_count, || None);
        errors.resize_with(slot_count, || None);
        Self {
            shards,
            errors,
            read_quorum,
            integrity: None,
        }
    }

    pub(crate) fn with_slot_count(slot_count: usize, read_quorum: usize) -> Self {
        let mut state = Self {
            shards: SmallVec::new(),
            errors: SmallVec::new(),
            read_quorum,
            integrity: None,
        };
        state.reset(slot_count, read_quorum);
        state
    }

    pub(crate) fn reset(&mut self, slot_count: usize, read_quorum: usize) {
        self.shards.clear();
        self.shards.resize_with(slot_count, || None);
        self.errors.clear();
        self.errors.resize_with(slot_count, || None);
        self.read_quorum = read_quorum;
        self.integrity = None;
    }

    pub(crate) fn available_shards(&self) -> usize {
        self.shards.iter().filter(|shard| shard.is_some()).count()
    }

    pub(crate) fn can_decode(&self) -> bool {
        self.available_shards() >= self.read_quorum
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.shards.is_empty()
    }

    pub(crate) fn data_bytes(&self, index: usize) -> Option<&[u8]> {
        self.shards.get(index).and_then(Option::as_deref)
    }

    /// Return zero-copy views covering exactly `output_len` emitted data
    /// bytes, in `emit_data_shards_into` order. Returns `None` when any data
    /// shard is absent or lacks a shared `Bytes` backing.
    pub(crate) fn data_shard_views(&self, data_shards: usize, output_len: usize) -> Option<Vec<Bytes>> {
        let mut remaining = output_len;
        if remaining == 0 {
            return Some(Vec::new());
        }
        let mut views = Vec::with_capacity(data_shards);
        for index in 0..data_shards {
            if remaining == 0 {
                break;
            }
            let shard = self.shards.get(index)?.as_ref()?;
            let bytes = shard.shared_bytes()?;
            let take = bytes.len().min(remaining);
            if take == 0 {
                continue;
            }
            views.push(bytes.slice(..take));
            remaining -= take;
        }
        (remaining == 0).then_some(views)
    }

    #[cfg(test)]
    pub(crate) fn error(&self, index: usize) -> Option<&Error> {
        self.errors.get(index).and_then(Option::as_ref)
    }

    pub(crate) fn data_shards_complete(&self, data_shards: usize) -> bool {
        self.shards.len() >= data_shards && self.shards.iter().take(data_shards).all(Option::is_some)
    }

    pub(crate) fn parts_mut(&mut self) -> (&mut ShardBuffers, &mut ShardErrors) {
        (&mut self.shards, &mut self.errors)
    }

    pub(crate) fn shards_mut(&mut self) -> &mut ShardBuffers {
        &mut self.shards
    }

    pub(crate) fn verify_reconstructed_integrity(&self) -> std::io::Result<()> {
        if let Some(proof) = &self.integrity {
            proof.verify(&self.shards)?;
        }
        Ok(())
    }

    pub(crate) fn into_parts(self) -> (ShardBuffers, ShardErrors) {
        (self.shards, self.errors)
    }

    #[cfg(test)]
    pub(crate) fn scratch_storage(&self) -> (*const Option<ShardBuf>, *const Option<Error>, bool, bool) {
        (self.shards.as_ptr(), self.errors.as_ptr(), self.shards.spilled(), self.errors.spilled())
    }

    #[cfg(test)]
    pub(crate) fn shard_allocation(&self, index: usize) -> Option<(*const u8, usize)> {
        self.shards
            .get(index)
            .and_then(|shard| shard.as_ref().map(|shard| (shard.as_ptr(), shard.capacity())))
    }
}

#[async_trait::async_trait]
pub(crate) trait ShardStripeSource: Send {
    async fn read_next_stripe(&mut self) -> Box<StripeReadState>;

    fn recycle_stripe(&mut self, _state: Box<StripeReadState>) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::size_of;

    #[test]
    fn repair_evidence_survives_healthy_stripes_and_excludes_unproven_failures() {
        let evidence = ShardReadRepair::default();
        evidence.observe(&[None, Some(Error::Timeout), Some(Error::DiskNotFound)]);
        assert!(!evidence.needed(true));
        evidence.observe(&[None, None, Some(Error::FileNotFound)]);
        assert!(!evidence.needed(false), "unattempted reader slots do not prove a missing shard");
        assert!(evidence.needed(true));
        evidence.observe(&[None, None, Some(Error::FileCorrupt)]);
        evidence.observe(&[None, None, None]);
        assert!(evidence.needed(false), "a later healthy stripe must not erase observed corruption");
    }

    #[test]
    fn stripe_scratch_capacity_matches_the_production_set_limit() {
        type OversizedShardBuffers = SmallVec<Option<ShardBuf>, 32>;
        type OversizedShardErrors = SmallVec<Option<Error>, 32>;

        assert_eq!(INLINE_SHARD_SLOTS, MAX_ERASURE_SET_DRIVE_COUNT);
        assert!(size_of::<ShardBuffers>() < size_of::<OversizedShardBuffers>());
        assert!(size_of::<ShardErrors>() < size_of::<OversizedShardErrors>());
    }

    #[test]
    fn stripe_read_state_tracks_decode_quorum_and_slot_access() {
        let state =
            StripeReadState::from_parts(vec![Some(vec![1]), None, Some(vec![2])], vec![None, Some(Error::FileNotFound), None], 2);

        assert_eq!(state.available_shards(), 2);
        assert!(state.can_decode());
        assert_eq!(state.data_bytes(0), Some(&[1][..]));
        assert_eq!(state.error(1), Some(&Error::FileNotFound));
    }

    #[test]
    fn stripe_read_state_preserves_shards_and_errors() {
        let state = StripeReadState::from_parts(vec![Some(vec![1, 2, 3]), None], vec![None, Some(Error::FileCorrupt)], 2);

        assert!(!state.can_decode());
        let (shards, errors) = state.into_parts();
        let shards: Vec<Option<Vec<u8>>> = shards
            .iter()
            .map(|shard| shard.as_ref().map(|shard| shard.to_vec()))
            .collect();
        assert_eq!(shards, vec![Some(vec![1, 2, 3]), None]);
        assert_eq!(errors.as_slice(), &[None, Some(Error::FileCorrupt)]);
    }

    #[test]
    fn shard_read_cost_reports_all_labels_and_remote_classification() {
        assert_eq!(ShardReadCost::Local.as_str(), GET_SHARD_READ_COST_LOCAL);
        assert_eq!(ShardReadCost::SameNode.as_str(), GET_SHARD_READ_COST_SAME_NODE);
        assert_eq!(ShardReadCost::Remote.as_str(), GET_SHARD_READ_COST_REMOTE);
        assert_eq!(ShardReadCost::Unknown.as_str(), GET_SHARD_READ_COST_UNKNOWN);

        assert!(ShardReadCost::Remote.is_remote());
        assert!(!ShardReadCost::Local.is_remote());
        assert!(!ShardReadCost::Unknown.is_low_cost());
    }

    #[test]
    fn stripe_read_state_reports_complete_data_shards_without_parity() {
        let state = StripeReadState::from_parts(vec![Some(vec![1]), Some(vec![2]), None], Vec::new(), 2);

        assert!(state.data_shards_complete(2));
        assert_eq!(state.data_bytes(0), Some(&[1][..]));
        assert_eq!(state.data_bytes(1), Some(&[2][..]));
    }

    #[test]
    fn stripe_data_shard_views_share_bytes_frames_without_copy() {
        let first = Bytes::from_static(b"abc");
        let second = Bytes::from_static(b"defgh");
        let mut state = StripeReadState::with_slot_count(3, 2);
        let mut first_buf = ShardBuf::with_heap_capacity(first.len());
        first_buf.append_verified(first.clone());
        let mut second_buf = ShardBuf::with_heap_capacity(second.len());
        second_buf.append_verified(second.clone());
        state.shards_mut()[0] = Some(first_buf);
        state.shards_mut()[1] = Some(second_buf);

        let views = state.data_shard_views(2, 6).expect("shared shard views");
        assert_eq!(views.len(), 2);
        assert_eq!(views[0].as_ptr(), first.as_ptr());
        assert_eq!(views[1].as_ptr(), second.as_ptr());
        assert_eq!(views[0].as_ref(), b"abc");
        assert_eq!(views[1].as_ref(), b"def");
        assert!(state.data_shard_views(2, 9).is_none(), "short shard data must fall back to a copy");

        state.shards_mut()[0] = Some(ShardBuf::from(vec![1, 2, 3]));
        assert!(
            state.data_shard_views(2, 6).is_none(),
            "heap-vector shards cannot be shared without copying"
        );
    }

    #[test]
    fn stripe_read_state_rejects_missing_data_shard_for_complete_fast_path() {
        let state = StripeReadState::from_parts(vec![Some(vec![1]), None, Some(vec![3])], Vec::new(), 2);

        assert!(!state.data_shards_complete(2));
    }
}
