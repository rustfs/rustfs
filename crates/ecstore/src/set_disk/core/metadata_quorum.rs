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

//! Pure metadata quorum and early-stop decisions for `SetDisks` reads.
//!
//! Disk scheduling, coalescing, cancellation, and late shard materialization
//! remain with their existing owners; this module only classifies observations.

use crate::diagnostics::get::{
    GET_METADATA_EARLY_STOP_REASON_CONFLICTING_METADATA, GET_METADATA_EARLY_STOP_REASON_DELETE_MARKER,
    GET_METADATA_EARLY_STOP_REASON_ERROR, GET_METADATA_EARLY_STOP_REASON_INSUFFICIENT_QUORUM,
    GET_METADATA_EARLY_STOP_REASON_NOT_FOUND, GET_METADATA_EARLY_STOP_REASON_UNSAFE_REQUEST,
    GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM, GET_METADATA_EARLY_STOP_REASON_VERSION_MATCH_QUORUM,
    GET_METADATA_EARLY_STOP_REASON_VERSION_NOT_FOUND,
};
use crate::disk::error::DiskError;
use crate::disk::error_reduce::OBJECT_OP_IGNORED_ERRS;
#[cfg(test)]
use crate::set_disk::file_info_is_valid_for_metadata;
use rustfs_filemeta::FileInfo;
use uuid::Uuid;

/// One disk's observation. Pending is neither a successful vote nor an offline
/// disk: the scheduler may not have issued this slot or may still be waiting.
// Option<Result<...>> keeps FileInfo inline without a per-response Box.
// None is pending; Some(Ok(_)) is success; Some(Err(_)) retains a disk error.
pub(in crate::set_disk) type MetadataDiskResult = Option<crate::disk::error::Result<FileInfo>>;

#[derive(Debug)]
pub(in crate::set_disk) struct MetadataDiskObservation {
    pub(in crate::set_disk) disk_index: usize,
    pub(in crate::set_disk) result: MetadataDiskResult,
}

impl MetadataDiskObservation {
    pub(in crate::set_disk) fn file_info(&self) -> Option<&FileInfo> {
        match &self.result {
            Some(Ok(metadata)) => Some(metadata),
            None | Some(Err(_)) => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::set_disk) struct MetadataEarlyStopDecision {
    pub(in crate::set_disk) reason: &'static str,
}

#[derive(Clone, Debug)]
pub(in crate::set_disk) struct MetadataQuorumAccumulator {
    pub(in crate::set_disk) total_disks: usize,
    pub(in crate::set_disk) default_parity_count: usize,
    pub(in crate::set_disk) allow_early_stop: bool,
    pub(in crate::set_disk) valid_responses: usize,
    pub(in crate::set_disk) not_found_responses: usize,
    pub(in crate::set_disk) version_not_found_responses: usize,
    pub(in crate::set_disk) ignored_errors: usize,
    pub(in crate::set_disk) hard_errors: usize,
    pub(in crate::set_disk) candidate: Option<FileInfo>,
    pub(in crate::set_disk) candidate_votes: usize,
    // Bitset of shard indexes whose metadata matches the candidate. Erasure
    // layouts are capped at 16 shards, so this stays allocation-free on the
    // GET metadata hot path.
    candidate_shard_mask: u16,
    pub(in crate::set_disk) conflicting_metadata: bool,
    pub(in crate::set_disk) delete_marker_seen: bool,
    pub(in crate::set_disk) delete_marker_candidates: Vec<(FileInfo, usize)>,
    pub(in crate::set_disk) delete_marker_votes: usize,
    explicit_version_requested: bool,
    canonical_requested_version_id: Option<Uuid>,
    pub(in crate::set_disk) matching_version_votes: usize,
}

impl MetadataQuorumAccumulator {
    pub(in crate::set_disk) fn observe(&mut self, observation: &MetadataDiskObservation) {
        match &observation.result {
            None => {}
            Some(Ok(metadata)) => {
                self.observe_file_info_at(observation.disk_index, metadata);
            }
            Some(Err(error)) => self.observe_error(error),
        }
    }

    pub(in crate::set_disk) fn new(total_disks: usize, default_parity_count: usize, allow_early_stop: bool) -> Self {
        Self {
            total_disks,
            default_parity_count,
            allow_early_stop,
            valid_responses: 0,
            not_found_responses: 0,
            version_not_found_responses: 0,
            ignored_errors: 0,
            hard_errors: 0,
            candidate: None,
            candidate_votes: 0,
            candidate_shard_mask: 0,
            conflicting_metadata: false,
            delete_marker_seen: false,
            delete_marker_candidates: Vec::new(),
            delete_marker_votes: 0,
            explicit_version_requested: false,
            canonical_requested_version_id: None,
            matching_version_votes: 0,
        }
    }

    pub(in crate::set_disk) fn with_requested_version_id(mut self, version_id: &str) -> Self {
        self.explicit_version_requested = !version_id.is_empty();
        self.canonical_requested_version_id = Uuid::try_parse(version_id)
            .ok()
            .filter(|id| id.hyphenated().encode_lower(&mut Uuid::encode_buffer()) == version_id);
        self
    }

    #[cfg(test)]
    pub(in crate::set_disk) fn observe_file_info(&mut self, file_info: &FileInfo) {
        self.observe_file_info_with_index(None, file_info);
    }

    pub(in crate::set_disk) fn observe_file_info_at(&mut self, disk_index: usize, file_info: &FileInfo) -> bool {
        self.observe_file_info_with_index(Some(disk_index), file_info)
    }

    fn observe_file_info_with_index(&mut self, disk_index: Option<usize>, file_info: &FileInfo) -> bool {
        let delete_marker = file_info.is_canonical_delete_marker();
        if !delete_marker && !file_info.has_valid_erasure_geometry() {
            self.hard_errors = self.hard_errors.saturating_add(1);
            return false;
        }

        self.valid_responses = self.valid_responses.saturating_add(1);

        // Track version match for versioned requests
        if self.canonical_requested_version_id.is_some() && self.canonical_requested_version_id == file_info.version_id {
            self.matching_version_votes = self.matching_version_votes.saturating_add(1);
        }

        if delete_marker {
            self.delete_marker_seen = true;
            let candidate_votes = if let Some((_, votes)) = self
                .delete_marker_candidates
                .iter_mut()
                .find(|(candidate, _)| metadata_early_stop_candidate_matches(candidate, file_info))
            {
                *votes = votes.saturating_add(1);
                *votes
            } else {
                self.delete_marker_candidates.push((file_info.clone(), 1));
                1
            };
            self.delete_marker_votes = self.delete_marker_votes.max(candidate_votes);
            self.conflicting_metadata |= self.delete_marker_candidates.len() > 1;
            return true;
        }

        match &self.candidate {
            Some(candidate) if metadata_early_stop_candidate_matches(candidate, file_info) => {
                self.candidate_votes = self.candidate_votes.saturating_add(1);
                if let Some(disk_index) = disk_index
                    && let Some(bit) = Self::candidate_shard_bit(candidate, file_info, disk_index)
                {
                    self.candidate_shard_mask |= bit;
                }
            }
            Some(_) => {
                self.conflicting_metadata = true;
            }
            None => {
                self.candidate = Some(file_info.clone());
                self.candidate_votes = 1;
                if let Some(disk_index) = disk_index
                    && let Some(bit) = Self::candidate_shard_bit(file_info, file_info, disk_index)
                {
                    self.candidate_shard_mask |= bit;
                }
            }
        }
        true
    }

    fn candidate_shard_bit(candidate: &FileInfo, file_info: &FileInfo, disk_index: usize) -> Option<u16> {
        let &erasure_index = candidate.erasure.distribution.get(disk_index)?;
        if erasure_index == 0 || erasure_index > u16::BITS as usize || file_info.erasure.index != erasure_index {
            return None;
        }
        Some(1u16 << (erasure_index - 1))
    }

    pub(in crate::set_disk) fn candidate_has_read_reserve(&self) -> bool {
        self.candidate_read_reserve_target()
            .is_some_and(|required| self.candidate_shard_mask.count_ones() as usize >= required)
    }

    pub(in crate::set_disk) fn candidate_read_reserve_target(&self) -> Option<usize> {
        let candidate = self.candidate.as_ref()?;
        Some(
            candidate
                .erasure
                .data_blocks
                .saturating_add(usize::from(candidate.erasure.parity_blocks > 0)),
        )
    }

    pub(in crate::set_disk) fn observe_error(&mut self, err: &DiskError) {
        match err {
            DiskError::FileNotFound | DiskError::VolumeNotFound => {
                self.not_found_responses = self.not_found_responses.saturating_add(1);
            }
            DiskError::FileVersionNotFound => {
                self.version_not_found_responses = self.version_not_found_responses.saturating_add(1);
            }
            _ if is_metadata_fanout_ignored_error(err) => {
                self.ignored_errors = self.ignored_errors.saturating_add(1);
            }
            _ => {
                self.hard_errors = self.hard_errors.saturating_add(1);
            }
        }
    }

    pub(in crate::set_disk) fn early_stop_decision(&self) -> Option<MetadataEarlyStopDecision> {
        if !self.allow_early_stop {
            return None;
        }
        if self.delete_marker_votes >= self.default_write_quorum() {
            return Some(MetadataEarlyStopDecision {
                reason: GET_METADATA_EARLY_STOP_REASON_DELETE_MARKER,
            });
        }
        if self.conflicting_metadata
            || self.delete_marker_seen
            || self.not_found_responses > 0
            || self.version_not_found_responses > 0
            || self.hard_errors > 0
        {
            return None;
        }
        if self
            .candidate
            .as_ref()
            .and_then(|candidate| self.candidate_latest_quorum(candidate))
            .is_some_and(|latest_quorum| self.candidate_votes >= latest_quorum)
        {
            return Some(MetadataEarlyStopDecision {
                reason: GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM,
            });
        }
        None
    }

    /// Check if a versioned request can early-stop because the requested
    /// version_id has reached quorum across disks.
    pub(in crate::set_disk) fn version_early_stop_decision(&self) -> Option<MetadataEarlyStopDecision> {
        if !self.allow_early_stop {
            return None;
        }
        if !self.explicit_version_requested {
            return None;
        }
        if self.conflicting_metadata
            || self.delete_marker_seen
            || self.not_found_responses > 0
            || self.version_not_found_responses > 0
            || self.hard_errors > 0
        {
            return None;
        }
        if self.matching_version_votes >= self.read_quorum_for_version() {
            return Some(MetadataEarlyStopDecision {
                reason: GET_METADATA_EARLY_STOP_REASON_VERSION_MATCH_QUORUM,
            });
        }
        None
    }

    pub(in crate::set_disk) fn can_still_reach_early_stop_with_pending(&self, pending: usize) -> bool {
        if !self.allow_early_stop {
            return false;
        }
        if self.delete_marker_votes.saturating_add(pending) >= self.default_write_quorum() {
            return true;
        }
        if self.conflicting_metadata
            || self.delete_marker_seen
            || self.not_found_responses > 0
            || self.version_not_found_responses > 0
            || self.hard_errors > 0
        {
            return false;
        }
        if self.explicit_version_requested
            && self.matching_version_votes.saturating_add(pending) >= self.read_quorum_for_version()
        {
            return true;
        }
        match &self.candidate {
            Some(candidate) => self
                .candidate_latest_quorum(candidate)
                .is_some_and(|latest_quorum| self.candidate_votes.saturating_add(pending) >= latest_quorum),
            None => pending >= self.default_write_quorum(),
        }
    }

    /// Compute the read quorum threshold for version-aware early-stop.
    /// Uses `total_disks / 2` (like `missing_response_quorum`) when
    /// `default_parity_count` is set, otherwise requires all disks.
    pub(in crate::set_disk) fn read_quorum_for_version(&self) -> usize {
        self.missing_response_quorum()
    }

    pub(in crate::set_disk) fn final_miss_reason(&self) -> &'static str {
        if !self.allow_early_stop {
            return GET_METADATA_EARLY_STOP_REASON_UNSAFE_REQUEST;
        }
        if self.conflicting_metadata {
            return GET_METADATA_EARLY_STOP_REASON_CONFLICTING_METADATA;
        }
        if self.delete_marker_seen {
            return GET_METADATA_EARLY_STOP_REASON_DELETE_MARKER;
        }
        let missing_response_quorum = self.missing_response_quorum();
        if self.version_not_found_responses >= missing_response_quorum {
            return GET_METADATA_EARLY_STOP_REASON_VERSION_NOT_FOUND;
        }
        if self.not_found_responses >= missing_response_quorum {
            return GET_METADATA_EARLY_STOP_REASON_NOT_FOUND;
        }
        if self.hard_errors > 0 {
            return GET_METADATA_EARLY_STOP_REASON_ERROR;
        }
        if self.ignored_errors > 0 {
            return GET_METADATA_EARLY_STOP_REASON_INSUFFICIENT_QUORUM;
        }
        GET_METADATA_EARLY_STOP_REASON_INSUFFICIENT_QUORUM
    }

    pub(in crate::set_disk) fn candidate_latest_quorum(&self, candidate: &FileInfo) -> Option<usize> {
        if self.default_parity_count == 0 {
            return Some(self.total_disks);
        }
        if candidate.is_canonical_delete_marker() || candidate.size == 0 || candidate.erasure.parity_blocks >= self.total_disks {
            return None;
        }
        let data_blocks = candidate.erasure.data_blocks;
        Some(if data_blocks == candidate.erasure.parity_blocks {
            data_blocks.saturating_add(1)
        } else {
            data_blocks
        })
    }

    pub(crate) fn default_write_quorum(&self) -> usize {
        if self.default_parity_count == 0 || self.default_parity_count >= self.total_disks {
            return self.total_disks;
        }
        let data_blocks = self.total_disks.saturating_sub(self.default_parity_count);
        if data_blocks == self.default_parity_count {
            data_blocks.saturating_add(1)
        } else {
            data_blocks
        }
    }

    pub(in crate::set_disk) fn missing_response_quorum(&self) -> usize {
        if self.default_parity_count == 0 || self.default_parity_count >= self.total_disks {
            self.total_disks
        } else {
            self.total_disks / 2
        }
    }
}

pub(in crate::set_disk) fn metadata_early_stop_candidate_matches(left: &FileInfo, right: &FileInfo) -> bool {
    left.volume == right.volume
        && left.name == right.name
        && left.version_id == right.version_id
        && left.is_latest == right.is_latest
        && left.deleted == right.deleted
        && left.mark_deleted == right.mark_deleted
        && left.transition_status == right.transition_status
        && left.transitioned_objname == right.transitioned_objname
        && left.transition_tier == right.transition_tier
        && left.transition_version_id == right.transition_version_id
        && left.transition_version == right.transition_version
        && left.transition_version_state == right.transition_version_state
        && left.expire_restored == right.expire_restored
        && left.size == right.size
        && left.mod_time == right.mod_time
        && left.mode == right.mode
        && left.written_by_version == right.written_by_version
        && left.versioned == right.versioned
        && left.num_versions == right.num_versions
        && left.successor_mod_time == right.successor_mod_time
        && left.data_dir == right.data_dir
        && left.erasure.data_blocks == right.erasure.data_blocks
        && left.erasure.parity_blocks == right.erasure.parity_blocks
        && left.erasure.block_size == right.erasure.block_size
        && left.metadata == right.metadata
        && left.replication_state_internal == right.replication_state_internal
        && left.parts == right.parts
        && left.checksum == right.checksum
        && left.erasure.algorithm == right.erasure.algorithm
        && left.erasure.distribution == right.erasure.distribution
}

pub(in crate::set_disk) fn is_metadata_fanout_ignored_error(err: &DiskError) -> bool {
    OBJECT_OP_IGNORED_ERRS.iter().any(|ignored| ignored == err)
}

/// Number of identical absence replies at which `evaluate_object_quorum`
/// answers that absence whatever the unanswered drives would return.
///
/// The reducer votes per error variant and needs `reply_quorum` matching
/// replies (`total / 2`, or every drive for a parity-0 set). A strict majority
/// outvotes every other variant and every success combined, and leaves at most
/// `total - (total / 2 + 1)` drives, fewer than the `total / 2` replies the
/// smallest readable layout needs (a delete marker, a transitioned version or
/// a `data == parity` layout). The object's own parity cannot lower this: a
/// parity-plus-one count is enough only once every drive has answered.
pub(in crate::set_disk) fn decided_absence_quorum(total_disks: usize, default_parity_count: usize) -> usize {
    let reply_quorum = if default_parity_count == 0 {
        total_disks
    } else {
        total_disks / 2
    };
    reply_quorum.max(total_disks / 2 + 1)
}

/// A versioned PUT orders its timestamp after the previous head, including a
/// delete marker. A strict majority of identical key misses rules out a
/// readable head on the remaining drives, and must also reach the layout's
/// read quorum. Only missing files vote. A single returned version or damaged
/// index, even below quorum, requires normal predecessor resolution.
pub(in crate::set_disk) fn versioned_put_absence(slots: &[MetadataDiskObservation], default_parity_count: usize) -> bool {
    let Some(read_quorum) = slots.len().checked_sub(default_parity_count) else {
        return false;
    };
    let required = read_quorum.max(decided_absence_quorum(slots.len(), default_parity_count));
    let mut missing = 0;
    for slot in slots {
        match &slot.result {
            Some(Err(DiskError::FileNotFound)) => missing += 1,
            None
            | Some(Err(
                DiskError::DiskNotFound
                | DiskError::Timeout
                | DiskError::FaultyDisk
                | DiskError::FaultyRemoteDisk
                | DiskError::RemoteClientUnavailable(_),
            )) => {}
            _ => return false,
        }
    }
    missing >= required
}

/// Absence replies of one metadata fan-out, tallied per variant as the reducer
/// votes them.
///
/// `VolumeNotFound` is never tallied: once every drive answered an absence the
/// reducer reports `FileNotFound`, while a `VolumeNotFound` majority beside a
/// timeout reports `VolumeNotFound`. A `FileNotFound` majority decides only a
/// latest-version read: an exact-version read can still collect
/// `FileVersionNotFound` from drives that hold other versions, and a fan-out of
/// absences only reports `FileVersionNotFound` if any drive returned it.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::set_disk) struct MetadataAbsenceTally {
    file_not_found: usize,
    version_not_found: usize,
}

impl MetadataAbsenceTally {
    pub(in crate::set_disk) fn observe(&mut self, err: &DiskError) {
        match err {
            DiskError::FileNotFound => self.file_not_found = self.file_not_found.saturating_add(1),
            DiskError::FileVersionNotFound => self.version_not_found = self.version_not_found.saturating_add(1),
            _ => {}
        }
    }

    /// True once the fan-out's not-found answer cannot change whatever the
    /// drives that have not answered return, so the caller may stop waiting.
    pub(in crate::set_disk) fn is_decided(&self, total_disks: usize, default_parity_count: usize, exact_version: bool) -> bool {
        if total_disks == 0 {
            return false;
        }
        let quorum = decided_absence_quorum(total_disks, default_parity_count);
        self.version_not_found >= quorum || (!exact_version && self.file_not_found >= quorum)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::set_disk::SetDisks;
    use time::OffsetDateTime;

    fn payload(disk_index: usize) -> FileInfo {
        let mut metadata = FileInfo::new("object", 2, 2);
        metadata.volume = "bucket".to_string();
        metadata.name = "object".to_string();
        metadata.size = 1;
        metadata.mod_time = Some(OffsetDateTime::UNIX_EPOCH);
        metadata.data_dir = Some(Uuid::from_u128(1));
        metadata.erasure.index = metadata.erasure.distribution[disk_index];
        metadata.metadata.insert("etag".to_string(), "etag".to_string());
        metadata.add_object_part(1, "etag".to_string(), 1, None, 1, None, None);
        assert!(file_info_is_valid_for_metadata(&metadata), "the observation corpus needs a valid payload");
        metadata
    }

    fn observation(disk_index: usize, state: usize) -> MetadataDiskObservation {
        MetadataDiskObservation {
            disk_index,
            result: match state {
                0 => Some(Ok(payload(disk_index))),
                1 => Some(Err(DiskError::FileNotFound)),
                2 => Some(Err(DiskError::FileCorrupt)),
                3 => Some(Err(DiskError::DiskNotFound)),
                4 => None,
                _ => panic!("unexpected test state"),
            },
        }
    }

    fn assert_same_reduction(typed: &MetadataQuorumAccumulator, legacy: &MetadataQuorumAccumulator) {
        assert_eq!(typed.early_stop_decision(), legacy.early_stop_decision());
        assert_eq!(typed.version_early_stop_decision(), legacy.version_early_stop_decision());
        assert_eq!(typed.final_miss_reason(), legacy.final_miss_reason());
        assert_eq!(typed.valid_responses, legacy.valid_responses);
        assert_eq!(typed.not_found_responses, legacy.not_found_responses);
        assert_eq!(typed.version_not_found_responses, legacy.version_not_found_responses);
        assert_eq!(typed.ignored_errors, legacy.ignored_errors);
        assert_eq!(typed.hard_errors, legacy.hard_errors);
        assert_eq!(typed.candidate_votes, legacy.candidate_votes);
        assert_eq!(typed.candidate_shard_mask, legacy.candidate_shard_mask);
        assert_eq!(typed.matching_version_votes, legacy.matching_version_votes);
        assert_eq!(typed.delete_marker_votes, legacy.delete_marker_votes);
        assert_eq!(typed.conflicting_metadata, legacy.conflicting_metadata);
        assert_eq!(
            typed.candidate.as_ref().map(SetDisks::file_info_quorum_hash),
            legacy.candidate.as_ref().map(SetDisks::file_info_quorum_hash)
        );
    }

    fn observe_legacy(accumulator: &mut MetadataQuorumAccumulator, observation: &MetadataDiskObservation) {
        match &observation.result {
            None => {}
            Some(Ok(metadata)) => {
                accumulator.observe_file_info_at(observation.disk_index, metadata);
            }
            Some(Err(error)) => accumulator.observe_error(error),
        }
    }

    #[test]
    fn metadata_observation_all_four_slot_states_and_arrival_orders_preserve_reduction() {
        let permutations = (0..4)
            .flat_map(|a| (0..4).filter(move |b| *b != a).map(move |b| (a, b)))
            .flat_map(|(a, b)| (0..4).filter(move |c| *c != a && *c != b).map(move |c| (a, b, c)))
            .map(|(a, b, c)| [a, b, c, 6 - a - b - c])
            .collect::<Vec<_>>();
        assert_eq!(permutations.len(), 24);
        // 5^4 states and all 4! arrivals, both with early-stop enabled and disabled.
        for encoded in 0..625usize {
            let states = [encoded % 5, encoded / 5 % 5, encoded / 25 % 5, encoded / 125 % 5];
            let inputs = std::array::from_fn::<_, 4, _>(|index| observation(index, states[index]));
            for enabled in [false, true] {
                for order in &permutations {
                    let mut typed = MetadataQuorumAccumulator::new(4, 2, enabled);
                    let mut legacy = MetadataQuorumAccumulator::new(4, 2, enabled);
                    for &index in order {
                        typed.observe(&inputs[index]);
                        observe_legacy(&mut legacy, &inputs[index]);
                        assert_same_reduction(&typed, &legacy);
                    }
                    assert_eq!(typed.valid_responses, states.iter().filter(|&&state| state == 0).count());
                    assert_eq!(typed.not_found_responses, states.iter().filter(|&&state| state == 1).count());
                    assert_eq!(typed.hard_errors, states.iter().filter(|&&state| state == 2).count());
                    assert_eq!(typed.ignored_errors, states.iter().filter(|&&state| state == 3).count());
                    let expected_early_stop =
                        enabled && typed.valid_responses >= 3 && !states.iter().any(|&state| state == 1 || state == 2);
                    assert_eq!(
                        typed.early_stop_decision().is_some(),
                        expected_early_stop,
                        "states={states:?}, order={order:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn metadata_observation_mixed_current_identity_arrivals_preserve_selection() {
        let permutations = (0..4)
            .flat_map(|a| (0..4).filter(move |b| *b != a).map(move |b| (a, b)))
            .flat_map(|(a, b)| (0..4).filter(move |c| *c != a && *c != b).map(move |c| (a, b, c)))
            .map(|(a, b, c)| [a, b, c, 6 - a - b - c])
            .collect::<Vec<_>>();
        assert_eq!(permutations.len(), 24);

        for (case, newer_version) in [("newer-current-version", true), ("same-time-different-directory", false)] {
            let metadata = std::array::from_fn::<_, 4, _>(|index| {
                let mut file_info = payload(index);
                file_info.version_id = Some(Uuid::from_u128(if index > 0 && newer_version { 11 } else { 10 }));
                file_info.is_latest = true;
                if index > 0 {
                    file_info.data_dir = Some(Uuid::from_u128(2));
                    if newer_version {
                        file_info.mod_time = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1));
                    }
                }
                assert!(file_info_is_valid_for_metadata(&file_info), "case={case}, disk={index}");
                file_info
            });
            let expected_current = &metadata[1];
            let expected_hash = SetDisks::file_info_quorum_hash(expected_current);
            assert_ne!(SetDisks::file_info_quorum_hash(&metadata[0]), expected_hash);

            for enabled in [false, true] {
                for order in &permutations {
                    let mut slots = std::array::from_fn::<_, 4, _>(|index| observation(index, 4));
                    let mut typed = MetadataQuorumAccumulator::new(4, 2, enabled);
                    let mut legacy = MetadataQuorumAccumulator::new(4, 2, enabled);
                    for slot in &slots {
                        typed.observe(slot);
                        observe_legacy(&mut legacy, slot);
                    }
                    assert_same_reduction(&typed, &legacy);
                    assert_eq!(typed.valid_responses, 0, "pending slots cannot supply votes");

                    let mut old_seen = false;
                    let mut current_votes = 0;
                    for (prefix, &index) in order.iter().enumerate() {
                        slots[index].result = Some(Ok(metadata[index].clone()));
                        typed.observe(&slots[index]);
                        observe_legacy(&mut legacy, &slots[index]);
                        assert_same_reduction(&typed, &legacy);
                        if index == 0 {
                            old_seen = true;
                        } else {
                            current_votes += 1;
                        }

                        // A+B+B must wait for pending B; three B responses may
                        // finish early only before the conflicting A arrives.
                        let expected_decision = if enabled && !old_seen && current_votes == 3 {
                            Some(MetadataEarlyStopDecision {
                                reason: GET_METADATA_EARLY_STOP_REASON_VALID_QUORUM,
                            })
                        } else {
                            None
                        };
                        assert_eq!(
                            typed.early_stop_decision(),
                            expected_decision,
                            "case={case}, enabled={enabled}, order={order:?}, prefix={prefix}"
                        );
                        assert_eq!(typed.valid_responses, prefix + 1);
                        assert_eq!(typed.conflicting_metadata, old_seen && current_votes > 0);
                        assert_eq!(typed.version_early_stop_decision(), None, "current reads do not request a version ID");
                        if expected_decision.is_some() {
                            assert_eq!(
                                SetDisks::file_info_quorum_hash(
                                    typed.candidate.as_ref().expect("three B votes need a candidate")
                                ),
                                expected_hash
                            );
                        }
                    }

                    let completed_metadata = slots
                        .iter()
                        .map(|slot| slot.file_info().expect("every disk must have arrived").clone())
                        .collect::<Vec<_>>();
                    let (_, selected) = SetDisks::select_valid_fileinfo(&vec![None; 4], &completed_metadata, &vec![None; 4], 2)
                        .expect("three matching B disks must select the current identity");
                    assert_eq!(selected.version_id, expected_current.version_id);
                    assert_eq!(selected.mod_time, expected_current.mod_time);
                    assert_eq!(selected.data_dir, expected_current.data_dir);
                    assert_eq!(SetDisks::file_info_quorum_hash(&selected), expected_hash);
                }
            }
        }
    }

    #[test]
    fn metadata_observation_pending_newer_version_and_same_time_different_directory_force_full_wait() {
        let mut accumulator = MetadataQuorumAccumulator::new(4, 2, true);
        for index in 0..2 {
            accumulator.observe(&observation(index, 0));
        }
        accumulator.observe(&observation(2, 4));
        assert_eq!(accumulator.candidate_votes, 2, "an outstanding response cannot supply the deciding vote");
        assert_eq!(accumulator.early_stop_decision(), None);

        let mut newer = payload(2);
        newer.mod_time = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1));
        accumulator.observe(&MetadataDiskObservation {
            disk_index: 2,
            result: Some(Ok(newer)),
        });
        assert!(accumulator.conflicting_metadata);
        assert_eq!(accumulator.early_stop_decision(), None);

        let mut same_time_different_directory = payload(3);
        same_time_different_directory.data_dir = Some(Uuid::from_u128(2));
        accumulator.observe(&MetadataDiskObservation {
            disk_index: 3,
            result: Some(Ok(same_time_different_directory)),
        });
        assert_eq!(accumulator.early_stop_decision(), None);
    }

    #[test]
    fn metadata_observation_duplicate_shard_cannot_supply_a_read_reserve() {
        let mut accumulator = MetadataQuorumAccumulator::new(4, 2, true);
        let first = payload(0);
        for disk_index in 0..3 {
            accumulator.observe(&MetadataDiskObservation {
                disk_index,
                result: Some(Ok(first.clone())),
            });
        }
        assert_eq!(accumulator.candidate_votes, 3);
        assert!(
            !accumulator.candidate_has_read_reserve(),
            "copied erasure indexes cannot supply independent data shards"
        );
    }

    #[test]
    fn metadata_observation_explicit_version_votes_preserve_canonical_spelling() {
        let version = Uuid::from_u128(0xAABB);
        let mut metadata = payload(0);
        metadata.version_id = Some(version);
        for (requested, votes) in [
            (version.to_string(), 1),
            (version.to_string().to_ascii_uppercase(), 0),
            (version.simple().to_string(), 0),
            (format!("urn:uuid:{version}"), 0),
            ("not-a-version".to_string(), 0),
            (Uuid::nil().to_string(), 0),
        ] {
            let mut accumulator = MetadataQuorumAccumulator::new(4, 2, true).with_requested_version_id(&requested);
            assert!(accumulator.can_still_reach_early_stop_with_pending(2));
            accumulator.observe_file_info_at(0, &metadata);
            assert_eq!(accumulator.matching_version_votes, votes);
        }

        let nil = Uuid::nil();
        let mut accumulator = MetadataQuorumAccumulator::new(4, 2, true).with_requested_version_id(&nil.to_string());
        accumulator.observe_file_info_at(0, &metadata);
        assert_eq!(accumulator.matching_version_votes, 0);
        metadata.version_id = Some(nil);
        accumulator.observe_file_info_at(1, &metadata);
        assert_eq!(accumulator.matching_version_votes, 1);
    }

    #[test]
    fn metadata_observation_tracks_maximum_marker_votes_when_the_leader_changes() {
        let mut accumulator = MetadataQuorumAccumulator::new(8, 4, true);
        let first = FileInfo {
            volume: "bucket".to_owned(),
            name: "object".to_owned(),
            deleted: true,
            mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
            ..Default::default()
        };
        let second = FileInfo {
            mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(2)),
            ..first.clone()
        };
        for (marker, expected) in [(&first, 1), (&first, 2), (&second, 2), (&second, 2), (&second, 3)] {
            accumulator.observe_file_info(marker);
            assert_eq!(accumulator.delete_marker_votes, expected);
        }
        assert!(accumulator.conflicting_metadata);
    }

    #[test]
    fn metadata_observation_null_versions_markers_and_invalid_success_keep_their_meaning() {
        let mut null_version = MetadataQuorumAccumulator::new(4, 2, true);
        for index in 0..3 {
            null_version.observe(&observation(index, 0));
        }
        assert!(null_version.early_stop_decision().is_some());
        assert_eq!(null_version.matching_version_votes, 0);

        let mut marker = MetadataQuorumAccumulator::new(4, 2, true);
        for disk_index in 0..3 {
            let metadata = FileInfo {
                volume: "bucket".to_string(),
                name: "object".to_string(),
                deleted: true,
                mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
                ..Default::default()
            };
            assert!(metadata.is_canonical_delete_marker(), "the null marker fixture must reach marker voting");
            marker.observe(&MetadataDiskObservation {
                disk_index,
                result: Some(Ok(metadata)),
            });
        }
        assert_eq!(marker.delete_marker_votes, 3);
        assert!(marker.early_stop_decision().is_some());

        let mut invalid = MetadataQuorumAccumulator::new(4, 2, true);
        invalid.observe(&MetadataDiskObservation {
            disk_index: 0,
            result: Some(Ok(FileInfo::default())),
        });
        assert_eq!(invalid.valid_responses, 0);
        assert_eq!(invalid.hard_errors, 1);
        assert_eq!(invalid.early_stop_decision(), None);
    }

    #[test]
    fn metadata_quorum_intersection_holds_across_all_supported_erasure_geometries() {
        for total_disks in 1..=16 {
            for default_parity_count in 0..=(total_disks / 2) {
                super::metadata_quorum_verification::assert_quorum_intersection(total_disks, default_parity_count);
            }
        }
    }
}

#[cfg(test)]
mod absence_cutoff_tests {
    use super::*;
    use crate::set_disk::SetDisks;
    use crate::set_disk::metadata::MetadataQuorumFailure;
    use rustfs_filemeta::TRANSITION_COMPLETE;
    use time::OffsetDateTime;

    /// One drive's answer to a metadata read, or `Pending` for a slot the
    /// legacy adapter leaves as a default `FileInfo` with no error. After a
    /// cutoff the adapter reports unanswered slots as `Timeout`; the corpus
    /// also keeps the no-error encoding, which the reducer counts as a reply.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    enum Reply {
        NotFound,
        VersionNotFound,
        VolumeNotFound,
        Offline,
        Faulty,
        Timeout,
        Corrupt,
        /// A live version written with the set's default parity.
        Object,
        /// A live version with `data == parity`, the largest parity a layout
        /// can carry and the smallest read quorum (`total / 2`).
        HalfParityObject,
        DeleteMarker,
        /// A transitioned version, whose metadata quorum is a simple majority.
        Transitioned,
        Pending,
    }

    const ALL: [Reply; 12] = [
        Reply::NotFound,
        Reply::VersionNotFound,
        Reply::VolumeNotFound,
        Reply::Offline,
        Reply::Faulty,
        Reply::Timeout,
        Reply::Corrupt,
        Reply::Object,
        Reply::HalfParityObject,
        Reply::DeleteMarker,
        Reply::Transitioned,
        Reply::Pending,
    ];

    /// Geometries covering the production 10+2 sets, other parities on 12
    /// drives, wider and narrower sets, odd sets and parity-0 sets.
    const GEOMETRIES: [(usize, usize); 11] = [
        (12, 2),
        (12, 3),
        (12, 4),
        (12, 6),
        (16, 4),
        (4, 2),
        (5, 2),
        (6, 3),
        (2, 1),
        (1, 0),
        (3, 0),
    ];

    fn object(disk_index: usize, total: usize, parity: usize) -> FileInfo {
        let mut metadata = FileInfo::new("object", total - parity, parity);
        metadata.volume = "bucket".to_string();
        metadata.name = "object".to_string();
        metadata.version_id = Some(Uuid::from_u128(7));
        metadata.size = 1;
        metadata.mod_time = Some(OffsetDateTime::UNIX_EPOCH);
        metadata.data_dir = Some(Uuid::from_u128(1));
        metadata.erasure.index = metadata.erasure.distribution[disk_index];
        metadata.metadata.insert("etag".to_string(), "etag".to_string());
        metadata.add_object_part(1, "etag".to_string(), 1, None, 1, None, None);
        assert!(file_info_is_valid_for_metadata(&metadata), "the corpus needs a valid payload");
        metadata
    }

    fn build(replies: &[Reply], default_parity: usize) -> (Vec<FileInfo>, Vec<Option<DiskError>>) {
        let total = replies.len();
        let (parts, errs): (Vec<FileInfo>, Vec<Option<DiskError>>) = replies
            .iter()
            .enumerate()
            .map(|(index, reply)| match reply {
                Reply::NotFound => (FileInfo::default(), Some(DiskError::FileNotFound)),
                Reply::VersionNotFound => (FileInfo::default(), Some(DiskError::FileVersionNotFound)),
                Reply::VolumeNotFound => (FileInfo::default(), Some(DiskError::VolumeNotFound)),
                Reply::Offline => (FileInfo::default(), Some(DiskError::DiskNotFound)),
                Reply::Faulty => (FileInfo::default(), Some(DiskError::FaultyDisk)),
                Reply::Timeout => (FileInfo::default(), Some(DiskError::Timeout)),
                Reply::Corrupt => (FileInfo::default(), Some(DiskError::FileCorrupt)),
                Reply::Object => (object(index, total, default_parity), None),
                Reply::HalfParityObject => (object(index, total, total / 2), None),
                Reply::DeleteMarker => (
                    FileInfo {
                        volume: "bucket".to_string(),
                        name: "object".to_string(),
                        version_id: Some(Uuid::from_u128(8)),
                        deleted: true,
                        mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
                        ..Default::default()
                    },
                    None,
                ),
                Reply::Transitioned => {
                    let mut metadata = object(index, total, default_parity);
                    metadata.transition_status = TRANSITION_COMPLETE.to_string();
                    metadata.transition_tier = "tier".to_string();
                    metadata.transitioned_objname = "remote".to_string();
                    (metadata, None)
                }
                Reply::Pending => (FileInfo::default(), None),
            })
            .unzip();
        for (reply, part) in replies.iter().zip(&parts) {
            match reply {
                Reply::DeleteMarker => assert!(part.is_canonical_delete_marker(), "the corpus needs a canonical marker"),
                Reply::Object | Reply::HalfParityObject | Reply::Transitioned => {
                    assert!(file_info_is_valid_for_metadata(part), "the corpus needs a valid version")
                }
                _ => {}
            }
        }
        (parts, errs)
    }

    /// Every multiset of `len` replies drawn from `choices`. The reducer only
    /// counts replies, so one ordering per multiset covers every arrival order.
    fn multisets(choices: &[Reply], len: usize) -> Vec<Vec<Reply>> {
        if len == 0 {
            return vec![Vec::new()];
        }
        let Some((&first, rest)) = choices.split_first() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for count in (0..=len).rev() {
            for mut tail in multisets(rest, len - count) {
                let mut head = vec![first; count];
                head.append(&mut tail);
                out.push(head);
            }
        }
        out
    }

    fn reduced_absence(replies: &[Reply], default_parity: usize) -> Option<DiskError> {
        let (parts, errs) = build(replies, default_parity);
        match SetDisks::evaluate_object_quorum(&parts, &errs, default_parity) {
            Err(MetadataQuorumFailure::Absent(error) | MetadataQuorumFailure::DiskReplies(error))
                if matches!(error, DiskError::FileNotFound | DiskError::FileVersionNotFound) =>
            {
                Some(error)
            }
            _ => None,
        }
    }

    fn tally(replies: &[Reply]) -> MetadataAbsenceTally {
        let mut tally = MetadataAbsenceTally::default();
        for (_, errs) in replies.iter().map(|reply| build(std::slice::from_ref(reply), 0)) {
            if let Some(Some(error)) = errs.first() {
                tally.observe(error);
            }
        }
        tally
    }

    #[test]
    fn versioned_put_mixed_peer_failure_does_not_discard_four_real_misses() {
        let mut replies = [Reply::NotFound; 6];
        replies[4] = Reply::Faulty;
        replies[5] = Reply::Timeout;
        assert_eq!(reduced_absence(&replies, 3), Some(DiskError::FileNotFound));
        let (_, errors) = build(&replies, 3);
        let mut slots: Vec<_> = errors
            .into_iter()
            .enumerate()
            .map(|(disk_index, error)| MetadataDiskObservation {
                disk_index,
                result: error.map(Err),
            })
            .collect();
        // A peer's two drives can transition to Faulty at different times.
        // Neither its cached health nor a transport error is an absence vote.
        for error in [DiskError::Timeout, DiskError::RemoteClientUnavailable("offline".into())] {
            slots[5].result = Some(Err(error));
            slots[3].result = Some(Err(DiskError::FileNotFound));
            assert!(versioned_put_absence(&slots, 3));
            slots[3].result = Some(Err(DiskError::FaultyDisk));
            assert!(!versioned_put_absence(&slots, 3));
        }
    }

    #[test]
    fn versioned_put_absence_requires_decisive_misses_and_rejects_late_evidence() {
        let mut slots: Vec<_> = (0..6)
            .map(|disk_index| MetadataDiskObservation {
                disk_index,
                result: (disk_index < 4).then_some(Err(DiskError::FileNotFound)),
            })
            .collect();
        assert!(versioned_put_absence(&slots, 3));
        slots[4].result = Some(Err(DiskError::Timeout));
        slots[5].result = Some(Err(DiskError::RemoteClientUnavailable("disconnected".into())));
        assert!(versioned_put_absence(&slots, 3));
        assert!(!versioned_put_absence(&slots, 1), "the configured read quorum is five");
        assert!(!versioned_put_absence(&slots, 0), "zero parity requires every drive");
        slots[3].result = None;
        assert!(!versioned_put_absence(&slots, 3), "three misses still permit a readable head");
        slots[3].result = Some(Err(DiskError::FileNotFound));

        for late in [
            Reply::Object,
            Reply::DeleteMarker,
            Reply::Transitioned,
            Reply::Corrupt,
            Reply::VersionNotFound,
            Reply::VolumeNotFound,
        ] {
            let mut replies = [Reply::NotFound; 6];
            replies[4] = Reply::Timeout;
            replies[5] = late;
            let (mut parts, mut errors) = build(&replies, 3);
            let part = parts.pop().expect("late disk metadata");
            slots[5].result = Some(errors.pop().expect("late disk error").map_or(Ok(part), Err));
            assert!(!versioned_put_absence(&slots, 3), "late response: {late:?}");
        }
    }

    #[test]
    fn decided_absence_quorum_is_a_strict_majority_or_every_drive_without_parity() {
        let expected = [7, 7, 7, 7, 9, 3, 3, 4, 2, 1, 3];
        for (&(total, parity), expected) in GEOMETRIES.iter().zip(expected) {
            assert_eq!(decided_absence_quorum(total, parity), expected, "total={total} parity={parity}");
        }
        assert!(!MetadataAbsenceTally::default().is_decided(0, 0, false));
    }

    /// The early answer equals the full-wait answer: once the tally is decided,
    /// the reducer returns the same absence for every combination of replies
    /// from the drives still outstanding (including drives that never answer,
    /// time out, error, or hold a live version, delete marker or transitioned
    /// version), and for the state the fan-out actually returns with those
    /// drives left pending. A latest-version read never sees
    /// `FileVersionNotFound`: `xl.meta` decoding returns it only for a
    /// requested version.
    #[test]
    fn decided_absence_matches_the_full_reduction_for_every_outstanding_reply() {
        let mut checked = 0usize;
        for (total, parity) in GEOMETRIES {
            let quorum = decided_absence_quorum(total, parity);
            for exact_version in [false, true] {
                let choices: Vec<Reply> = ALL
                    .into_iter()
                    .filter(|reply| exact_version || *reply != Reply::VersionNotFound)
                    .collect();
                for (dominant, expected) in [
                    (Reply::NotFound, DiskError::FileNotFound),
                    (Reply::VersionNotFound, DiskError::FileVersionNotFound),
                ] {
                    if !exact_version && dominant == Reply::VersionNotFound {
                        continue;
                    }
                    let seen = vec![dominant; quorum];
                    assert!(
                        !tally(&seen[1..]).is_decided(total, parity, exact_version),
                        "one reply short of the quorum must not decide: total={total} parity={parity}"
                    );
                    let decided = tally(&seen).is_decided(total, parity, exact_version);
                    if exact_version && dominant == Reply::NotFound {
                        assert!(!decided, "an exact-version read can still collect FileVersionNotFound");
                        continue;
                    }
                    assert!(decided, "total={total} parity={parity} exact_version={exact_version}");
                    for rest in multisets(&choices, total - quorum) {
                        let mut replies = seen.clone();
                        replies.extend_from_slice(&rest);
                        assert_eq!(
                            reduced_absence(&replies, parity),
                            Some(expected.clone()),
                            "total={total} parity={parity} exact_version={exact_version} replies={replies:?}"
                        );
                        checked += 1;
                    }
                }
            }
        }
        assert!(checked > 10_000, "the corpus must cover the outstanding replies, checked {checked}");
    }

    /// The quorum cannot be lowered: one absence short of it, some combination
    /// of outstanding replies changes today's answer.
    #[test]
    fn one_absence_below_the_decided_quorum_leaves_the_answer_open() {
        for (total, parity) in GEOMETRIES {
            let quorum = decided_absence_quorum(total, parity);
            let choices: Vec<Reply> = ALL.into_iter().filter(|reply| *reply != Reply::VersionNotFound).collect();
            let counterexample = multisets(&choices, total - (quorum - 1)).into_iter().find(|rest| {
                let mut replies = vec![Reply::NotFound; quorum - 1];
                replies.extend_from_slice(rest);
                reduced_absence(&replies, parity) != Some(DiskError::FileNotFound)
            });
            assert!(counterexample.is_some(), "total={total} parity={parity}");
        }
    }

    /// Parity + 1 absences (3 of 12 at EC 10+2) prove only that a default-parity
    /// live version cannot be read; today's reducer still answers otherwise.
    #[test]
    fn parity_plus_one_absences_do_not_decide_a_ten_plus_two_set() {
        let with = |others: Reply, absent: usize| {
            let mut replies = vec![Reply::NotFound; absent];
            replies.resize(12, others);
            let (parts, errs) = build(&replies, 2);
            SetDisks::evaluate_object_quorum(&parts, &errs, 2)
        };
        // Nine drives that time out make the lookup fail rather than miss.
        assert!(matches!(
            with(Reply::Timeout, 3),
            Err(MetadataQuorumFailure::DiskReplies(DiskError::Timeout))
        ));
        // A transitioned version needs only a metadata majority.
        assert!(with(Reply::Transitioned, 3).is_ok());
        // A delete marker needs half the set.
        assert!(with(Reply::DeleteMarker, 6).is_ok());
        assert!(with(Reply::HalfParityObject, 6).is_ok());
    }

    #[test]
    fn volume_not_found_never_decides() {
        let mut tally = MetadataAbsenceTally::default();
        for _ in 0..12 {
            tally.observe(&DiskError::VolumeNotFound);
            tally.observe(&DiskError::Timeout);
            tally.observe(&DiskError::DiskNotFound);
        }
        assert!(!tally.is_decided(12, 2, false));
        assert!(!tally.is_decided(12, 2, true));
    }
}

#[cfg(any(test, kani))]
mod metadata_quorum_verification {
    use super::MetadataQuorumAccumulator;

    pub(super) fn assert_quorum_intersection(total_disks: usize, default_parity_count: usize) {
        let accumulator = MetadataQuorumAccumulator::new(total_disks, default_parity_count, true);
        let read_quorum = total_disks - default_parity_count;
        let write_quorum = accumulator.default_write_quorum();
        let missing_quorum = accumulator.missing_response_quorum();

        assert!((1..=total_disks).contains(&read_quorum));
        assert!((1..=total_disks).contains(&write_quorum));
        assert!(read_quorum + write_quorum > total_disks);
        assert!(write_quorum + write_quorum > total_disks);
        assert!((1..=total_disks).contains(&missing_quorum));
        assert!(missing_quorum + write_quorum >= total_disks);
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::metadata_quorum_verification;

    #[kani::proof]
    fn verify_metadata_quorum_accumulator_write_and_read_intersection() {
        let total_disks: usize = kani::any();
        let default_parity_count: usize = kani::any();
        kani::assume(total_disks >= 1 && total_disks <= 16);
        kani::assume(default_parity_count <= total_disks / 2);
        metadata_quorum_verification::assert_quorum_intersection(total_disks, default_parity_count);
    }
}
