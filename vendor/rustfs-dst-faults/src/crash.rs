// Copyright 2026 RustFS Team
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

//! Deterministic commit crash-point registry mirroring RustFS's
//! `crates/ecstore/src/crash_inject.rs`.
//!
//! Arming a [`CrashPoint`] for a given `(point, key)` causes the simulated
//! storage commit sequence to abort immediately **without rollback** and drop
//! un-fsynced page-cache state on the affected drive(s), testing the
//! "old-or-new-never-mixed" durability invariant.

use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

/// Named crash windows inside RustFS's erasure-coded commit sequences.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum CrashPoint {
    /// After data shard rename into destination, before `xl.meta.bkp` is written (pre-commit).
    RenameAfterDataRename,
    /// After `xl.meta.bkp` is durable, immediately before atomic `xl.meta` commit rename (pre-commit).
    RenameAfterBackupBeforeMetaCommit,
    /// After `xl.meta` commit rename lands, before final `fsync_dir` durability barrier (post-commit).
    RenameAfterMetaCommit,
    /// After replacement `xl.meta` is staged in `.rustfs.sys/tmp`, before commit rename (pre-commit).
    MetaWriteAfterTmpBeforeRename,
    /// Multipart commit: after parts are staged and locked, before `rename_data` commit (pre-commit).
    MultipartBeforeCommitRename,
    /// Multipart commit: after `rename_data` succeeds, before stale part cleanup (post-commit).
    MultipartAfterCommitBeforeCleanup,
    /// Durable append: after bytes are written to the segment file, before the file sync.
    AppendAfterWriteBeforeFsync,
}

impl CrashPoint {
    /// Return every crash point variant in canonical order for exhaustive matrix testing.
    pub const ALL: [CrashPoint; 7] = [
        CrashPoint::RenameAfterDataRename,
        CrashPoint::RenameAfterBackupBeforeMetaCommit,
        CrashPoint::RenameAfterMetaCommit,
        CrashPoint::MetaWriteAfterTmpBeforeRename,
        CrashPoint::MultipartBeforeCommitRename,
        CrashPoint::MultipartAfterCommitBeforeCleanup,
        CrashPoint::AppendAfterWriteBeforeFsync,
    ];
}

type ArmedEntry = (CrashPoint, String, Option<(String, usize)>);

/// Keyed crash-point registry shared by a simulated cluster.
#[derive(Clone, Debug, Default)]
pub struct CrashRegistry {
    armed: Arc<Mutex<BTreeSet<ArmedEntry>>>,
}

impl CrashRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Arm a one-shot crash at `(point, key)` on the first matching drive.
    pub fn arm(&self, point: CrashPoint, key: impl Into<String>) {
        let mut guard = self.armed.lock().expect("CrashRegistry lock poisoned");
        guard.insert((point, key.into(), None));
    }

    /// Arm a one-shot crash at `(point, key)` specifically targeting `(node_id, drive_idx)`.
    pub fn arm_on_drive(&self, point: CrashPoint, key: impl Into<String>, node_id: impl Into<String>, drive_idx: usize) {
        let mut guard = self.armed.lock().expect("CrashRegistry lock poisoned");
        guard.insert((point, key.into(), Some((node_id.into(), drive_idx))));
    }

    /// Check and consume a wildcard armed crash point for `(point, key)`.
    pub fn take_if_armed(&self, point: CrashPoint, key: &str) -> bool {
        let mut guard = self.armed.lock().expect("CrashRegistry lock poisoned");
        guard.remove(&(point, key.to_string(), None))
    }

    /// Check and consume an armed crash point matching either the specific
    /// `(node_id, drive_idx)` or a wildcard arm for `(point, key)`.
    pub fn take_if_armed_on_drive(&self, point: CrashPoint, key: &str, node_id: &str, drive_idx: usize) -> bool {
        let mut guard = self.armed.lock().expect("CrashRegistry lock poisoned");
        guard.remove(&(point, key.to_string(), Some((node_id.to_string(), drive_idx))))
            || guard.remove(&(point, key.to_string(), None))
    }

    /// Disarm all crash points.
    pub fn clear(&self) {
        let mut guard = self.armed.lock().expect("CrashRegistry lock poisoned");
        guard.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn drive_specific_crash_arm_targets_only_selected_drive() {
        let reg = CrashRegistry::new();
        reg.arm_on_drive(CrashPoint::RenameAfterMetaCommit, "bkt/k", "n3", 2);

        assert!(!reg.take_if_armed_on_drive(CrashPoint::RenameAfterMetaCommit, "bkt/k", "n1", 0));
        assert!(!reg.take_if_armed_on_drive(CrashPoint::RenameAfterMetaCommit, "bkt/k", "n3", 1));
        assert!(reg.take_if_armed_on_drive(CrashPoint::RenameAfterMetaCommit, "bkt/k", "n3", 2));
        // One-shot: second call on the same drive does not fire again.
        assert!(!reg.take_if_armed_on_drive(CrashPoint::RenameAfterMetaCommit, "bkt/k", "n3", 2));
    }
}
