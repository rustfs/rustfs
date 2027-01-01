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

use serde::{Deserialize, Serialize};

pub type HealItemType = String;

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HealDriveInfo {
    pub uuid: String,
    pub endpoint: String,
    pub state: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Infos {
    #[serde(rename = "drives")]
    pub drives: Vec<HealDriveInfo>,
}

/// String form of `DriveState::Ok` as recorded in `HealDriveInfo::state`
/// (this crate stores drive states as strings and does not depend on the
/// enum's crate).
const DRIVE_STATE_OK: &str = "ok";

/// Node-local delete recovery hints at the time of a scanner status request.
/// The retry counts describe queued work. Discovery can still find more records.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteRecoveryRuntimeStatus {
    /// Distinct keys queued or in flight, including retries.
    pub pending_keys: usize,
    pub in_flight: usize,
    pub missing_quorum_waiters: usize,
    pub blocked: usize,
    pub corrupt: usize,
    pub failed: usize,
    pub rescan_pending: bool,
}

/// Inspection of all discovered transactions for one exact object in an erasure set.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteResidueInspection {
    pub bucket: String,
    pub object: String,
    pub pool: usize,
    pub set: usize,
    pub incarnation: String,
    pub complete: bool,
    pub reason: String,
    pub participants: Vec<DeleteResidueParticipant>,
    pub transactions: Vec<DeleteResidueTransaction>,
    /// Present only when all participants permit a fresh discard of legacy residue.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fingerprint: Option<String>,
    /// Number of transaction groups discarded by this request.
    pub reclaimed: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteResidueParticipant {
    pub slot: usize,
    pub disk_id: Option<String>,
    pub discovery: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteResidueTransaction {
    pub id: String,
    pub copies: Vec<DeleteResidueCopy>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeleteResidueCopy {
    pub slot: usize,
    pub state: String,
    pub current_metadata_present: Option<bool>,
    pub backup_present: Option<bool>,
    pub journal_present: Option<bool>,
    pub fingerprint: Option<String>,
}

/// Unresolved delete recovery work, independent of ordinary object healing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeleteRecoveryStatus {
    pub pending: usize,
    pub blocked: usize,
    pub failed: usize,
    /// Local observation for the coordinator. Keep the legacy item wire shape unchanged.
    #[serde(skip)]
    pub dry_run_discovered: Option<usize>,
}

impl DeleteRecoveryStatus {
    pub fn has_unresolved(&self) -> bool {
        self.pending != 0 || self.blocked != 0 || self.failed != 0
    }
}

/// Local scheduling evidence only. A missing observation keeps set-level backoff.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ReadQuorumFailureScope {
    #[default]
    Unknown,
    Object,
    ErasureSet,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct HealResultItem {
    #[serde(skip)]
    pub read_quorum_failure_scope: ReadQuorumFailureScope,
    /// Only the coordinator's authenticated full scan may set this. Transported
    /// or old-peer results default to unproven and cannot advance heal receipts.
    #[serde(skip)]
    pub integrity_verified: bool,
    /// Storage-owner proof that a protected missing shard was reconstructed and
    /// committed. This is intentionally in-process only and does not certify a
    /// healthy or unchanged object.
    #[serde(skip)]
    pub repair_verified: bool,
    /// Storage-owner proof that the selected version/marker has authoritative
    /// metadata from read quorum. This is weaker than payload integrity proof
    /// and is intentionally in-process only.
    #[serde(skip)]
    pub metadata_verified: bool,
    /// Incarnation stamped on every replica of the exact healthy delete marker.
    /// This proof is local to storage and cannot be supplied by a peer result.
    #[serde(skip)]
    pub verified_delete_marker_incarnation: Option<[u8; 16]>,
    /// Storage-owner proof that metadata or a delete marker was committed by
    /// this heal. This is intentionally in-process only.
    #[serde(skip)]
    pub metadata_repair_verified: bool,
    /// Storage-owner observation that canonical metadata has no independent
    /// payload identity commitment. This alone does not authorize MRF pause.
    #[serde(skip)]
    pub legacy_identity_unverified: bool,
    #[serde(rename = "resultId")]
    pub result_index: usize,
    #[serde(rename = "type")]
    pub heal_item_type: HealItemType,
    #[serde(rename = "bucket")]
    pub bucket: String,
    #[serde(rename = "object")]
    pub object: String,
    #[serde(rename = "versionId")]
    pub version_id: String,
    /// Exact version selected by the storage owner, including the nil UUID.
    /// Wire-decoded and legacy results cannot supply this in-process proof.
    #[serde(skip)]
    pub resolved_version_id: Option<[u8; 16]>,
    /// Data directory selected from quorum metadata during storage execution.
    /// This is an in-process observation, not a lock or final-identity proof.
    #[serde(skip)]
    pub quorum_selected_data_dir: Option<[u8; 16]>,
    #[serde(rename = "detail")]
    pub detail: String,
    #[serde(default, rename = "deleteRecovery", skip_serializing_if = "Option::is_none")]
    pub delete_recovery: Option<DeleteRecoveryStatus>,
    #[serde(rename = "parityBlocks")]
    pub parity_blocks: usize,
    #[serde(rename = "dataBlocks")]
    pub data_blocks: usize,
    #[serde(rename = "diskCount")]
    pub disk_count: usize,
    #[serde(rename = "setCount")]
    pub set_count: usize,
    #[serde(rename = "before")]
    pub before: Infos,
    #[serde(rename = "after")]
    pub after: Infos,
    #[serde(rename = "objectSize")]
    pub object_size: usize,
}

impl HealResultItem {
    /// Number of drives this heal repaired: pairwise `before`/`after` state
    /// transitions to ok (issue #5863). `None` when the result carries no
    /// aligned drive data (e.g. remote bucket results) — not the same as zero.
    pub fn drives_healed(&self) -> Option<usize> {
        if self.after.drives.is_empty() || self.before.drives.len() != self.after.drives.len() {
            return None;
        }
        Some(
            self.before
                .drives
                .iter()
                .zip(&self.after.drives)
                .filter(|(before, after)| before.state != after.state && after.state == DRIVE_STATE_OK)
                .count(),
        )
    }

    /// Drives consulted, or `None` when the result has no drive entries.
    pub fn drives_reported(&self) -> Option<usize> {
        if self.after.drives.is_empty() {
            None
        } else {
            Some(self.after.drives.len())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_quorum_failure_scope_stays_local() {
        let item = HealResultItem {
            read_quorum_failure_scope: ReadQuorumFailureScope::Object,
            ..Default::default()
        };
        let json = serde_json::to_value(item).expect("serialize local result");
        assert_eq!(json, serde_json::to_value(HealResultItem::default()).expect("default wire result"));
        let decoded: HealResultItem = serde_json::from_value(json).expect("decode without scheduling hint");
        assert_eq!(decoded.read_quorum_failure_scope, ReadQuorumFailureScope::Unknown);
    }

    #[test]
    fn delete_recovery_status_preserves_partial_results_and_legacy_shape() {
        let legacy = serde_json::to_value(HealResultItem::default()).expect("serialize legacy result");
        assert!(legacy.get("deleteRecovery").is_none());
        let decoded: HealResultItem = serde_json::from_value(legacy).expect("decode result without recovery status");
        assert!(decoded.delete_recovery.is_none());
        for status in [
            DeleteRecoveryStatus {
                pending: 1,
                ..Default::default()
            },
            DeleteRecoveryStatus {
                blocked: 1,
                ..Default::default()
            },
            DeleteRecoveryStatus {
                failed: 1,
                ..Default::default()
            },
        ] {
            let item = HealResultItem {
                delete_recovery: Some(status),
                ..Default::default()
            };
            let wire = serde_json::to_value(item).expect("serialize recovery status");
            let decoded: HealResultItem = serde_json::from_value(wire).expect("decode recovery status");
            assert_eq!(decoded.delete_recovery, Some(status));
            assert!(status.has_unresolved());
        }
        assert!(!DeleteRecoveryStatus::default().has_unresolved());
    }

    #[test]
    fn resolved_heal_version_is_not_wire_proof() {
        let item = HealResultItem {
            resolved_version_id: Some([0; 16]),
            quorum_selected_data_dir: Some([1; 16]),
            legacy_identity_unverified: true,
            ..Default::default()
        };
        let mut wire = serde_json::to_value(&item).expect("heal result should serialize");
        assert!(wire.get("resolved_version_id").is_none());
        assert!(wire.get("resolvedVersionId").is_none());
        assert!(wire.get("quorum_selected_data_dir").is_none());
        assert!(wire.get("quorumSelectedDataDir").is_none());
        assert!(wire.get("repair_verified").is_none());
        assert!(wire.get("repairVerified").is_none());
        assert!(wire.get("metadata_verified").is_none());
        assert!(wire.get("metadataVerified").is_none());
        assert!(wire.get("metadata_repair_verified").is_none());
        assert!(wire.get("metadataRepairVerified").is_none());
        assert!(wire.get("legacy_identity_unverified").is_none());
        assert!(wire.get("legacyIdentityUnverified").is_none());
        wire["legacy_identity_unverified"] = serde_json::json!(true);
        wire["legacyIdentityUnverified"] = serde_json::json!(true);
        wire["resolved_version_id"] = serde_json::json!(vec![0; 16]);
        wire["quorum_selected_data_dir"] = serde_json::json!(vec![1; 16]);
        wire["quorumSelectedDataDir"] = serde_json::json!(vec![1; 16]);
        let decoded: HealResultItem = serde_json::from_value(wire).expect("legacy wire shape should remain readable");
        assert_eq!(decoded.resolved_version_id, None, "wire input cannot supply owner proof");
        assert_eq!(decoded.quorum_selected_data_dir, None, "wire input cannot supply the local observation");
        assert!(!decoded.legacy_identity_unverified, "wire input cannot supply owner classification");
    }

    fn drive(state: &str) -> HealDriveInfo {
        HealDriveInfo {
            uuid: String::new(),
            endpoint: String::new(),
            state: state.to_string(),
        }
    }

    #[test]
    fn drives_healed_counts_transitions_to_ok_not_consulted_drives() {
        let mut item = HealResultItem::default();
        item.before.drives = vec![drive("ok"), drive("missing"), drive("corrupt"), drive("offline")];
        item.after.drives = vec![drive("ok"), drive("ok"), drive("ok"), drive("offline")];
        // 4 drives consulted, 2 repaired (missing->ok, corrupt->ok); the
        // already-ok drive and the still-offline drive are not repairs.
        assert_eq!(item.drives_healed(), Some(2));
        assert_eq!(item.drives_reported(), Some(4));

        let mut noop = HealResultItem::default();
        noop.before.drives = vec![drive("ok"); 12];
        noop.after.drives = vec![drive("ok"); 12];
        assert_eq!(noop.drives_healed(), Some(0));
    }

    #[test]
    fn drives_healed_reports_unknown_not_zero_without_drive_data() {
        // Empty successful remote result (RemotePeerS3Client::heal_bucket
        // default) is "unknown", never a definitive zero.
        let remote = HealResultItem::default();
        assert_eq!(remote.drives_healed(), None);
        assert_eq!(remote.drives_reported(), None);

        // A local missing -> ok result keeps its real count.
        let mut local = HealResultItem::default();
        local.before.drives = vec![drive("ok"), drive("missing")];
        local.after.drives = vec![drive("ok"), drive("ok")];
        assert_eq!(local.drives_healed(), Some(1));

        // Misaligned arrays cannot be paired: also unknown.
        let mut misaligned = HealResultItem::default();
        misaligned.before.drives = vec![drive("missing")];
        misaligned.after.drives = vec![drive("ok"), drive("ok")];
        assert_eq!(misaligned.drives_healed(), None);
    }
}
