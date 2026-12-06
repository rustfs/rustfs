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

//! Fleet capability protocol bitsets, persistent ledger schema, tri-state operator
//! overrides, and lock-free runtime snapshot (`rustfs/backlog#3444`).
//!
//! This module defines the foundational data model and validation invariants shared
//! across fresh-cluster bootstrap, rolling-upgrade peer convergence, and runtime
//! capability reads. Every persisted manifest parser and transition validator fails
//! closed on unknown schema versions, corrupt fields, non-monotonic format watermarks,
//! or unmet reader floors.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::ops::{BitAnd, BitAndAssign, BitOr, BitOrAssign};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

/// Metadata object path stored under `.rustfs.sys/` (`RUSTFS_META_BUCKET`).
pub const CLUSTER_CAPABILITIES_META_PATH: &str = "cluster-capabilities.json";

/// Current persisted manifest schema version. Unknown versions fail closed.
pub const CLUSTER_CAPABILITIES_SCHEMA_VERSION: u32 = 1;

// Group A: write-format and protocol capability bits (eligible for fleet convergence).

/// Peer supports reading, verifying, and healing independent shard integrity commitments.
pub const CAP_SHARD_INTEGRITY_READ_REPAIR_V1: u64 = 1 << 0;
/// Cluster activates writing independent shard integrity commitments (A1).
pub const CAP_SHARD_INTEGRITY_WRITE_V1: u64 = 1 << 1;
/// Peer supports reading encrypted multipart `0x03` per-segment random nonce frames.
pub const CAP_MULTIPART_SEGMENT_NONCE_READ_V1: u64 = 1 << 2;
/// Cluster activates writing encrypted multipart `0x03` per-segment random nonce frames (A2).
pub const CAP_MULTIPART_SEGMENT_NONCE_WRITE_V1: u64 = 1 << 3;
/// Peer supports unwrapping `CONTEXT_BINDING_AAD_V1` DEK envelopes and monotonic rewrap.
pub const CAP_KMS_ENVELOPE_AAD_READ_V1: u64 = 1 << 4;
/// Cluster activates Local and Vault KV2 DEK envelope AAD writes (A3).
pub const CAP_KMS_ENVELOPE_AAD_WRITE_V1: u64 = 1 << 5;
/// Peer signs canonical body digests on mutating disk RPCs and `put_file_v1` transfers.
pub const CAP_RPC_BODY_DIGEST_SIGN_V1: u64 = 1 << 6;
/// Cluster enforces strict internode RPC body-digest and `put_file_auth` verification (A4, reversible).
pub const CAP_RPC_BODY_DIGEST_STRICT_V1: u64 = 1 << 7;

// Group B: fresh-cluster security posture bits (never auto-flipped by peer version alone on upgrade).

/// Fresh cluster disables pre-`1.0.0-alpha.91` reused-part legacy nonce fallback (B2).
pub const CAP_POLICY_DISABLE_LEGACY_NONCE_FALLBACK: u64 = 1 << 16;
/// Fresh cluster enforces strict bucket configuration parsing (B3).
pub const CAP_POLICY_BUCKET_CONFIG_PARSE_STRICT: u64 = 1 << 17;
/// Reserved policy bit for enforcing per-key SSE-KMS IAM authorization (B1).
pub const CAP_POLICY_KMS_ENFORCE_SSE_KEY_POLICY: u64 = 1 << 18;

/// Mask of irreversible on-disk format write bits (A1, A2, A3).
///
/// `CAP_RPC_BODY_DIGEST_STRICT_V1` (A4) is intentionally excluded because it is a
/// reversible transport strictness gate that does not alter on-disk formats.
pub const PERSISTENT_FORMAT_WRITE_MASK: u64 =
    CAP_SHARD_INTEGRITY_WRITE_V1 | CAP_MULTIPART_SEGMENT_NONCE_WRITE_V1 | CAP_KMS_ENVELOPE_AAD_WRITE_V1;

/// Default activated capability bits for a fresh `1.1.0+` cluster bootstrap
/// (A1–A4 write/strict gates plus B2 and B3 fresh security defaults; B1 stays unset).
pub const FRESH_DEFAULT_ACTIVATED_MASK: u64 = PERSISTENT_FORMAT_WRITE_MASK
    | CAP_RPC_BODY_DIGEST_STRICT_V1
    | CAP_POLICY_DISABLE_LEGACY_NONCE_FALLBACK
    | CAP_POLICY_BUCKET_CONFIG_PARSE_STRICT;

/// Mask of read/sign capabilities unconditionally supported by this binary.
pub const LOCAL_SUPPORTED_READER_MASK: u64 = CAP_SHARD_INTEGRITY_READ_REPAIR_V1
    | CAP_MULTIPART_SEGMENT_NONCE_READ_V1
    | CAP_KMS_ENVELOPE_AAD_READ_V1
    | CAP_RPC_BODY_DIGEST_SIGN_V1;

/// Mask of all v1 bits valid inside `ClusterCapabilityManifest::activated_bits`.
pub const ACTIVATABLE_V1_MASK: u64 = PERSISTENT_FORMAT_WRITE_MASK
    | CAP_RPC_BODY_DIGEST_STRICT_V1
    | CAP_POLICY_DISABLE_LEGACY_NONCE_FALLBACK
    | CAP_POLICY_BUCKET_CONFIG_PARSE_STRICT
    | CAP_POLICY_KMS_ENFORCE_SSE_KEY_POLICY;

/// Mask of all defined v1 capability bits.
pub const KNOWN_V1_MASK: u64 = LOCAL_SUPPORTED_READER_MASK | ACTIVATABLE_V1_MASK;

/// Bitset wrapper for fleet-level data-format, transport, and security-policy capabilities.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[repr(transparent)]
#[serde(transparent)]
pub struct CapabilityBits(u64);

impl CapabilityBits {
    /// Empty bitset (all capabilities inactive).
    pub const EMPTY: Self = Self(0);

    pub const SHARD_INTEGRITY_READ_REPAIR_V1: Self = Self(CAP_SHARD_INTEGRITY_READ_REPAIR_V1);
    pub const SHARD_INTEGRITY_WRITE_V1: Self = Self(CAP_SHARD_INTEGRITY_WRITE_V1);
    pub const MULTIPART_SEGMENT_NONCE_READ_V1: Self = Self(CAP_MULTIPART_SEGMENT_NONCE_READ_V1);
    pub const MULTIPART_SEGMENT_NONCE_WRITE_V1: Self = Self(CAP_MULTIPART_SEGMENT_NONCE_WRITE_V1);
    pub const KMS_ENVELOPE_AAD_READ_V1: Self = Self(CAP_KMS_ENVELOPE_AAD_READ_V1);
    pub const KMS_ENVELOPE_AAD_WRITE_V1: Self = Self(CAP_KMS_ENVELOPE_AAD_WRITE_V1);
    pub const RPC_BODY_DIGEST_SIGN_V1: Self = Self(CAP_RPC_BODY_DIGEST_SIGN_V1);
    pub const RPC_BODY_DIGEST_STRICT_V1: Self = Self(CAP_RPC_BODY_DIGEST_STRICT_V1);
    pub const POLICY_DISABLE_LEGACY_NONCE_FALLBACK: Self = Self(CAP_POLICY_DISABLE_LEGACY_NONCE_FALLBACK);
    pub const POLICY_BUCKET_CONFIG_PARSE_STRICT: Self = Self(CAP_POLICY_BUCKET_CONFIG_PARSE_STRICT);
    pub const POLICY_KMS_ENFORCE_SSE_KEY_POLICY: Self = Self(CAP_POLICY_KMS_ENFORCE_SSE_KEY_POLICY);

    /// Irreversible on-disk format write mask (A1 | A2 | A3 = `42` / `0x2a`).
    pub const PERSISTENT_FORMAT_WRITE_MASK: Self = Self(PERSISTENT_FORMAT_WRITE_MASK);
    /// Fresh-cluster default activated mask (A1–A4 | B2 | B3 = `196_778` / `0x300aa`).
    pub const FRESH_DEFAULT_ACTIVATED_MASK: Self = Self(FRESH_DEFAULT_ACTIVATED_MASK);
    /// Reader/signer capabilities unconditionally supported by this binary (`85` / `0x55`).
    pub const LOCAL_SUPPORTED_READER_MASK: Self = Self(LOCAL_SUPPORTED_READER_MASK);
    /// All schema-v1 activatable write, strictness, and policy bits.
    pub const ACTIVATABLE_V1_MASK: Self = Self(ACTIVATABLE_V1_MASK);
    /// All schema-v1 defined capability bits.
    pub const KNOWN_V1_MASK: Self = Self(KNOWN_V1_MASK);

    /// Construct a `CapabilityBits` value from its raw `u64` bitmask.
    #[must_use]
    pub const fn from_raw(raw: u64) -> Self {
        Self(raw)
    }

    /// Return the underlying raw `u64` bitmask.
    #[must_use]
    pub const fn bits(self) -> u64 {
        self.0
    }

    /// Return `true` when no bits are set.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Return `true` when every bit set in `required` is also set in `self`.
    #[must_use]
    pub const fn contains(self, required: Self) -> bool {
        (self.0 & required.0) == required.0
    }

    /// Return `true` when `self` and `other` share at least one set bit.
    #[must_use]
    pub const fn intersects(self, other: Self) -> bool {
        (self.0 & other.0) != 0
    }

    /// Return `true` when every bit set in `self` is also set in `superset`.
    #[must_use]
    pub const fn is_subset_of(self, superset: Self) -> bool {
        (self.0 & !superset.0) == 0
    }

    /// Return the bitwise union of `self` and `other`.
    #[must_use]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Return the bitwise intersection of `self` and `other`.
    #[must_use]
    pub const fn intersection(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    /// Return the bits present in `self` and absent from `other`.
    #[must_use]
    pub const fn difference(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    /// Compute the minimum reader capability bits required to safely read and repair
    /// objects produced under the given persistent format write bits.
    ///
    /// Reversible transport bits such as `RPC_BODY_DIGEST_STRICT_V1` do not impose a
    /// persistent reader floor.
    #[must_use]
    pub const fn required_reader_floor_for_format_bits(format_bits: Self) -> Self {
        let mut floor = 0u64;
        if format_bits.contains(Self::SHARD_INTEGRITY_WRITE_V1) {
            floor |= CAP_SHARD_INTEGRITY_READ_REPAIR_V1;
        }
        if format_bits.contains(Self::MULTIPART_SEGMENT_NONCE_WRITE_V1) {
            floor |= CAP_MULTIPART_SEGMENT_NONCE_READ_V1;
        }
        if format_bits.contains(Self::KMS_ENVELOPE_AAD_WRITE_V1) {
            floor |= CAP_KMS_ENVELOPE_AAD_READ_V1;
        }
        Self(floor)
    }
}

/// Free-function alias for [`CapabilityBits::required_reader_floor_for_format_bits`].
#[must_use]
pub const fn required_reader_floor_for_format_bits(format_bits: CapabilityBits) -> CapabilityBits {
    CapabilityBits::required_reader_floor_for_format_bits(format_bits)
}

impl From<u64> for CapabilityBits {
    fn from(raw: u64) -> Self {
        Self(raw)
    }
}

impl From<CapabilityBits> for u64 {
    fn from(bits: CapabilityBits) -> Self {
        bits.0
    }
}

impl BitOr for CapabilityBits {
    type Output = Self;

    fn bitor(self, rhs: Self) -> Self::Output {
        self.union(rhs)
    }
}

impl BitOrAssign for CapabilityBits {
    fn bitor_assign(&mut self, rhs: Self) {
        self.0 |= rhs.0;
    }
}

impl BitAnd for CapabilityBits {
    type Output = Self;

    fn bitand(self, rhs: Self) -> Self::Output {
        self.intersection(rhs)
    }
}

impl BitAndAssign for CapabilityBits {
    fn bitand_assign(&mut self, rhs: Self) {
        self.0 &= rhs.0;
    }
}

impl fmt::Display for CapabilityBits {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "0x{:x}", self.0)
    }
}

// Compile-time invariants pinning the backlog#3444 Section 4.1 bit values.
const _: () = assert!(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK.bits() == 42);
const _: () =
    assert!(CapabilityBits::required_reader_floor_for_format_bits(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK).bits() == 21);
const _: () = assert!(CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK.bits() == 196_778);
const _: () = assert!(CapabilityBits::LOCAL_SUPPORTED_READER_MASK.bits() == 85);
const _: () = assert!(!CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK.contains(CapabilityBits::RPC_BODY_DIGEST_STRICT_V1));
const _: () = assert!(!CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK.contains(CapabilityBits::POLICY_KMS_ENFORCE_SSE_KEY_POLICY));

/// Provenance of how the cluster initialized its capability ledger.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BootstrapOrigin {
    /// Formatted cleanly on `1.1.0+` under `PoolMetaBootstrapAuthority::Fresh`.
    Fresh,
    /// Existing cluster upgraded from a pre-ledger release (`1.0.x` or legacy adoption).
    Upgraded,
}

/// Audit trigger recorded for each committed capability manifest generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CapabilityActivationTrigger {
    FreshBootstrap,
    FleetConverged,
    ManualEnv,
    KillSwitch,
}

/// Immutable audit entry appended when a capability manifest generation is committed.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityHistoryEntry {
    pub generation: u64,
    pub trigger: CapabilityActivationTrigger,
    pub added_bits: CapabilityBits,
    pub topology_fingerprint: String,
    pub timestamp_unix: u64,
}

/// Persisted cluster-wide capability ledger stored at `.rustfs.sys/cluster-capabilities.json`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterCapabilityManifest {
    pub schema_version: u32,
    pub cluster_id: String,
    pub generation: u64,
    pub bootstrap_origin: BootstrapOrigin,
    pub activated_bits: CapabilityBits,
    pub ever_activated_format_bits: CapabilityBits,
    pub min_reader_floor_bits: CapabilityBits,
    pub converged_topology_fingerprint: String,
    pub activated_at_unix: u64,
    pub history: Vec<CapabilityHistoryEntry>,
}

/// Typed errors returned by capability manifest parsing, validation, transitions, and overrides.
#[derive(Debug, thiserror::Error)]
pub enum FleetCapabilityError {
    #[error("invalid cluster capability manifest JSON")]
    InvalidJson(#[source] serde_json::Error),
    #[error("unsupported cluster capability manifest schema version {found} (supported: {supported})")]
    UnsupportedSchemaVersion { found: u64, supported: u32 },
    #[error("cluster capability manifest cluster_id must not be empty")]
    EmptyClusterId,
    #[error("cluster capability manifest converged_topology_fingerprint must not be empty")]
    EmptyTopologyFingerprint,
    #[error("cluster capability manifest generation must be >= 1, found {generation}")]
    InvalidGeneration { generation: u64 },
    #[error("cluster capability manifest activated_bits {bits} contains unknown or non-activatable bits")]
    InvalidActivatedBits { bits: CapabilityBits },
    #[error("cluster capability manifest ever_activated_format_bits {bits} contains non-persistent or unknown bits")]
    InvalidEverActivatedFormatBits { bits: CapabilityBits },
    #[error(
        "cluster capability manifest activated format bits {activated_format_bits} are not recorded in ever_activated_format_bits {ever_activated_format_bits}"
    )]
    ActivatedFormatBitsNotRecorded {
        activated_format_bits: CapabilityBits,
        ever_activated_format_bits: CapabilityBits,
    },
    #[error("cluster capability manifest min_reader_floor_bits {bits} contains non-reader or unknown bits")]
    InvalidMinReaderFloorBits { bits: CapabilityBits },
    #[error(
        "cluster capability manifest min_reader_floor_bits {min_reader_floor_bits} is missing required reader bits {required_reader_floor_bits} for ever_activated_format_bits {ever_activated_format_bits}"
    )]
    MissingRequiredReaderFloor {
        ever_activated_format_bits: CapabilityBits,
        min_reader_floor_bits: CapabilityBits,
        required_reader_floor_bits: CapabilityBits,
    },
    #[error("cluster capability manifest history length {actual} does not match generation {expected}")]
    InvalidHistoryLength { expected: u64, actual: usize },
    #[error("cluster capability manifest history entry generation {entry_generation} is outside 1..={manifest_generation}")]
    InvalidHistoryGeneration {
        entry_generation: u64,
        manifest_generation: u64,
    },
    #[error("cluster capability manifest history entry added_bits {bits} contains unknown or non-activatable bits")]
    InvalidHistoryAddedBits { bits: CapabilityBits },
    #[error("cluster capability manifest history entry topology_fingerprint must not be empty")]
    EmptyHistoryTopologyFingerprint,
    #[error("cluster capability manifest history bootstrap entry violates bootstrap_origin provenance")]
    InvalidHistoryBootstrapEntry,
    #[error(
        "cluster capability manifest history generation {entry_generation} added persistent format bits {historical_format_bits} missing from ever_activated_format_bits {ever_activated_format_bits}"
    )]
    HistoricalFormatBitsNotRecorded {
        entry_generation: u64,
        historical_format_bits: CapabilityBits,
        ever_activated_format_bits: CapabilityBits,
    },
    #[error(
        "cluster capability manifest ever_activated_format_bits {ever_activated_format_bits} contains persistent format bits absent from history {historical_format_bits}"
    )]
    EverActivatedFormatBitsNotInHistory {
        ever_activated_format_bits: CapabilityBits,
        historical_format_bits: CapabilityBits,
    },
    #[error(
        "cluster capability manifest activated_bits {activated_bits} contains bits absent from history {historical_added_bits}"
    )]
    ActivatedBitsNotInHistory {
        activated_bits: CapabilityBits,
        historical_added_bits: CapabilityBits,
    },
    #[error(
        "cluster capability manifest latest history entry added_bits {latest_added_bits} are not active in activated_bits {activated_bits}"
    )]
    LatestHistoryAddedBitsNotActive {
        latest_added_bits: CapabilityBits,
        activated_bits: CapabilityBits,
    },
    #[error("cluster capability manifest transition cluster_id mismatch")]
    ClusterIdMismatch,
    #[error("cluster capability manifest transition bootstrap_origin changed from {expected:?} to {actual:?}")]
    BootstrapOriginMismatch {
        expected: BootstrapOrigin,
        actual: BootstrapOrigin,
    },
    #[error("cluster capability manifest transition generation mismatch: expected {expected}, found {actual}")]
    GenerationTransitionMismatch { expected: u64, actual: u64 },
    #[error("cluster capability manifest generation overflow")]
    GenerationOverflow,
    #[error("cluster capability manifest transition regressed ever_activated_format_bits from {previous} to {next}")]
    EverActivatedFormatBitsRegressed { previous: CapabilityBits, next: CapabilityBits },
    #[error("cluster capability manifest transition ever_activated_format_bits mismatch: expected {expected}, found {actual}")]
    EverActivatedFormatBitsMismatch {
        expected: CapabilityBits,
        actual: CapabilityBits,
    },
    #[error("cluster capability manifest transition regressed min_reader_floor_bits from {previous} to {next}")]
    MinReaderFloorRegressed { previous: CapabilityBits, next: CapabilityBits },
    #[error("cluster capability manifest transition did not preserve previous history entries unchanged")]
    HistoryNotPreserved,
    #[error("cluster capability manifest transition history added_bits mismatch: expected {expected}, found {actual}")]
    HistoryAddedBitsMismatch {
        expected: CapabilityBits,
        actual: CapabilityBits,
    },
    #[error(
        "local binary supported reader bits {local_reader_bits} do not satisfy cluster min_reader_floor_bits {min_reader_floor_bits}"
    )]
    LocalReaderBelowFloor {
        local_reader_bits: CapabilityBits,
        min_reader_floor_bits: CapabilityBits,
    },
    #[error("runtime capability reload rejected stale manifest generation {manifest} below current generation {current}")]
    StaleRuntimeManifestGeneration { current: u64, manifest: u64 },
    #[error("invalid tri-state capability override value")]
    InvalidTriStateOverride,
}

#[derive(Deserialize)]
struct SchemaVersionProbe {
    schema_version: u64,
}

impl ClusterCapabilityManifest {
    /// Construct a generation-1 manifest for a fresh cluster bootstrap with all fresh
    /// default security and integrity capabilities enabled.
    ///
    /// # Errors
    ///
    /// Returns [`FleetCapabilityError::EmptyClusterId`] or
    /// [`FleetCapabilityError::EmptyTopologyFingerprint`] when either identity field is blank.
    pub fn new_fresh(
        cluster_id: impl Into<String>,
        converged_topology_fingerprint: impl Into<String>,
        activated_at_unix: u64,
    ) -> Result<Self, FleetCapabilityError> {
        let cluster_id = cluster_id.into();
        let converged_topology_fingerprint = converged_topology_fingerprint.into();
        let ever_activated_format_bits = CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK;
        let min_reader_floor_bits = CapabilityBits::required_reader_floor_for_format_bits(ever_activated_format_bits);
        let manifest = Self {
            schema_version: CLUSTER_CAPABILITIES_SCHEMA_VERSION,
            cluster_id,
            generation: 1,
            bootstrap_origin: BootstrapOrigin::Fresh,
            activated_bits: CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK,
            ever_activated_format_bits,
            min_reader_floor_bits,
            converged_topology_fingerprint: converged_topology_fingerprint.clone(),
            activated_at_unix,
            history: vec![CapabilityHistoryEntry {
                generation: 1,
                trigger: CapabilityActivationTrigger::FreshBootstrap,
                added_bits: CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK,
                topology_fingerprint: converged_topology_fingerprint,
                timestamp_unix: activated_at_unix,
            }],
        };
        manifest.validate()?;
        Ok(manifest)
    }

    /// Strictly deserialize and validate a manifest from JSON bytes.
    ///
    /// Fails closed on corrupt JSON, duplicate keys, unknown `schema_version`, unknown
    /// fields, empty identity fields, or violated internal capability invariants.
    ///
    /// # Errors
    ///
    /// Returns a typed [`FleetCapabilityError`] describing the first failed boundary check.
    pub fn from_json_bytes(bytes: &[u8]) -> Result<Self, FleetCapabilityError> {
        // Probe `schema_version` before strict v1 deserialization so future schema versions
        // that introduce new fields report `UnsupportedSchemaVersion` rather than unknown-field.
        let probe: SchemaVersionProbe = serde_json::from_slice(bytes).map_err(FleetCapabilityError::InvalidJson)?;
        if probe.schema_version != u64::from(CLUSTER_CAPABILITIES_SCHEMA_VERSION) {
            return Err(FleetCapabilityError::UnsupportedSchemaVersion {
                found: probe.schema_version,
                supported: CLUSTER_CAPABILITIES_SCHEMA_VERSION,
            });
        }
        let manifest: Self = serde_json::from_slice(bytes).map_err(FleetCapabilityError::InvalidJson)?;
        manifest.validate()?;
        Ok(manifest)
    }

    /// Validate and serialize this manifest to canonical JSON bytes.
    ///
    /// # Errors
    ///
    /// Returns a [`FleetCapabilityError`] if any manifest invariant is violated or JSON
    /// encoding fails.
    pub fn to_json_bytes(&self) -> Result<Vec<u8>, FleetCapabilityError> {
        self.validate()?;
        serde_json::to_vec(self).map_err(FleetCapabilityError::InvalidJson)
    }

    /// Validate all single-manifest invariants in fail-closed fashion.
    ///
    /// # Errors
    ///
    /// Returns a typed [`FleetCapabilityError`] when any schema, identity, bitmask,
    /// reader-floor, or history invariant is violated.
    pub fn validate(&self) -> Result<(), FleetCapabilityError> {
        if self.schema_version != CLUSTER_CAPABILITIES_SCHEMA_VERSION {
            return Err(FleetCapabilityError::UnsupportedSchemaVersion {
                found: u64::from(self.schema_version),
                supported: CLUSTER_CAPABILITIES_SCHEMA_VERSION,
            });
        }
        if self.cluster_id.trim().is_empty() {
            return Err(FleetCapabilityError::EmptyClusterId);
        }
        if self.converged_topology_fingerprint.trim().is_empty() {
            return Err(FleetCapabilityError::EmptyTopologyFingerprint);
        }
        if self.generation == 0 {
            return Err(FleetCapabilityError::InvalidGeneration {
                generation: self.generation,
            });
        }
        if !self.activated_bits.is_subset_of(CapabilityBits::ACTIVATABLE_V1_MASK) {
            return Err(FleetCapabilityError::InvalidActivatedBits {
                bits: self.activated_bits,
            });
        }
        if !self
            .ever_activated_format_bits
            .is_subset_of(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK)
        {
            return Err(FleetCapabilityError::InvalidEverActivatedFormatBits {
                bits: self.ever_activated_format_bits,
            });
        }
        let active_persistent_format_bits = self.activated_bits.intersection(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK);
        if !self.ever_activated_format_bits.contains(active_persistent_format_bits) {
            return Err(FleetCapabilityError::ActivatedFormatBitsNotRecorded {
                activated_format_bits: active_persistent_format_bits,
                ever_activated_format_bits: self.ever_activated_format_bits,
            });
        }
        if !self
            .min_reader_floor_bits
            .is_subset_of(CapabilityBits::LOCAL_SUPPORTED_READER_MASK)
        {
            return Err(FleetCapabilityError::InvalidMinReaderFloorBits {
                bits: self.min_reader_floor_bits,
            });
        }
        let required_floor = CapabilityBits::required_reader_floor_for_format_bits(self.ever_activated_format_bits);
        if !self.min_reader_floor_bits.contains(required_floor) {
            return Err(FleetCapabilityError::MissingRequiredReaderFloor {
                ever_activated_format_bits: self.ever_activated_format_bits,
                min_reader_floor_bits: self.min_reader_floor_bits,
                required_reader_floor_bits: required_floor,
            });
        }
        if u64::try_from(self.history.len()).ok() != Some(self.generation) {
            return Err(FleetCapabilityError::InvalidHistoryLength {
                expected: self.generation,
                actual: self.history.len(),
            });
        }
        let mut historical_added_bits = CapabilityBits::EMPTY;
        for (idx, entry) in self.history.iter().enumerate() {
            let expected_entry_gen = u64::try_from(idx)
                .ok()
                .and_then(|n| n.checked_add(1))
                .ok_or(FleetCapabilityError::GenerationOverflow)?;
            if entry.generation != expected_entry_gen {
                return Err(FleetCapabilityError::InvalidHistoryGeneration {
                    entry_generation: entry.generation,
                    manifest_generation: self.generation,
                });
            }
            if !entry.added_bits.is_subset_of(CapabilityBits::ACTIVATABLE_V1_MASK) {
                return Err(FleetCapabilityError::InvalidHistoryAddedBits { bits: entry.added_bits });
            }
            if entry.topology_fingerprint.trim().is_empty() {
                return Err(FleetCapabilityError::EmptyHistoryTopologyFingerprint);
            }
            if idx == 0 {
                match self.bootstrap_origin {
                    BootstrapOrigin::Fresh => {
                        if entry.trigger != CapabilityActivationTrigger::FreshBootstrap
                            || entry.added_bits != CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK
                        {
                            return Err(FleetCapabilityError::InvalidHistoryBootstrapEntry);
                        }
                    }
                    BootstrapOrigin::Upgraded => {
                        if entry.trigger == CapabilityActivationTrigger::FreshBootstrap {
                            return Err(FleetCapabilityError::InvalidHistoryBootstrapEntry);
                        }
                    }
                }
            } else if entry.trigger == CapabilityActivationTrigger::FreshBootstrap {
                return Err(FleetCapabilityError::InvalidHistoryBootstrapEntry);
            }
            let entry_format_bits = entry.added_bits.intersection(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK);
            if !self.ever_activated_format_bits.contains(entry_format_bits) {
                return Err(FleetCapabilityError::HistoricalFormatBitsNotRecorded {
                    entry_generation: entry.generation,
                    historical_format_bits: entry_format_bits,
                    ever_activated_format_bits: self.ever_activated_format_bits,
                });
            }
            historical_added_bits |= entry.added_bits;
        }
        let historical_format_bits = historical_added_bits.intersection(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK);
        if !historical_format_bits.contains(self.ever_activated_format_bits) {
            return Err(FleetCapabilityError::EverActivatedFormatBitsNotInHistory {
                ever_activated_format_bits: self.ever_activated_format_bits,
                historical_format_bits,
            });
        }
        if !self.activated_bits.is_subset_of(historical_added_bits) {
            return Err(FleetCapabilityError::ActivatedBitsNotInHistory {
                activated_bits: self.activated_bits,
                historical_added_bits,
            });
        }
        if let Some(last) = self.history.last()
            && !self.activated_bits.contains(last.added_bits)
        {
            return Err(FleetCapabilityError::LatestHistoryAddedBitsNotActive {
                latest_added_bits: last.added_bits,
                activated_bits: self.activated_bits,
            });
        }
        Ok(())
    }

    /// Validate a CAS manifest transition from `prev` to `next`.
    ///
    /// Enforces:
    /// - Both `prev` and `next` satisfy [`Self::validate`] (including keeping reversible
    ///   `CAP_RPC_BODY_DIGEST_STRICT_V1` outside `ever_activated_format_bits`).
    /// - Matching `cluster_id` and immutable `bootstrap_origin`.
    /// - Strict sequential generation increment (`next.generation == prev.generation + 1`).
    /// - Monotonic `ever_activated_format_bits` and `min_reader_floor_bits`.
    /// - Immutable preservation of `prev.history` plus a single appended entry matching
    ///   `next.generation` and `next.activated_bits.difference(prev.activated_bits)`.
    ///
    /// # Errors
    ///
    /// Returns a typed [`FleetCapabilityError`] if any CAS or monotonicity rule is violated.
    pub fn validate_transition(prev: &Self, next: &Self) -> Result<(), FleetCapabilityError> {
        prev.validate()?;
        next.validate()?;

        if prev.cluster_id != next.cluster_id {
            return Err(FleetCapabilityError::ClusterIdMismatch);
        }
        if prev.bootstrap_origin != next.bootstrap_origin {
            return Err(FleetCapabilityError::BootstrapOriginMismatch {
                expected: prev.bootstrap_origin,
                actual: next.bootstrap_origin,
            });
        }
        let expected_generation = prev
            .generation
            .checked_add(1)
            .ok_or(FleetCapabilityError::GenerationOverflow)?;
        if next.generation != expected_generation {
            return Err(FleetCapabilityError::GenerationTransitionMismatch {
                expected: expected_generation,
                actual: next.generation,
            });
        }
        if !next.ever_activated_format_bits.contains(prev.ever_activated_format_bits) {
            return Err(FleetCapabilityError::EverActivatedFormatBitsRegressed {
                previous: prev.ever_activated_format_bits,
                next: next.ever_activated_format_bits,
            });
        }
        if !next.min_reader_floor_bits.contains(prev.min_reader_floor_bits) {
            return Err(FleetCapabilityError::MinReaderFloorRegressed {
                previous: prev.min_reader_floor_bits,
                next: next.min_reader_floor_bits,
            });
        }
        let expected_ever_format = prev
            .ever_activated_format_bits
            .union(next.activated_bits.intersection(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK));
        if next.ever_activated_format_bits != expected_ever_format {
            return Err(FleetCapabilityError::EverActivatedFormatBitsMismatch {
                expected: expected_ever_format,
                actual: next.ever_activated_format_bits,
            });
        }
        let Some((new_entry, prefix)) = next.history.split_last() else {
            return Err(FleetCapabilityError::InvalidHistoryLength {
                expected: next.generation,
                actual: next.history.len(),
            });
        };
        if prefix != prev.history.as_slice() {
            return Err(FleetCapabilityError::HistoryNotPreserved);
        }
        if new_entry.generation != next.generation {
            return Err(FleetCapabilityError::InvalidHistoryGeneration {
                entry_generation: new_entry.generation,
                manifest_generation: next.generation,
            });
        }
        if new_entry.trigger == CapabilityActivationTrigger::FreshBootstrap {
            return Err(FleetCapabilityError::InvalidHistoryBootstrapEntry);
        }
        let expected_added_bits = next.activated_bits.difference(prev.activated_bits);
        if new_entry.added_bits != expected_added_bits {
            return Err(FleetCapabilityError::HistoryAddedBitsMismatch {
                expected: expected_added_bits,
                actual: new_entry.added_bits,
            });
        }
        Ok(())
    }

    /// Return `true` when `local_reader_bits` satisfies every bit required by `min_reader_floor_bits`.
    #[must_use]
    pub const fn local_reader_satisfies_floor(&self, local_reader_bits: CapabilityBits) -> bool {
        local_reader_bits.contains(self.min_reader_floor_bits)
    }
}

/// Tri-state operator environment override for fleet-managed switches.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Hash)]
pub enum TriStateOverride {
    /// Unset or `auto`: follow the fleet runtime capability bit (or `legacy_default`).
    #[default]
    Auto,
    /// Explicit kill-switch / disable (`false`, `0`, `off`, `no`, etc.): highest precedence.
    ForceFalse,
    /// Explicit manual opt-in / enable (`true`, `1`, `on`, `yes`, etc.).
    ForceTrue,
}

impl TriStateOverride {
    /// Parse a boolean tri-state override string (`None`, `""`, or `"auto"` => `Auto`).
    ///
    /// # Errors
    ///
    /// Returns [`FleetCapabilityError::InvalidTriStateOverride`] for unrecognized tokens.
    pub fn parse_str(raw: Option<&str>) -> Result<Self, FleetCapabilityError> {
        let Some(raw) = raw else {
            return Ok(Self::Auto);
        };
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "auto" => Ok(Self::Auto),
            "1" | "t" | "true" | "on" | "yes" | "ok" | "success" | "active" | "enabled" => Ok(Self::ForceTrue),
            "0" | "f" | "false" | "off" | "no" | "not_ok" | "failure" | "inactive" | "disabled" => Ok(Self::ForceFalse),
            _ => Err(FleetCapabilityError::InvalidTriStateOverride),
        }
    }

    /// Parse a tri-state override string using domain-specific tokens (such as `"strict"` and
    /// `"permissive"` for `RUSTFS_BUCKET_CONFIG_PARSE_MODE`).
    ///
    /// # Errors
    ///
    /// Returns [`FleetCapabilityError::InvalidTriStateOverride`] for unrecognized tokens.
    pub fn parse_named_str(raw: Option<&str>, true_token: &str, false_token: &str) -> Result<Self, FleetCapabilityError> {
        let Some(raw) = raw else {
            return Ok(Self::Auto);
        };
        let normalized = raw.trim();
        if normalized.is_empty() || normalized.eq_ignore_ascii_case("auto") {
            return Ok(Self::Auto);
        }
        if normalized.eq_ignore_ascii_case(true_token) {
            return Ok(Self::ForceTrue);
        }
        if normalized.eq_ignore_ascii_case(false_token) {
            return Ok(Self::ForceFalse);
        }
        Err(FleetCapabilityError::InvalidTriStateOverride)
    }

    /// Read and parse a tri-state boolean override from the process environment.
    ///
    /// # Errors
    ///
    /// Returns [`FleetCapabilityError::InvalidTriStateOverride`] when the variable is set to an
    /// invalid value.
    pub fn from_env(key: &str) -> Result<Self, FleetCapabilityError> {
        let value = rustfs_utils::get_env_opt_str(key);
        Self::parse_str(value.as_deref())
    }

    /// Invert an explicit override while preserving `Auto` (useful for inverted-polarity flags
    /// such as `RUSTFS_ENCRYPTION_LEGACY_NONCE_FALLBACK`).
    #[must_use]
    pub const fn invert(self) -> Self {
        match self {
            Self::Auto => Self::Auto,
            Self::ForceFalse => Self::ForceTrue,
            Self::ForceTrue => Self::ForceFalse,
        }
    }

    /// Resolve the effective boolean decision given the operator override, the cluster runtime
    /// capability bit, and the legacy fallback default when unset.
    #[must_use]
    pub const fn resolve_effective(self, runtime_bit: bool, legacy_default: bool) -> bool {
        match self {
            Self::ForceFalse => false,
            Self::ForceTrue => true,
            Self::Auto => runtime_bit || legacy_default,
        }
    }
}

/// Resolve the effective boolean value of a capability switch under tri-state operator semantics.
#[must_use]
pub const fn resolve_effective(override_state: TriStateOverride, runtime_bit: bool, legacy_default: bool) -> bool {
    override_state.resolve_effective(runtime_bit, legacy_default)
}

/// Lock-free runtime snapshot of active fleet capability bits.
///
/// Hot-path readers execute a single `AtomicU64::load(Ordering::Acquire)` with zero locking.
/// `activated_bits` is the sole authoritative hot-path snapshot; `generation` is an
/// observational monotonic publication counter updated under a writer-only mutex alongside
/// manifest reloads.
#[derive(Debug)]
pub struct FleetCapabilityRuntime {
    activated_bits: AtomicU64,
    generation: AtomicU64,
    reload_lock: Mutex<()>,
}

impl Default for FleetCapabilityRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl FleetCapabilityRuntime {
    /// Create a new runtime snapshot with all bits inactive (legacy compatibility default).
    #[must_use]
    pub const fn new() -> Self {
        Self::with_bits(CapabilityBits::EMPTY)
    }

    /// Create a new runtime snapshot initialized with `bits`.
    #[must_use]
    pub const fn with_bits(bits: CapabilityBits) -> Self {
        Self {
            activated_bits: AtomicU64::new(bits.bits()),
            generation: AtomicU64::new(0),
            reload_lock: Mutex::new(()),
        }
    }

    /// Load the currently active capability bits with `Ordering::Acquire`.
    #[must_use]
    pub fn load(&self) -> CapabilityBits {
        CapabilityBits::from_raw(self.activated_bits.load(Ordering::Acquire))
    }

    /// Return `true` when every bit in `required` is active in the current snapshot.
    #[must_use]
    pub fn is_active(&self, required: CapabilityBits) -> bool {
        self.load().contains(required)
    }

    /// Publish a new active capability bitmask with `Ordering::Release`.
    pub fn store(&self, bits: CapabilityBits) {
        self.activated_bits.store(bits.bits(), Ordering::Release);
    }

    /// Atomically replace the active capability bitmask and return the previous value.
    pub fn reload(&self, bits: CapabilityBits) -> CapabilityBits {
        CapabilityBits::from_raw(self.activated_bits.swap(bits.bits(), Ordering::AcqRel))
    }

    /// Validate `manifest`, verify this binary satisfies `manifest.min_reader_floor_bits`,
    /// atomically publish `manifest.activated_bits`, and return the previous active bitmask.
    ///
    /// Concurrent manifest reloads are serialized via a writer-only mutex and reject any
    /// manifest whose generation is older than the last published generation without blocking
    /// lock-free hot-path readers.
    ///
    /// # Errors
    ///
    /// Returns a [`FleetCapabilityError`] without mutating the runtime snapshot if the manifest
    /// is invalid, requires reader capabilities unsupported by this binary, or has a generation
    /// lower than the currently published runtime generation.
    pub fn reload_from_manifest(&self, manifest: &ClusterCapabilityManifest) -> Result<CapabilityBits, FleetCapabilityError> {
        manifest.validate()?;
        let local_reader_bits = Self::local_supported_reader_bits();
        if !manifest.local_reader_satisfies_floor(local_reader_bits) {
            return Err(FleetCapabilityError::LocalReaderBelowFloor {
                local_reader_bits,
                min_reader_floor_bits: manifest.min_reader_floor_bits,
            });
        }
        let _guard = self.reload_lock.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let current_generation = self.generation.load(Ordering::Acquire);
        if manifest.generation < current_generation {
            return Err(FleetCapabilityError::StaleRuntimeManifestGeneration {
                current: current_generation,
                manifest: manifest.generation,
            });
        }
        let previous = self.reload(manifest.activated_bits);
        self.generation.store(manifest.generation, Ordering::Release);
        Ok(previous)
    }

    /// Return the observational manifest generation last published via [`Self::reload_from_manifest`].
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Return the reader/signer capability bits unconditionally supported by this binary.
    #[must_use]
    pub const fn local_supported_reader_bits() -> CapabilityBits {
        CapabilityBits::LOCAL_SUPPORTED_READER_MASK
    }
}

static PROCESS_FLEET_CAPABILITY_RUNTIME: FleetCapabilityRuntime = FleetCapabilityRuntime::new();

/// Access the process-local lock-free fleet capability runtime snapshot.
///
/// Defaults to `CapabilityBits::EMPTY` (zero behavior change until manifest loading and
/// capability consumers are wired in subsequent rollout stages).
#[must_use]
pub fn fleet_capability_runtime() -> &'static FleetCapabilityRuntime {
    &PROCESS_FLEET_CAPABILITY_RUNTIME
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use std::sync::{Arc, Barrier};
    use std::thread;

    fn sample_fresh_manifest() -> ClusterCapabilityManifest {
        ClusterCapabilityManifest::new_fresh("11111111-2222-3333-4444-555555555555", "topo-sha256-v1", 1_764_920_000)
            .expect("fresh manifest must construct cleanly")
    }

    #[test]
    fn capability_bitmask_arithmetic_matches_spec() {
        assert_eq!(CAP_SHARD_INTEGRITY_READ_REPAIR_V1, 1 << 0);
        assert_eq!(CAP_SHARD_INTEGRITY_WRITE_V1, 1 << 1);
        assert_eq!(CAP_MULTIPART_SEGMENT_NONCE_READ_V1, 1 << 2);
        assert_eq!(CAP_MULTIPART_SEGMENT_NONCE_WRITE_V1, 1 << 3);
        assert_eq!(CAP_KMS_ENVELOPE_AAD_READ_V1, 1 << 4);
        assert_eq!(CAP_KMS_ENVELOPE_AAD_WRITE_V1, 1 << 5);
        assert_eq!(CAP_RPC_BODY_DIGEST_SIGN_V1, 1 << 6);
        assert_eq!(CAP_RPC_BODY_DIGEST_STRICT_V1, 1 << 7);
        assert_eq!(CAP_POLICY_DISABLE_LEGACY_NONCE_FALLBACK, 1 << 16);
        assert_eq!(CAP_POLICY_BUCKET_CONFIG_PARSE_STRICT, 1 << 17);
        assert_eq!(CAP_POLICY_KMS_ENFORCE_SSE_KEY_POLICY, 1 << 18);

        assert_eq!(CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK.bits(), 196_778);
        assert_eq!(CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK.bits(), 0x300AA);
        assert_eq!(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK.bits(), 42);
        assert_eq!(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK.bits(), 0x2A);
        assert_eq!(
            required_reader_floor_for_format_bits(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK).bits(),
            21
        );
        assert_eq!(
            required_reader_floor_for_format_bits(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK).bits(),
            0x15
        );
        assert_eq!(FleetCapabilityRuntime::local_supported_reader_bits().bits(), 85);

        // Single-bit reader floor checks.
        assert_eq!(
            required_reader_floor_for_format_bits(CapabilityBits::SHARD_INTEGRITY_WRITE_V1),
            CapabilityBits::SHARD_INTEGRITY_READ_REPAIR_V1
        );
        assert_eq!(
            required_reader_floor_for_format_bits(CapabilityBits::MULTIPART_SEGMENT_NONCE_WRITE_V1),
            CapabilityBits::MULTIPART_SEGMENT_NONCE_READ_V1
        );
        assert_eq!(
            required_reader_floor_for_format_bits(CapabilityBits::KMS_ENVELOPE_AAD_WRITE_V1),
            CapabilityBits::KMS_ENVELOPE_AAD_READ_V1
        );
        // A4 is reversible transport strictness and imposes no persistent reader floor.
        assert_eq!(
            required_reader_floor_for_format_bits(CapabilityBits::RPC_BODY_DIGEST_STRICT_V1),
            CapabilityBits::EMPTY
        );
        assert_eq!(CLUSTER_CAPABILITIES_META_PATH, "cluster-capabilities.json");
        assert_eq!(CLUSTER_CAPABILITIES_SCHEMA_VERSION, 1);
    }

    #[test]
    fn manifest_json_roundtrip_matches_backlog_schema() {
        let manifest = sample_fresh_manifest();
        let encoded = manifest.to_json_bytes().expect("fresh manifest must serialize");
        let decoded = ClusterCapabilityManifest::from_json_bytes(&encoded).expect("fresh manifest must roundtrip");
        assert_eq!(decoded, manifest);

        // Parse the exact JSON example structure from backlog#3444 Section 4.1.
        let spec_json = br#"{
            "schema_version": 1,
            "cluster_id": "11111111-2222-3333-4444-555555555555",
            "generation": 1,
            "bootstrap_origin": "fresh",
            "activated_bits": 196778,
            "ever_activated_format_bits": 42,
            "min_reader_floor_bits": 21,
            "converged_topology_fingerprint": "topo-sha256-v1",
            "activated_at_unix": 1764920000,
            "history": [
                {
                    "generation": 1,
                    "trigger": "fresh_bootstrap",
                    "added_bits": 196778,
                    "topology_fingerprint": "topo-sha256-v1",
                    "timestamp_unix": 1764920000
                }
            ]
        }"#;
        let parsed = ClusterCapabilityManifest::from_json_bytes(spec_json).expect("spec JSON must parse cleanly");
        assert_eq!(parsed, manifest);
    }

    #[test]
    fn manifest_from_json_fails_closed_on_unknown_schema_corrupt_fields_and_invariants() {
        // Unknown schema_version even when future fields are present.
        let future_schema = br#"{
            "schema_version": 2,
            "cluster_id": "cluster-1",
            "future_only_field": true
        }"#;
        assert!(matches!(
            ClusterCapabilityManifest::from_json_bytes(future_schema),
            Err(FleetCapabilityError::UnsupportedSchemaVersion { found: 2, supported: 1 })
        ));

        // Corrupt JSON fails closed.
        assert!(matches!(
            ClusterCapabilityManifest::from_json_bytes(b"{not valid json"),
            Err(FleetCapabilityError::InvalidJson(_))
        ));

        // Unknown top-level field fails closed via deny_unknown_fields.
        let unknown_field = br#"{
            "schema_version": 1,
            "cluster_id": "cluster-1",
            "generation": 1,
            "bootstrap_origin": "fresh",
            "activated_bits": 196778,
            "ever_activated_format_bits": 42,
            "min_reader_floor_bits": 21,
            "converged_topology_fingerprint": "topo-1",
            "activated_at_unix": 1764920000,
            "history": [],
            "unexpected": true
        }"#;
        assert!(matches!(
            ClusterCapabilityManifest::from_json_bytes(unknown_field),
            Err(FleetCapabilityError::InvalidJson(_))
        ));

        // Unknown field inside history entry fails closed.
        let unknown_history_field = br#"{
            "schema_version": 1,
            "cluster_id": "cluster-1",
            "generation": 1,
            "bootstrap_origin": "fresh",
            "activated_bits": 196778,
            "ever_activated_format_bits": 42,
            "min_reader_floor_bits": 21,
            "converged_topology_fingerprint": "topo-1",
            "activated_at_unix": 1764920000,
            "history": [{
                "generation": 1,
                "trigger": "fresh_bootstrap",
                "added_bits": 196778,
                "topology_fingerprint": "topo-1",
                "timestamp_unix": 1764920000,
                "extra": 1
            }]
        }"#;
        assert!(matches!(
            ClusterCapabilityManifest::from_json_bytes(unknown_history_field),
            Err(FleetCapabilityError::InvalidJson(_))
        ));

        // Empty cluster_id fails closed.
        let mut empty_cluster = sample_fresh_manifest();
        empty_cluster.cluster_id = "   ".to_string();
        assert!(matches!(empty_cluster.validate(), Err(FleetCapabilityError::EmptyClusterId)));

        // Missing required reader floor bit for ever_activated_format_bits fails closed.
        let mut missing_floor = sample_fresh_manifest();
        missing_floor.min_reader_floor_bits = CapabilityBits::SHARD_INTEGRITY_READ_REPAIR_V1;
        let bytes = serde_json::to_vec(&missing_floor).expect("serialize test fixture");
        assert!(matches!(
            ClusterCapabilityManifest::from_json_bytes(&bytes),
            Err(FleetCapabilityError::MissingRequiredReaderFloor { .. })
        ));

        // Activated persistent format bit omitted from ever_activated_format_bits fails closed.
        let mut unrecorded_format = sample_fresh_manifest();
        unrecorded_format.ever_activated_format_bits = CapabilityBits::SHARD_INTEGRITY_WRITE_V1;
        unrecorded_format.min_reader_floor_bits = CapabilityBits::SHARD_INTEGRITY_READ_REPAIR_V1;
        assert!(matches!(
            unrecorded_format.validate(),
            Err(FleetCapabilityError::ActivatedFormatBitsNotRecorded { .. })
        ));

        // A4 placed in ever_activated_format_bits fails closed.
        let mut a4_in_format = sample_fresh_manifest();
        a4_in_format.ever_activated_format_bits |= CapabilityBits::RPC_BODY_DIGEST_STRICT_V1;
        assert!(matches!(
            a4_in_format.validate(),
            Err(FleetCapabilityError::InvalidEverActivatedFormatBits { .. })
        ));

        // Generation 0 fails closed.
        let mut zero_gen = sample_fresh_manifest();
        zero_gen.generation = 0;
        zero_gen.history.clear();
        assert!(matches!(
            zero_gen.validate(),
            Err(FleetCapabilityError::InvalidGeneration { generation: 0 })
        ));

        // Copilot #discussion_r4812502933: clearing activated/ever/floor on a fresh manifest
        // whose bootstrap history records persistent formats must fail closed.
        let mut cleared_fresh = sample_fresh_manifest();
        cleared_fresh.activated_bits = CapabilityBits::EMPTY;
        cleared_fresh.ever_activated_format_bits = CapabilityBits::EMPTY;
        cleared_fresh.min_reader_floor_bits = CapabilityBits::EMPTY;
        assert!(matches!(
            cleared_fresh.validate(),
            Err(FleetCapabilityError::HistoricalFormatBitsNotRecorded { entry_generation: 1, .. })
        ));
        let cleared_fresh_bytes = serde_json::to_vec(&cleared_fresh).expect("serialize cleared fresh fixture");
        assert!(matches!(
            ClusterCapabilityManifest::from_json_bytes(&cleared_fresh_bytes),
            Err(FleetCapabilityError::HistoricalFormatBitsNotRecorded { .. })
        ));

        // Empty history for generation >= 1 fails closed.
        let mut empty_history = sample_fresh_manifest();
        empty_history.history.clear();
        assert!(matches!(
            empty_history.validate(),
            Err(FleetCapabilityError::InvalidHistoryLength { expected: 1, actual: 0 })
        ));

        // Duplicate / out-of-order / gapped history generations fail closed.
        let mut duplicate_history_gen = sample_fresh_manifest();
        duplicate_history_gen.generation = 2;
        duplicate_history_gen.history.push(CapabilityHistoryEntry {
            generation: 1,
            trigger: CapabilityActivationTrigger::KillSwitch,
            added_bits: CapabilityBits::EMPTY,
            topology_fingerprint: "topo-sha256-v1".to_string(),
            timestamp_unix: 1_764_920_100,
        });
        assert!(matches!(
            duplicate_history_gen.validate(),
            Err(FleetCapabilityError::InvalidHistoryGeneration {
                entry_generation: 1,
                manifest_generation: 2,
            })
        ));

        // Bootstrap provenance: Fresh requires FreshBootstrap + FRESH_DEFAULT_ACTIVATED_MASK at gen 1,
        // and FreshBootstrap is forbidden on generation > 1 or Upgraded clusters.
        let mut bad_fresh_trigger = sample_fresh_manifest();
        bad_fresh_trigger.history[0].trigger = CapabilityActivationTrigger::FleetConverged;
        assert!(matches!(
            bad_fresh_trigger.validate(),
            Err(FleetCapabilityError::InvalidHistoryBootstrapEntry)
        ));

        let mut bad_fresh_gen2 = sample_fresh_manifest();
        bad_fresh_gen2.generation = 2;
        bad_fresh_gen2.history.push(CapabilityHistoryEntry {
            generation: 2,
            trigger: CapabilityActivationTrigger::FreshBootstrap,
            added_bits: CapabilityBits::EMPTY,
            topology_fingerprint: "topo-sha256-v1".to_string(),
            timestamp_unix: 1_764_920_200,
        });
        assert!(matches!(
            bad_fresh_gen2.validate(),
            Err(FleetCapabilityError::InvalidHistoryBootstrapEntry)
        ));

        let mut upgraded_with_fresh_trigger = sample_fresh_manifest();
        upgraded_with_fresh_trigger.bootstrap_origin = BootstrapOrigin::Upgraded;
        assert!(matches!(
            upgraded_with_fresh_trigger.validate(),
            Err(FleetCapabilityError::InvalidHistoryBootstrapEntry)
        ));

        // Phantom ever_activated_format_bits absent from history fails closed.
        let phantom_ever = ClusterCapabilityManifest {
            schema_version: CLUSTER_CAPABILITIES_SCHEMA_VERSION,
            cluster_id: "cluster-phantom".to_string(),
            generation: 1,
            bootstrap_origin: BootstrapOrigin::Upgraded,
            activated_bits: CapabilityBits::EMPTY,
            ever_activated_format_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
            min_reader_floor_bits: CapabilityBits::SHARD_INTEGRITY_READ_REPAIR_V1,
            converged_topology_fingerprint: "topo-a".to_string(),
            activated_at_unix: 1_764_920_000,
            history: vec![CapabilityHistoryEntry {
                generation: 1,
                trigger: CapabilityActivationTrigger::ManualEnv,
                added_bits: CapabilityBits::EMPTY,
                topology_fingerprint: "topo-a".to_string(),
                timestamp_unix: 1_764_920_000,
            }],
        };
        assert!(matches!(
            phantom_ever.validate(),
            Err(FleetCapabilityError::EverActivatedFormatBitsNotInHistory { .. })
        ));

        // Activated bit absent from history fails closed.
        let unrecorded_active = ClusterCapabilityManifest {
            schema_version: CLUSTER_CAPABILITIES_SCHEMA_VERSION,
            cluster_id: "cluster-unrecorded-active".to_string(),
            generation: 1,
            bootstrap_origin: BootstrapOrigin::Upgraded,
            activated_bits: CapabilityBits::RPC_BODY_DIGEST_STRICT_V1,
            ever_activated_format_bits: CapabilityBits::EMPTY,
            min_reader_floor_bits: CapabilityBits::EMPTY,
            converged_topology_fingerprint: "topo-a".to_string(),
            activated_at_unix: 1_764_920_000,
            history: vec![CapabilityHistoryEntry {
                generation: 1,
                trigger: CapabilityActivationTrigger::ManualEnv,
                added_bits: CapabilityBits::EMPTY,
                topology_fingerprint: "topo-a".to_string(),
                timestamp_unix: 1_764_920_000,
            }],
        };
        assert!(matches!(
            unrecorded_active.validate(),
            Err(FleetCapabilityError::ActivatedBitsNotInHistory { .. })
        ));
    }

    #[test]
    fn manifest_transition_enforces_cas_monotonicity_and_a4_reversibility() {
        let gen1 = ClusterCapabilityManifest {
            schema_version: CLUSTER_CAPABILITIES_SCHEMA_VERSION,
            cluster_id: "cluster-upgrade".to_string(),
            generation: 1,
            bootstrap_origin: BootstrapOrigin::Upgraded,
            activated_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1 | CapabilityBits::RPC_BODY_DIGEST_STRICT_V1,
            ever_activated_format_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
            min_reader_floor_bits: CapabilityBits::SHARD_INTEGRITY_READ_REPAIR_V1,
            converged_topology_fingerprint: "topo-a".to_string(),
            activated_at_unix: 1_764_920_000,
            history: vec![CapabilityHistoryEntry {
                generation: 1,
                trigger: CapabilityActivationTrigger::FleetConverged,
                added_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1 | CapabilityBits::RPC_BODY_DIGEST_STRICT_V1,
                topology_fingerprint: "topo-a".to_string(),
                timestamp_unix: 1_764_920_000,
            }],
        };

        // Valid monotonic upgrade: adds A2, keeps A1 in ever_activated_format_bits, disables A4 cleanly.
        let gen2_valid = ClusterCapabilityManifest {
            generation: 2,
            activated_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1 | CapabilityBits::MULTIPART_SEGMENT_NONCE_WRITE_V1,
            ever_activated_format_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1
                | CapabilityBits::MULTIPART_SEGMENT_NONCE_WRITE_V1,
            min_reader_floor_bits: CapabilityBits::SHARD_INTEGRITY_READ_REPAIR_V1
                | CapabilityBits::MULTIPART_SEGMENT_NONCE_READ_V1,
            activated_at_unix: 1_764_920_900,
            history: vec![
                gen1.history[0].clone(),
                CapabilityHistoryEntry {
                    generation: 2,
                    trigger: CapabilityActivationTrigger::FleetConverged,
                    added_bits: CapabilityBits::MULTIPART_SEGMENT_NONCE_WRITE_V1,
                    topology_fingerprint: "topo-a".to_string(),
                    timestamp_unix: 1_764_920_900,
                },
            ],
            ..gen1.clone()
        };
        ClusterCapabilityManifest::validate_transition(&gen1, &gen2_valid)
            .expect("monotonic CAS upgrade and A4 deactivation must succeed");

        // Out-of-order CAS generation (skip or replay) rejected.
        let mut skipped_gen = gen2_valid.clone();
        skipped_gen.generation = 3;
        skipped_gen.history.push(CapabilityHistoryEntry {
            generation: 3,
            trigger: CapabilityActivationTrigger::FleetConverged,
            added_bits: CapabilityBits::EMPTY,
            topology_fingerprint: "topo-a".to_string(),
            timestamp_unix: 1_764_921_000,
        });
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &skipped_gen),
            Err(FleetCapabilityError::GenerationTransitionMismatch { expected: 2, actual: 3 })
        ));
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &gen1),
            Err(FleetCapabilityError::GenerationTransitionMismatch { expected: 2, actual: 1 })
        ));

        // Mismatched cluster_id rejected.
        let mut wrong_cluster = gen2_valid.clone();
        wrong_cluster.cluster_id = "other-cluster".to_string();
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &wrong_cluster),
            Err(FleetCapabilityError::ClusterIdMismatch)
        ));

        // Changing bootstrap_origin rejected (using a standalone-valid Fresh gen-2 manifest).
        let mut wrong_origin = sample_fresh_manifest();
        wrong_origin.cluster_id = gen1.cluster_id.clone();
        wrong_origin.generation = 2;
        wrong_origin.history.push(CapabilityHistoryEntry {
            generation: 2,
            trigger: CapabilityActivationTrigger::FleetConverged,
            added_bits: CapabilityBits::EMPTY,
            topology_fingerprint: "topo-sha256-v1".to_string(),
            timestamp_unix: 1_764_920_900,
        });
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &wrong_origin),
            Err(FleetCapabilityError::BootstrapOriginMismatch {
                expected: BootstrapOrigin::Upgraded,
                actual: BootstrapOrigin::Fresh,
            })
        ));

        // Clearing ever_activated_format_bits without rewriting history fails standalone validate().
        let mut regressed_format_unrewritten = gen2_valid.clone();
        regressed_format_unrewritten.activated_bits = CapabilityBits::EMPTY;
        regressed_format_unrewritten.ever_activated_format_bits = CapabilityBits::EMPTY;
        regressed_format_unrewritten.min_reader_floor_bits = CapabilityBits::EMPTY;
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &regressed_format_unrewritten),
            Err(FleetCapabilityError::HistoricalFormatBitsNotRecorded { .. })
        ));

        // Even with a standalone-valid rewritten empty history, clearing ever_activated_format_bits
        // is rejected by validate_transition().
        let regressed_format = ClusterCapabilityManifest {
            schema_version: CLUSTER_CAPABILITIES_SCHEMA_VERSION,
            cluster_id: gen1.cluster_id.clone(),
            generation: 2,
            bootstrap_origin: BootstrapOrigin::Upgraded,
            activated_bits: CapabilityBits::EMPTY,
            ever_activated_format_bits: CapabilityBits::EMPTY,
            min_reader_floor_bits: CapabilityBits::EMPTY,
            converged_topology_fingerprint: "topo-a".to_string(),
            activated_at_unix: 1_764_920_900,
            history: vec![
                CapabilityHistoryEntry {
                    generation: 1,
                    trigger: CapabilityActivationTrigger::ManualEnv,
                    added_bits: CapabilityBits::EMPTY,
                    topology_fingerprint: "topo-a".to_string(),
                    timestamp_unix: 1_764_920_000,
                },
                CapabilityHistoryEntry {
                    generation: 2,
                    trigger: CapabilityActivationTrigger::KillSwitch,
                    added_bits: CapabilityBits::EMPTY,
                    topology_fingerprint: "topo-a".to_string(),
                    timestamp_unix: 1_764_920_900,
                },
            ],
        };
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &regressed_format),
            Err(FleetCapabilityError::EverActivatedFormatBitsRegressed { .. })
        ));

        // Regressing min_reader_floor_bits rejected even when ever_activated_format_bits & history stay intact.
        let mut gen1_extra_floor = gen1.clone();
        gen1_extra_floor.min_reader_floor_bits |= CapabilityBits::RPC_BODY_DIGEST_SIGN_V1;
        let mut regressed_floor = gen1.clone();
        regressed_floor.generation = 2;
        regressed_floor.history.push(CapabilityHistoryEntry {
            generation: 2,
            trigger: CapabilityActivationTrigger::FleetConverged,
            added_bits: CapabilityBits::EMPTY,
            topology_fingerprint: "topo-a".to_string(),
            timestamp_unix: 1_764_920_900,
        });
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1_extra_floor, &regressed_floor),
            Err(FleetCapabilityError::MinReaderFloorRegressed { .. })
        ));

        // Copilot #discussion_r4812502980: deleted, truncated, rewritten, missing, or inconsistent
        // history entries across transitions must be rejected.
        let mut cleared_history = gen2_valid.clone();
        cleared_history.history.clear();
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &cleared_history),
            Err(FleetCapabilityError::InvalidHistoryLength { expected: 2, actual: 0 })
        ));

        let mut missing_new_entry = gen2_valid.clone();
        missing_new_entry.history.pop();
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &missing_new_entry),
            Err(FleetCapabilityError::InvalidHistoryLength { expected: 2, actual: 1 })
        ));

        let mut rewritten_prior_entry = gen2_valid.clone();
        rewritten_prior_entry.history[0].topology_fingerprint = "tampered-topo".to_string();
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &rewritten_prior_entry),
            Err(FleetCapabilityError::HistoryNotPreserved)
        ));

        let mut inconsistent_added_bits_extra = gen2_valid.clone();
        inconsistent_added_bits_extra.history[1].added_bits =
            CapabilityBits::SHARD_INTEGRITY_WRITE_V1 | CapabilityBits::MULTIPART_SEGMENT_NONCE_WRITE_V1;
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &inconsistent_added_bits_extra),
            Err(FleetCapabilityError::HistoryAddedBitsMismatch {
                expected,
                actual,
            }) if expected == CapabilityBits::MULTIPART_SEGMENT_NONCE_WRITE_V1
                && actual == (CapabilityBits::SHARD_INTEGRITY_WRITE_V1 | CapabilityBits::MULTIPART_SEGMENT_NONCE_WRITE_V1)
        ));

        let mut inconsistent_added_bits_empty = gen1.clone();
        inconsistent_added_bits_empty.generation = 2;
        inconsistent_added_bits_empty.activated_bits |= CapabilityBits::POLICY_BUCKET_CONFIG_PARSE_STRICT;
        inconsistent_added_bits_empty.history.push(CapabilityHistoryEntry {
            generation: 2,
            trigger: CapabilityActivationTrigger::ManualEnv,
            added_bits: CapabilityBits::EMPTY,
            topology_fingerprint: "topo-a".to_string(),
            timestamp_unix: 1_764_920_900,
        });
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &inconsistent_added_bits_empty),
            Err(FleetCapabilityError::ActivatedBitsNotInHistory { .. })
        ));

        // Valid A4 reactivation (gen2 -> gen3) and kill-switch deactivation (gen3 -> gen4).
        let gen3_reactivate_a4 = ClusterCapabilityManifest {
            generation: 3,
            activated_bits: gen2_valid.activated_bits | CapabilityBits::RPC_BODY_DIGEST_STRICT_V1,
            activated_at_unix: 1_764_921_200,
            history: {
                let mut h = gen2_valid.history.clone();
                h.push(CapabilityHistoryEntry {
                    generation: 3,
                    trigger: CapabilityActivationTrigger::FleetConverged,
                    added_bits: CapabilityBits::RPC_BODY_DIGEST_STRICT_V1,
                    topology_fingerprint: "topo-a".to_string(),
                    timestamp_unix: 1_764_921_200,
                });
                h
            },
            ..gen2_valid.clone()
        };
        ClusterCapabilityManifest::validate_transition(&gen2_valid, &gen3_reactivate_a4)
            .expect("A4 reactivation must record A4 in appended history entry");

        let gen4_kill_switch = ClusterCapabilityManifest {
            generation: 4,
            activated_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
            activated_at_unix: 1_764_921_500,
            history: {
                let mut h = gen3_reactivate_a4.history.clone();
                h.push(CapabilityHistoryEntry {
                    generation: 4,
                    trigger: CapabilityActivationTrigger::KillSwitch,
                    added_bits: CapabilityBits::EMPTY,
                    topology_fingerprint: "topo-a".to_string(),
                    timestamp_unix: 1_764_921_500,
                });
                h
            },
            ..gen3_reactivate_a4.clone()
        };
        ClusterCapabilityManifest::validate_transition(&gen3_reactivate_a4, &gen4_kill_switch)
            .expect("kill-switch deactivation with preserved format watermarks and EMPTY added_bits must succeed");

        // Attempting to put A4 into ever_activated_format_bits rejected.
        let mut a4_promoted_to_format = gen2_valid;
        a4_promoted_to_format.ever_activated_format_bits |= CapabilityBits::RPC_BODY_DIGEST_STRICT_V1;
        assert!(matches!(
            ClusterCapabilityManifest::validate_transition(&gen1, &a4_promoted_to_format),
            Err(FleetCapabilityError::InvalidEverActivatedFormatBits { .. })
        ));
    }

    #[test]
    fn tri_state_override_parsing_and_precedence() {
        assert_eq!(TriStateOverride::parse_str(None).expect("none => auto"), TriStateOverride::Auto);
        assert_eq!(TriStateOverride::parse_str(Some("")).expect("empty => auto"), TriStateOverride::Auto);
        assert_eq!(
            TriStateOverride::parse_str(Some("  AUTO ")).expect("auto => auto"),
            TriStateOverride::Auto
        );
        for token in ["true", "TRUE", "1", "yes", "on", "enabled"] {
            assert_eq!(TriStateOverride::parse_str(Some(token)).expect("true token"), TriStateOverride::ForceTrue);
        }
        for token in ["false", "FALSE", "0", "no", "off", "disabled"] {
            assert_eq!(
                TriStateOverride::parse_str(Some(token)).expect("false token"),
                TriStateOverride::ForceFalse
            );
        }
        assert!(matches!(
            TriStateOverride::parse_str(Some("maybe")),
            Err(FleetCapabilityError::InvalidTriStateOverride)
        ));

        // Named tokens (e.g. bucket config parse mode strict/permissive).
        assert_eq!(
            TriStateOverride::parse_named_str(Some("strict"), "strict", "permissive").expect("strict"),
            TriStateOverride::ForceTrue
        );
        assert_eq!(
            TriStateOverride::parse_named_str(Some("PERMISSIVE"), "strict", "permissive").expect("permissive"),
            TriStateOverride::ForceFalse
        );
        assert_eq!(
            TriStateOverride::parse_named_str(Some("auto"), "strict", "permissive").expect("auto"),
            TriStateOverride::Auto
        );
        assert!(matches!(
            TriStateOverride::parse_named_str(Some("true"), "strict", "permissive"),
            Err(FleetCapabilityError::InvalidTriStateOverride)
        ));

        // Kill-switch (ForceFalse) always wins regardless of runtime bit or legacy default.
        for runtime_bit in [false, true] {
            for legacy_default in [false, true] {
                assert!(!resolve_effective(TriStateOverride::ForceFalse, runtime_bit, legacy_default));
                assert!(resolve_effective(TriStateOverride::ForceTrue, runtime_bit, legacy_default));
                assert_eq!(
                    resolve_effective(TriStateOverride::Auto, runtime_bit, legacy_default),
                    runtime_bit || legacy_default
                );
            }
        }

        // Inverted polarity check (e.g., legacy nonce fallback: disable bit clears fallback on Fresh).
        let fresh_fallback_enabled = !resolve_effective(TriStateOverride::Auto.invert(), true, false);
        assert!(!fresh_fallback_enabled, "fresh cluster disables legacy fallback when unset");
        let upgraded_fallback_enabled = !resolve_effective(TriStateOverride::Auto.invert(), false, false);
        assert!(upgraded_fallback_enabled, "upgraded cluster preserves legacy fallback when unset");
        let fresh_forced_on = !resolve_effective(TriStateOverride::ForceTrue.invert(), true, false);
        assert!(fresh_forced_on, "explicit true re-enables legacy fallback even on Fresh");
        let upgraded_forced_off = !resolve_effective(TriStateOverride::ForceFalse.invert(), false, false);
        assert!(!upgraded_forced_off, "explicit false disables legacy fallback even on Upgraded");
        assert_eq!(TriStateOverride::ForceTrue.invert(), TriStateOverride::ForceFalse);
        assert_eq!(TriStateOverride::ForceFalse.invert(), TriStateOverride::ForceTrue);
    }

    #[test]
    fn fleet_capability_runtime_lock_free_concurrent_load_store_and_manifest_reload() {
        let runtime = Arc::new(FleetCapabilityRuntime::new());
        assert_eq!(runtime.load(), CapabilityBits::EMPTY);
        assert_eq!(runtime.generation(), 0);
        assert!(!runtime.is_active(CapabilityBits::SHARD_INTEGRITY_WRITE_V1));

        // Reload from valid fresh manifest publishes activated bits and generation.
        let fresh = sample_fresh_manifest();
        let prev = runtime
            .reload_from_manifest(&fresh)
            .expect("valid manifest must reload into runtime");
        assert_eq!(prev, CapabilityBits::EMPTY);
        assert_eq!(runtime.load(), CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK);
        assert_eq!(runtime.generation(), 1);
        assert!(runtime.is_active(CapabilityBits::SHARD_INTEGRITY_WRITE_V1));

        // Invalid manifest must leave runtime untouched.
        let mut invalid = fresh;
        invalid.cluster_id.clear();
        assert!(runtime.reload_from_manifest(&invalid).is_err());
        assert_eq!(runtime.load(), CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK);

        // Concurrent readers and writer observe only whole published bitmasks.
        let states = [
            CapabilityBits::EMPTY,
            CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
            CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK,
            CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK,
        ];
        let barrier = Arc::new(Barrier::new(5));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let rt = Arc::clone(&runtime);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for _ in 0..2_000 {
                    let observed = rt.load();
                    assert!(states.contains(&observed), "observed torn or unexpected capability bitmask: {observed}");
                }
            }));
        }
        let writer_rt = Arc::clone(&runtime);
        let writer_barrier = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            writer_barrier.wait();
            for i in 0..2_000 {
                let next = states[i % states.len()];
                writer_rt.store(next);
            }
            let _ = writer_rt.reload(CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK);
        }));
        for handle in handles {
            handle.join().expect("concurrent runtime thread must not panic");
        }
        assert_eq!(runtime.load(), CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK);

        // Process-global runtime remains zero-initialized in PR 1 (zero behavior change).
        assert_eq!(fleet_capability_runtime().load(), CapabilityBits::EMPTY);
    }

    #[test]
    fn fleet_capability_runtime_reload_from_manifest_is_monotonic_under_concurrency() {
        let gen1 = sample_fresh_manifest();
        let gen2 = ClusterCapabilityManifest {
            generation: 2,
            activated_bits: CapabilityBits::FRESH_DEFAULT_ACTIVATED_MASK.difference(CapabilityBits::RPC_BODY_DIGEST_STRICT_V1),
            activated_at_unix: 1_764_920_500,
            history: {
                let mut h = gen1.history.clone();
                h.push(CapabilityHistoryEntry {
                    generation: 2,
                    trigger: CapabilityActivationTrigger::KillSwitch,
                    added_bits: CapabilityBits::EMPTY,
                    topology_fingerprint: "topo-sha256-v1".to_string(),
                    timestamp_unix: 1_764_920_500,
                });
                h
            },
            ..gen1.clone()
        };
        let gen3 = ClusterCapabilityManifest {
            generation: 3,
            activated_bits: gen2.activated_bits | CapabilityBits::POLICY_KMS_ENFORCE_SSE_KEY_POLICY,
            activated_at_unix: 1_764_920_900,
            history: {
                let mut h = gen2.history.clone();
                h.push(CapabilityHistoryEntry {
                    generation: 3,
                    trigger: CapabilityActivationTrigger::ManualEnv,
                    added_bits: CapabilityBits::POLICY_KMS_ENFORCE_SSE_KEY_POLICY,
                    topology_fingerprint: "topo-sha256-v1".to_string(),
                    timestamp_unix: 1_764_920_900,
                });
                h
            },
            ..gen2.clone()
        };

        let runtime = Arc::new(FleetCapabilityRuntime::new());
        runtime.reload_from_manifest(&gen2).expect("gen2 reload succeeds");
        assert_eq!(runtime.generation(), 2);
        assert_eq!(runtime.load(), gen2.activated_bits);

        // Stale gen1 reload must be rejected without mutating activated_bits or generation.
        assert!(matches!(
            runtime.reload_from_manifest(&gen1),
            Err(FleetCapabilityError::StaleRuntimeManifestGeneration { current: 2, manifest: 1 })
        ));
        assert_eq!(runtime.generation(), 2);
        assert_eq!(runtime.load(), gen2.activated_bits);

        // Same-generation idempotent reload succeeds.
        runtime
            .reload_from_manifest(&gen2)
            .expect("idempotent same-generation reload succeeds");
        assert_eq!(runtime.generation(), 2);

        // Concurrent reloads across gen1/gen2/gen3 must never regress generation and must converge on gen3.
        let race_rt = Arc::new(FleetCapabilityRuntime::new());
        let barrier = Arc::new(Barrier::new(4));
        let mut handles = Vec::new();
        for manifest in [gen1, gen2, gen3.clone()] {
            let rt = Arc::clone(&race_rt);
            let b = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                b.wait();
                for _ in 0..200 {
                    let _ = rt.reload_from_manifest(&manifest);
                }
            }));
        }
        let obs_rt = Arc::clone(&race_rt);
        let obs_b = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            obs_b.wait();
            let mut max_seen_gen = 0u64;
            for _ in 0..1_000 {
                let g = obs_rt.generation();
                assert!(g >= max_seen_gen, "runtime generation regressed from {max_seen_gen} to {g}");
                max_seen_gen = g;
            }
        }));
        for handle in handles {
            handle.join().expect("concurrent manifest reload thread must not panic");
        }
        assert_eq!(race_rt.generation(), 3);
        assert_eq!(race_rt.load(), gen3.activated_bits);
    }

    proptest! {
        #[test]
        fn manifest_parser_never_panics_on_arbitrary_bytes(bytes in proptest::collection::vec(any::<u8>(), 0..512)) {
            if let Ok(manifest) = ClusterCapabilityManifest::from_json_bytes(&bytes) {
                prop_assert!(manifest.validate().is_ok());
                prop_assert_eq!(manifest.schema_version, CLUSTER_CAPABILITIES_SCHEMA_VERSION);
                prop_assert!(!manifest.cluster_id.trim().is_empty());
                prop_assert!(manifest.ever_activated_format_bits.is_subset_of(CapabilityBits::PERSISTENT_FORMAT_WRITE_MASK));
                prop_assert!(manifest.min_reader_floor_bits.contains(
                    required_reader_floor_for_format_bits(manifest.ever_activated_format_bits)
                ));
            }
        }

        #[test]
        fn tri_state_parser_never_panics_on_arbitrary_strings(raw in ".*") {
            let _ = TriStateOverride::parse_str(Some(&raw));
        }
    }
}
