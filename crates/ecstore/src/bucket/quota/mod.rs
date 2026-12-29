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

pub mod checker;
pub(crate) mod reservation;

use crate::error::Result;
use rustfs_config::{
    QUOTA_API_PATH, QUOTA_EXCEEDED_ERROR_CODE, QUOTA_INTERNAL_ERROR_CODE, QUOTA_INVALID_CONFIG_ERROR_CODE,
    QUOTA_NOT_FOUND_ERROR_CODE,
};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use thiserror::Error;
use time::OffsetDateTime;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum QuotaType {
    /// Hard quota accounting.
    #[default]
    #[serde(alias = "HARD", alias = "hard")]
    Hard,
}

pub const QUOTA_RESERVATION_PROTOCOL_V1: u32 = 1;
/// Sharded durable reservations. Older nodes reject this protocol instead of
/// silently falling back to the single-ledger protocol.
pub const QUOTA_RESERVATION_PROTOCOL_V2: u32 = 2;

/// Bucket quota configuration. quota_type defaults to Hard when omitted.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct BucketQuota {
    pub quota: Option<u64>,
    /// Defaults to Hard when missing.
    pub quota_type: QuotaType,
    /// Durable reservation protocol, retained while the bucket is unlimited.
    /// The active wire format gives older nodes a zero hard quota.
    pub reservation_protocol: Option<u32>,
    /// Timestamp when this quota configuration was set (for audit purposes)
    pub created_at: Option<OffsetDateTime>,
    /// Accept updated_at for compatibility; not used.
    pub updated_at: Option<OffsetDateTime>,
}

#[derive(Deserialize, Serialize)]
struct BucketQuotaWire {
    #[serde(default)]
    quota: Option<u64>,
    #[serde(default)]
    quota_type: QuotaType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reservation_protocol: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reservation_quota: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    retained_reservation_protocol: Option<u32>,
    #[serde(default, with = "time::serde::rfc3339::option")]
    created_at: Option<OffsetDateTime>,
    #[serde(default, with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    updated_at: Option<OffsetDateTime>,
}

impl Serialize for BucketQuota {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let durable = self.uses_durable_reservations();
        let retained_reservation_protocol = self
            .reservation_protocol
            .filter(|_| self.quota.is_none() && !self.has_unsupported_reservation_protocol());
        BucketQuotaWire {
            quota: if durable { Some(0) } else { self.quota },
            quota_type: self.quota_type.clone(),
            reservation_protocol: self.reservation_protocol.filter(|_| retained_reservation_protocol.is_none()),
            reservation_quota: if durable { self.quota } else { None },
            // Readers predating retained protocols still see an unlimited quota.
            retained_reservation_protocol,
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for BucketQuota {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = BucketQuotaWire::deserialize(deserializer)?;
        if let Some(protocol) = wire.retained_reservation_protocol {
            if !matches!(protocol, QUOTA_RESERVATION_PROTOCOL_V1 | QUOTA_RESERVATION_PROTOCOL_V2) {
                return Err(D::Error::custom("unsupported retained reservation protocol"));
            }
            if wire.quota.is_some() || wire.reservation_protocol.is_some() || wire.reservation_quota.is_some() {
                return Err(D::Error::custom("retained reservation protocol requires an unlimited quota"));
            }
        }
        let quota = if matches!(
            wire.reservation_protocol,
            Some(QUOTA_RESERVATION_PROTOCOL_V1) | Some(QUOTA_RESERVATION_PROTOCOL_V2)
        ) {
            Some(
                wire.reservation_quota
                    .ok_or_else(|| D::Error::custom("reservation_quota is required for reservation protocol v1"))?,
            )
        } else {
            wire.quota
        };
        Ok(Self {
            quota,
            quota_type: wire.quota_type,
            reservation_protocol: wire.reservation_protocol.or(wire.retained_reservation_protocol),
            created_at: wire.created_at,
            updated_at: wire.updated_at,
        })
    }
}

impl BucketQuota {
    /// Serialize to JSON bytes. Same format as parse_all_configs.
    pub fn marshal_msg(&self) -> Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(Into::into)
    }

    /// Deserialize from JSON bytes. Same format as parse_all_configs.
    pub fn unmarshal(buf: &[u8]) -> Result<Self> {
        serde_json::from_slice(buf).map_err(Into::into)
    }

    pub fn new(quota: Option<u64>) -> Self {
        let now = OffsetDateTime::now_utc();
        // Windows cannot preload libfaketime. Only the parity test build can
        // supply the release writer's creation time as the quota clock input.
        #[cfg(all(windows, feature = "e2e-test-hooks"))]
        let now = std::env::var("RUSTFS_E2E_QUOTA_CREATED_AT")
            .ok()
            .and_then(|value| OffsetDateTime::parse(&value, &time::format_description::well_known::Rfc3339).ok())
            .unwrap_or(now);
        Self {
            quota,
            quota_type: QuotaType::Hard,
            reservation_protocol: quota.map(|_| QUOTA_RESERVATION_PROTOCOL_V1),
            created_at: Some(now),
            updated_at: None,
        }
    }

    /// Creates a quota using the sharded durable reservation protocol.
    /// Deployment must complete the mixed-version rollout before enabling it;
    /// older nodes fail closed when they see protocol v2.
    pub fn new_sharded(quota: u64) -> Self {
        let mut config = Self::new(Some(quota));
        config.reservation_protocol = Some(QUOTA_RESERVATION_PROTOCOL_V2);
        config
    }

    pub fn get_quota_limit(&self) -> Option<u64> {
        self.quota
    }

    pub fn uses_durable_reservations(&self) -> bool {
        self.quota.is_some()
            && matches!(
                self.reservation_protocol,
                Some(QUOTA_RESERVATION_PROTOCOL_V1) | Some(QUOTA_RESERVATION_PROTOCOL_V2)
            )
    }

    pub fn uses_sharded_reservations(&self) -> bool {
        self.quota.is_some() && self.reservation_protocol == Some(QUOTA_RESERVATION_PROTOCOL_V2)
    }

    pub fn has_unsupported_reservation_protocol(&self) -> bool {
        self.reservation_protocol
            .is_some_and(|version| !matches!(version, QUOTA_RESERVATION_PROTOCOL_V1 | QUOTA_RESERVATION_PROTOCOL_V2))
    }

    /// A limit saved before the reservation protocols existed: its writes
    /// are still admitted from scanner usage snapshots. Durable and unknown
    /// future protocols are never rewritten.
    pub fn needs_reservation_protocol_migration(&self) -> bool {
        self.quota.is_some() && self.reservation_protocol.is_none()
    }

    /// The same limit and type re-expressed under the sharded durable
    /// reservation protocol; `created_at` is kept for audit continuity.
    /// `None` when the quota is not a migration candidate.
    pub fn migrated_to_sharded_reservations(&self) -> Option<Self> {
        self.needs_reservation_protocol_migration().then(|| Self {
            quota: self.quota,
            quota_type: self.quota_type.clone(),
            reservation_protocol: Some(QUOTA_RESERVATION_PROTOCOL_V2),
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }

    pub fn check_operation_allowed(&self, current_usage: u64, operation_size: u64) -> bool {
        if operation_size == 0 {
            return true;
        }
        if let Some(quota_limit) = self.quota {
            current_usage.saturating_add(operation_size) <= quota_limit
        } else {
            true // No quota limit
        }
    }

    pub fn get_remaining_quota(&self, current_usage: u64) -> Option<u64> {
        self.quota.map(|limit| limit.saturating_sub(current_usage))
    }
}

#[derive(Debug)]
pub struct QuotaCheckResult {
    pub allowed: bool,
    /// current_usage: None when skipped for performance (no quota configured)
    pub current_usage: Option<u64>,
    /// quota_limit: None means unlimited
    pub quota_limit: Option<u64>,
    pub operation_size: u64,
    pub remaining: Option<u64>,
    pub uses_durable_reservations: bool,
}

#[derive(Debug)]
pub enum QuotaOperation {
    PutObject,
    PostObject,
    CopyObject,
    DeleteObject,
}

/// Outcome of re-saving one bucket's quota under the sharded durable
/// reservation protocol (rustfs/backlog#2904).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuotaProtocolMigration {
    /// No quota limit is configured; nothing to migrate.
    NoQuota,
    /// The quota already uses a durable reservation protocol.
    AlreadyDurable { reservation_protocol: u32 },
    /// The quota was re-saved under the sharded protocol at this revision.
    Migrated {
        reservation_protocol: u32,
        updated_at: OffsetDateTime,
    },
    /// The quota was left untouched for the stated reason.
    Skipped { reason: QuotaMigrationSkipReason },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaMigrationSkipReason {
    /// A reservation protocol this node does not understand; rewriting it
    /// would downgrade a newer fleet's quota.
    UnsupportedReservationProtocol,
    /// The quota configuration changed between the cached read and the
    /// guarded write; the newer configuration wins.
    QuotaRevisionChanged,
    /// The bucket was replaced or removed since the cached read.
    BucketIncarnationChanged,
}

impl QuotaMigrationSkipReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnsupportedReservationProtocol => "unsupported_reservation_protocol",
            Self::QuotaRevisionChanged => "quota_revision_changed",
            Self::BucketIncarnationChanged => "bucket_incarnation_changed",
        }
    }
}

#[derive(Debug, Error)]
pub enum QuotaError {
    #[error("Bucket quota exceeded: current={current}, limit={limit}, operation={operation}")]
    QuotaExceeded { current: u64, limit: u64, operation: u64 },
    #[error("Quota configuration not found for bucket: {bucket}")]
    ConfigNotFound { bucket: String },
    #[error("Authoritative data usage is unavailable for bucket: {bucket}")]
    UsageUnavailable { bucket: String },
    #[error("Invalid quota configuration: {reason}")]
    InvalidConfig { reason: String },
    #[error("Storage error: {0}")]
    StorageError(#[from] crate::error::StorageError),
}

#[derive(Debug, Serialize)]
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub struct QuotaErrorResponse {
    #[serde(rename = "Code")]
    pub code: String,
    #[serde(rename = "Message")]
    pub message: String,
    #[serde(rename = "Resource")]
    pub resource: String,
    // External quota error contract follows the existing PascalCase error schema.
    #[serde(rename = "RequestId")]
    pub request_id: String,
    #[serde(rename = "HostId")]
    pub host_id: String,
}

impl QuotaErrorResponse {
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub fn new(quota_error: &QuotaError, request_id: &str, host_id: &str) -> Self {
        match quota_error {
            QuotaError::QuotaExceeded { .. } => Self {
                code: QUOTA_EXCEEDED_ERROR_CODE.to_string(),
                message: quota_error.to_string(),
                resource: QUOTA_API_PATH.to_string(),
                request_id: request_id.to_string(),
                host_id: host_id.to_string(),
            },
            QuotaError::ConfigNotFound { .. } => Self {
                code: QUOTA_NOT_FOUND_ERROR_CODE.to_string(),
                message: quota_error.to_string(),
                resource: QUOTA_API_PATH.to_string(),
                request_id: request_id.to_string(),
                host_id: host_id.to_string(),
            },
            QuotaError::InvalidConfig { .. } => Self {
                code: QUOTA_INVALID_CONFIG_ERROR_CODE.to_string(),
                message: quota_error.to_string(),
                resource: QUOTA_API_PATH.to_string(),
                request_id: request_id.to_string(),
                host_id: host_id.to_string(),
            },
            QuotaError::UsageUnavailable { .. } | QuotaError::StorageError(_) => Self {
                code: QUOTA_INTERNAL_ERROR_CODE.to_string(),
                message: quota_error.to_string(),
                resource: QUOTA_API_PATH.to_string(),
                request_id: request_id.to_string(),
                host_id: host_id.to_string(),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    /// Legacy format: quota, created_at, updated_at (no quota_type)
    #[test]
    fn deserialize_format_without_quota_type() {
        let json = r#"{"quota":1073741824,"created_at":"2024-01-01T00:00:00Z","updated_at":"2024-01-01T00:00:00Z"}"#;
        let q: BucketQuota = serde_json::from_slice(json.as_bytes()).expect("should parse");
        assert_eq!(q.quota, Some(1073741824));
        assert_eq!(q.quota_type, QuotaType::Hard);
        assert!(q.created_at.is_some());
        assert!(q.updated_at.is_some());
    }

    /// RustFS format: quota, quota_type, created_at
    #[test]
    fn deserialize_rustfs_format() {
        let json = r#"{"quota":1073741824,"quota_type":"Hard","created_at":"2024-01-01T00:00:00Z"}"#;
        let q: BucketQuota = serde_json::from_slice(json.as_bytes()).expect("should parse");
        assert_eq!(q.quota, Some(1073741824));
        assert_eq!(q.quota_type, QuotaType::Hard);
        assert!(q.created_at.is_some());
        assert!(q.created_at.is_some_and(|t| t.unix_timestamp() == 1704067200));
    }

    /// E2E format uses "HARD" (uppercase)
    #[test]
    fn deserialize_quota_type_hard_uppercase() {
        let json = r#"{"quota":2048,"quota_type":"HARD"}"#;
        let q: BucketQuota = serde_json::from_slice(json.as_bytes()).expect("should parse");
        assert_eq!(q.quota_type, QuotaType::Hard);
    }

    /// marshal_msg/unmarshal use JSON, same as parse_all_configs
    #[test]
    fn marshal_unmarshal_roundtrip() {
        let q = BucketQuota::new(Some(1073741824));
        let buf = q.marshal_msg().expect("marshal");
        let restored = BucketQuota::unmarshal(&buf).expect("unmarshal");
        assert_eq!(q.quota, restored.quota);
        assert_eq!(restored.quota_type, QuotaType::Hard);
        assert_eq!(restored.reservation_protocol, Some(QUOTA_RESERVATION_PROTOCOL_V1));
    }

    #[test]
    fn clearing_quota_keeps_the_legacy_compatible_type() {
        let quota = BucketQuota::new(None);

        assert_eq!(quota.quota_type, QuotaType::Hard);
        assert_eq!(quota.reservation_protocol, None);
        assert!(!quota.uses_durable_reservations());
    }

    #[test]
    fn unlimited_quota_retains_its_protocol_without_activating_the_ledger() {
        for protocol in [QUOTA_RESERVATION_PROTOCOL_V1, QUOTA_RESERVATION_PROTOCOL_V2] {
            let mut quota = BucketQuota::new(None);
            quota.reservation_protocol = Some(protocol);
            let json = serde_json::to_value(&quota).expect("encode unlimited quota");
            assert!(json["quota"].is_null());
            assert!(json.get("reservation_protocol").is_none());
            assert!(json.get("reservation_quota").is_none());
            assert_eq!(json["retained_reservation_protocol"], protocol);

            let restored: BucketQuota = serde_json::from_value(json).expect("decode unlimited quota");
            assert_eq!(restored, quota);
            assert!(!restored.uses_durable_reservations());
            assert!(!restored.uses_sharded_reservations());
        }
    }

    proptest::proptest! {
        #[test]
        fn retained_protocol_rejects_fields_for_active_quota(
            protocol in proptest::sample::select(vec![QUOTA_RESERVATION_PROTOCOL_V1, QUOTA_RESERVATION_PROTOCOL_V2]),
            value in proptest::num::u64::ANY,
            field in proptest::sample::select(vec!["quota", "reservation_quota", "reservation_protocol"]),
        ) {
            let mut quota = serde_json::json!({"retained_reservation_protocol": protocol});
            quota[field] = if field == "reservation_protocol" { protocol.into() } else { value.into() };
            proptest::prop_assert!(serde_json::from_value::<BucketQuota>(quota).is_err());
        }
    }

    #[test]
    fn durable_quota_makes_legacy_nodes_fail_closed() {
        let json = serde_json::to_vec(&BucketQuota::new(Some(2048))).expect("durable quota should serialize");
        let quota: BucketQuota = serde_json::from_slice(&json).expect("current quota version should parse");
        assert!(quota.uses_durable_reservations());
        assert_eq!(quota.quota, Some(2048));

        #[derive(Deserialize)]
        enum LegacyQuotaType {
            Hard,
        }
        #[derive(Deserialize)]
        struct LegacyBucketQuota {
            quota: Option<u64>,
            quota_type: LegacyQuotaType,
        }
        let legacy = serde_json::from_slice::<LegacyBucketQuota>(&json)
            .expect("legacy readers should ignore the reservation protocol field");
        assert_eq!(legacy.quota, Some(0));
        assert!(matches!(legacy.quota_type, LegacyQuotaType::Hard));
    }

    #[test]
    fn sharded_quota_roundtrips_with_authoritative_reservation_quota() {
        let quota = BucketQuota::new_sharded(4096);
        let json = serde_json::to_value(&quota).expect("sharded quota should serialize");
        assert_eq!(json["quota"], 0);
        assert_eq!(json["reservation_protocol"], QUOTA_RESERVATION_PROTOCOL_V2);
        assert_eq!(json["reservation_quota"], 4096);
        let restored: BucketQuota = serde_json::from_value(json).expect("sharded quota should parse");
        assert_eq!(restored.quota, Some(4096));
        assert!(restored.uses_sharded_reservations());
    }

    #[test]
    fn unknown_reservation_protocol_does_not_activate_any_known_protocol() {
        let quota: BucketQuota =
            serde_json::from_str(r#"{"quota":0,"quota_type":"Hard","reservation_protocol":3,"reservation_quota":2048}"#)
                .expect("future protocol should remain parseable");

        assert!(!quota.uses_durable_reservations());
        assert!(quota.has_unsupported_reservation_protocol());
    }

    #[test]
    fn unsupported_protocol_is_not_serialized_as_a_retained_protocol() {
        let quota: BucketQuota = serde_json::from_str(r#"{"quota":null,"reservation_protocol":3}"#)
            .expect("legacy unknown protocol should remain parseable");
        let encoded = serde_json::to_value(&quota).expect("encode unknown protocol");
        assert_eq!(encoded["reservation_protocol"], 3);
        assert!(encoded.get("retained_reservation_protocol").is_none());
        assert!(serde_json::from_str::<BucketQuota>(r#"{"retained_reservation_protocol":3}"#).is_err());
    }

    #[test]
    fn reservation_protocol_v1_requires_reservation_quota() {
        let err = serde_json::from_str::<BucketQuota>(r#"{"quota":0,"quota_type":"Hard","reservation_protocol":1}"#)
            .expect_err("v1 without its authoritative quota must fail closed");

        assert!(err.to_string().contains("reservation_quota is required"));
    }

    /// unmarshal accepts format without quota_type
    #[test]
    fn unmarshal_format_without_quota_type() {
        let json = r#"{"quota":1073741824,"created_at":"2024-01-01T00:00:00Z","updated_at":"2024-01-01T00:00:00Z"}"#;
        let q = BucketQuota::unmarshal(json.as_bytes()).expect("should parse");
        assert_eq!(q.quota, Some(1073741824));
        assert_eq!(q.quota_type, QuotaType::Hard);
    }

    #[test]
    fn quota_error_response_serializes_request_id_as_pascal_case_contract() {
        let response = QuotaErrorResponse::new(
            &QuotaError::InvalidConfig {
                reason: "bad quota".to_string(),
            },
            "req-quota-123",
            "host-quota-1",
        );

        let value = serde_json::to_value(response).expect("quota error response should serialize");
        assert_eq!(value["RequestId"], Value::String("req-quota-123".to_string()));
        assert!(value.get("request_id").is_none(), "quota error contract must not expose request_id");
    }
}
