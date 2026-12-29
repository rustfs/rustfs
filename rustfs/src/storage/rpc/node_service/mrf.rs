// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Authenticated MRF node control. Admin permission is checked before forwarding;
//! the signed peer body preserves that actor and the exact target topology.

use futures::future::BoxFuture;
pub(crate) use rustfs_heal::heal::mrf_queue::management::MrfManagementActionResult as MrfActionResult;
use rustfs_heal::heal::mrf_queue::management::{
    self, MrfLifecycleSummary, MrfManagementAction, MrfManagementActionRequest, MrfManagementDiagnostics, MrfManagementReceipt,
    MrfResponsibilityObservation,
};
use rustfs_heal::heal::mrf_queue::{self, MrfLegacyResponsibilitySnapshot, MrfLifecycleControlError};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub(crate) const LEGACY_PROTOCOL_VERSION: u32 = rustfs_protos::MRF_LIFECYCLE_PROTOCOL_VERSION;
pub(crate) const MANAGEMENT_PROTOCOL_VERSION: u32 = 2;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct MrfLegacyResponsibilityActionRequest {
    pub(crate) action: MrfLegacyResponsibilityAction,
    pub(crate) responsibility_id: uuid::Uuid,
    pub(crate) expected_bucket_incarnation_id: Option<uuid::Uuid>,
    #[serde(default)]
    pub(crate) acknowledge_unverified_data_risk: Option<bool>,
    #[serde(default)]
    pub(crate) acknowledge_unknown_source_incarnation: Option<bool>,
    #[serde(default)]
    pub(crate) acknowledge_bucket_incarnation_mismatch: Option<bool>,
    #[serde(default)]
    pub(crate) reason: Option<String>,
    #[serde(default)]
    pub(crate) reference: Option<String>,
    #[serde(default)]
    pub(crate) request_id: Option<uuid::Uuid>,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) enum MrfLegacyResponsibilityAction {
    Refresh,
    Recheck,
    AcceptUnverifiedRisk,
}

impl MrfLegacyResponsibilityAction {
    pub(crate) fn acknowledged_state(self) -> &'static str {
        match self {
            Self::Refresh => "refreshed",
            Self::Recheck => "active",
            Self::AcceptUnverifiedRisk => "operatorAcceptedUnverified",
        }
    }
}

pub(crate) fn valid_revision(revision: &str) -> bool {
    revision.len() == 64 && revision.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub(crate) fn validate_guarded_action(
    action: &MrfLegacyResponsibilityActionRequest,
    expected_revision: &str,
) -> Result<Uuid, &'static str> {
    validate_mrf_legacy_responsibility_action(action)?;
    if !valid_revision(expected_revision) {
        return Err("expectedRevision must be 64 lowercase hexadecimal characters");
    }
    action.request_id.filter(|id| !id.is_nil()).ok_or("requestId must be non-nil")
}

pub(crate) fn validate_mrf_legacy_responsibility_action(
    action: &MrfLegacyResponsibilityActionRequest,
) -> Result<(), &'static str> {
    if action.responsibility_id.is_nil() || action.expected_bucket_incarnation_id.is_some_and(|id| id.is_nil()) {
        return Err("responsibility and bucket incarnation IDs must be non-nil");
    }
    if action.expected_bucket_incarnation_id.is_none() && !matches!(action.action, MrfLegacyResponsibilityAction::Refresh) {
        return Err("a known bucket incarnation is required for recheck and risk acceptance");
    }
    match action.action {
        MrfLegacyResponsibilityAction::Refresh | MrfLegacyResponsibilityAction::Recheck => {
            if action.acknowledge_unverified_data_risk.is_some()
                || action.acknowledge_unknown_source_incarnation.is_some()
                || action.acknowledge_bucket_incarnation_mismatch.is_some()
                || action.reason.is_some()
                || action.reference.is_some()
            {
                return Err("recheck does not accept risk-acknowledgment fields");
            }
        }
        MrfLegacyResponsibilityAction::AcceptUnverifiedRisk => {
            if action.acknowledge_unverified_data_risk != Some(true) {
                return Err("acknowledgeUnverifiedDataRisk must be true");
            }
            if action.acknowledge_unknown_source_incarnation.is_none() || action.acknowledge_bucket_incarnation_mismatch.is_none()
            {
                return Err("both source-incarnation acknowledgment fields are required");
            }
            if action
                .reason
                .as_deref()
                .is_none_or(|value| value.trim().is_empty() || value.len() > 1024)
            {
                return Err("reason is required and limited to 1024 UTF-8 bytes");
            }
            if action
                .reference
                .as_deref()
                .is_none_or(|value| value.trim().is_empty() || value.len() > 256)
            {
                return Err("reference is required and limited to 256 UTF-8 bytes");
            }
            if action.request_id.is_none_or(|request_id| request_id.is_nil()) {
                return Err("requestId must be non-nil");
            }
        }
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "camelCase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum MrfOperation {
    // A struct variant makes Serde enforce unknown-field rejection for this command.
    Summary {},
    List {
        cursor: Option<Uuid>,
        limit: usize,
    },
    Get {
        id: Uuid,
    },
    Action {
        actor: String,
        request: Box<MrfLegacyResponsibilityActionRequest>,
    },
    ListActive {
        cursor: Option<Uuid>,
        limit: usize,
    },
    ListRevisions {
        cursor: Option<Uuid>,
        limit: usize,
        parked: bool,
    },
    Diagnostics {
        id: Uuid,
    },
    Receipt {
        id: Uuid,
        request_id: Uuid,
    },
    GuardedAction {
        actor: String,
        expected_revision: String,
        request: Box<MrfLegacyResponsibilityActionRequest>,
    },
}

impl MrfOperation {
    pub(crate) const fn protocol_version(&self) -> u32 {
        match self {
            Self::Summary {} | Self::List { .. } | Self::Get { .. } | Self::Action { .. } => LEGACY_PROTOCOL_VERSION,
            Self::ListActive { .. }
            | Self::ListRevisions { .. }
            | Self::Diagnostics { .. }
            | Self::Receipt { .. }
            | Self::GuardedAction { .. } => MANAGEMENT_PROTOCOL_VERSION,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "result", rename_all = "camelCase", rename_all_fields = "camelCase")]
pub(crate) enum MrfReply {
    Summary {
        summary: MrfLifecycleSummary,
    },
    List {
        snapshot: MrfLegacyResponsibilitySnapshot,
        observed_at_ms: u64,
    },
    Revisions {
        page: management::MrfRevisionPage,
    },
    Get {
        observation: Box<MrfResponsibilityObservation>,
    },
    Action {
        action: MrfActionResult,
    },
    Diagnostics {
        diagnostics: Box<MrfManagementDiagnostics>,
    },
    Receipt {
        receipt: Box<MrfManagementReceipt>,
    },
    Error {
        code: String,
    },
}

impl MrfReply {
    pub fn is_success(&self) -> bool {
        !matches!(
            self,
            Self::Error { .. }
                | Self::Summary {
                    summary: MrfLifecycleSummary {
                        checkpoint_readable: false,
                        ..
                    }
                }
        )
    }
}

pub(crate) fn node_id(grid_host: &str) -> String {
    use sha2::{Digest, Sha256};
    hex_simd::encode_to_string(Sha256::digest(grid_host.as_bytes()), hex_simd::AsciiCase::Lower)
}

pub(crate) fn execute(operation: MrfOperation) -> BoxFuture<'static, MrfReply> {
    Box::pin(async move {
        let result = match operation {
            MrfOperation::Summary {} => management::lifecycle_summary().map(|summary| MrfReply::Summary { summary }),
            MrfOperation::List { cursor, limit } => {
                mrf_queue::list_legacy_responsibilities(cursor, limit)
                    .await
                    .map(|snapshot| MrfReply::List {
                        snapshot,
                        observed_at_ms: now_ms(),
                    })
            }
            MrfOperation::Get { id } => management::responsibility(id).await.map(|observation| MrfReply::Get {
                observation: Box::new(observation),
            }),
            MrfOperation::Action { actor, request } => execute_action(*request, actor)
                .await
                .map(|action| MrfReply::Action { action }),
            MrfOperation::ListActive { cursor, limit } => {
                management::list_active_responsibilities(cursor, limit)
                    .await
                    .map(|snapshot| MrfReply::List {
                        snapshot,
                        observed_at_ms: now_ms(),
                    })
            }
            MrfOperation::ListRevisions { cursor, limit, parked } => management::list_revisions(cursor, limit, parked)
                .await
                .map(|page| MrfReply::Revisions { page }),
            MrfOperation::Diagnostics { id } => management::diagnostics(id).await.map(|diagnostics| MrfReply::Diagnostics {
                diagnostics: Box::new(diagnostics),
            }),
            MrfOperation::Receipt { id, request_id } => {
                management::action_receipt(id, request_id)
                    .await
                    .map(|receipt| MrfReply::Receipt {
                        receipt: Box::new(receipt),
                    })
            }
            MrfOperation::GuardedAction {
                actor,
                expected_revision,
                request,
            } => execute_guarded_action(*request, actor, expected_revision)
                .await
                .map(|action| MrfReply::Action { action }),
        };
        result.unwrap_or_else(|error| MrfReply::Error {
            code: error_code(&error).into(),
        })
    })
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| u64::try_from(time.as_millis()).unwrap_or(u64::MAX))
}

fn error_code(error: &MrfLifecycleControlError) -> &'static str {
    match error {
        MrfLifecycleControlError::Busy => "busy",
        MrfLifecycleControlError::Unavailable => "unavailable",
        MrfLifecycleControlError::CheckpointUnreadable => "checkpoint_unreadable",
        MrfLifecycleControlError::StaleGeneration => "stale_generation",
        MrfLifecycleControlError::NotHeld => "not_held",
        MrfLifecycleControlError::IncarnationChanged => "incarnation_changed",
        MrfLifecycleControlError::BucketIdentityUnresolved => "identity_unresolved",
        MrfLifecycleControlError::BucketIdentityUnavailable(_) => "identity_unavailable",
        MrfLifecycleControlError::InvalidAction(_) => "invalid_action",
        MrfLifecycleControlError::Persistence => "persistence_failed",
        MrfLifecycleControlError::RevisionChanged => "revision_changed",
        MrfLifecycleControlError::RequestIdConflict => "request_id_conflict",
    }
}

const MAX_ACCEPTED_RISK_ACTOR_BYTES: usize = 256;

impl MrfLegacyResponsibilityActionRequest {
    fn required_bucket_incarnation(&self) -> Result<Uuid, MrfLifecycleControlError> {
        self.expected_bucket_incarnation_id
            .ok_or_else(|| MrfLifecycleControlError::InvalidAction("missing bucket incarnation".into()))
    }

    fn risk_acceptance(self, actor: String) -> Result<mrf_queue::MrfLegacyRiskAcceptanceRequest, MrfLifecycleControlError> {
        Ok(mrf_queue::MrfLegacyRiskAcceptanceRequest {
            responsibility_id: self.responsibility_id,
            expected_bucket_incarnation_id: self.required_bucket_incarnation()?,
            acknowledge_unknown_source_incarnation: self.acknowledge_unknown_source_incarnation == Some(true),
            acknowledge_incarnation_mismatch: self.acknowledge_bucket_incarnation_mismatch == Some(true),
            actor,
            reason: self
                .reason
                .ok_or_else(|| MrfLifecycleControlError::InvalidAction("missing reason".into()))?,
            reference: self
                .reference
                .ok_or_else(|| MrfLifecycleControlError::InvalidAction("missing reference".into()))?,
            request_id: self
                .request_id
                .ok_or_else(|| MrfLifecycleControlError::InvalidAction("missing request ID".into()))?,
        })
    }

    fn acknowledgement(&self) -> MrfActionResult {
        MrfActionResult {
            responsibility_id: self.responsibility_id,
            state: self.action.acknowledged_state().into(),
            data_verified: false,
            durable_responsibility_retained: true,
        }
    }
}

fn validate_actor(actor: &str, will_persist_actor: bool) -> Result<(), MrfLifecycleControlError> {
    if actor.trim().is_empty() || (will_persist_actor && actor.len() > MAX_ACCEPTED_RISK_ACTOR_BYTES) {
        return Err(MrfLifecycleControlError::InvalidAction("invalid authenticated actor".into()));
    }
    Ok(())
}

pub(crate) fn execute_action(
    action: MrfLegacyResponsibilityActionRequest,
    actor: String,
) -> BoxFuture<'static, Result<MrfActionResult, MrfLifecycleControlError>> {
    Box::pin(async move {
        validate_mrf_legacy_responsibility_action(&action)
            .map_err(|reason| MrfLifecycleControlError::InvalidAction(reason.into()))?;
        validate_actor(&actor, matches!(action.action, MrfLegacyResponsibilityAction::AcceptUnverifiedRisk))?;

        let acknowledgement = action.acknowledgement();
        match action.action {
            MrfLegacyResponsibilityAction::Refresh => {
                mrf_queue::refresh_legacy_responsibility(action.responsibility_id, action.expected_bucket_incarnation_id).await?;
            }
            MrfLegacyResponsibilityAction::Recheck => {
                mrf_queue::recheck_legacy_responsibility(action.responsibility_id, action.required_bucket_incarnation()?).await?;
            }
            MrfLegacyResponsibilityAction::AcceptUnverifiedRisk => {
                mrf_queue::accept_unverified_legacy_risk(action.risk_acceptance(actor)?).await?;
            }
        }
        Ok(acknowledgement)
    })
}

async fn execute_guarded_action(
    request: MrfLegacyResponsibilityActionRequest,
    actor: String,
    expected_revision: String,
) -> Result<MrfActionResult, MrfLifecycleControlError> {
    let request_id = validate_guarded_action(&request, &expected_revision)
        .map_err(|reason| MrfLifecycleControlError::InvalidAction(reason.into()))?;
    validate_actor(&actor, true)?;

    let acknowledgement = request.acknowledgement();
    let action = match request.action {
        MrfLegacyResponsibilityAction::Refresh => MrfManagementAction::Refresh {
            expected_bucket_incarnation_id: request.expected_bucket_incarnation_id,
        },
        MrfLegacyResponsibilityAction::Recheck => MrfManagementAction::Recheck {
            expected_bucket_incarnation_id: request.required_bucket_incarnation()?,
        },
        MrfLegacyResponsibilityAction::AcceptUnverifiedRisk => {
            MrfManagementAction::AcceptUnverifiedRisk(request.risk_acceptance(actor.clone())?)
        }
    };
    management::guarded_action(MrfManagementActionRequest {
        responsibility_id: acknowledgement.responsibility_id,
        request_id,
        expected_revision,
        actor,
        action,
    })
    .await?;
    Ok(acknowledgement)
}

#[cfg(test)]
mod tests {
    use super::{
        LEGACY_PROTOCOL_VERSION, MANAGEMENT_PROTOCOL_VERSION, MAX_ACCEPTED_RISK_ACTOR_BYTES, MrfLegacyResponsibilityAction,
        MrfLegacyResponsibilityActionRequest, MrfOperation, execute_action, validate_guarded_action,
    };
    use rustfs_heal::heal::mrf_queue::MrfLifecycleControlError;
    use uuid::Uuid;

    fn refresh_request() -> MrfLegacyResponsibilityActionRequest {
        MrfLegacyResponsibilityActionRequest {
            action: MrfLegacyResponsibilityAction::Refresh,
            responsibility_id: Uuid::from_u128(1),
            expected_bucket_incarnation_id: None,
            acknowledge_unverified_data_risk: None,
            acknowledge_unknown_source_incarnation: None,
            acknowledge_bucket_incarnation_mismatch: None,
            reason: None,
            reference: None,
            request_id: None,
        }
    }

    fn accept_risk_request() -> MrfLegacyResponsibilityActionRequest {
        MrfLegacyResponsibilityActionRequest {
            action: MrfLegacyResponsibilityAction::AcceptUnverifiedRisk,
            responsibility_id: Uuid::from_u128(1),
            expected_bucket_incarnation_id: Some(Uuid::from_u128(2)),
            acknowledge_unverified_data_risk: Some(true),
            acknowledge_unknown_source_incarnation: Some(true),
            acknowledge_bucket_incarnation_mismatch: Some(false),
            reason: Some("accepted legacy unverified risk".into()),
            reference: Some("INC-3194".into()),
            request_id: Some(Uuid::from_u128(3)),
        }
    }

    #[test]
    fn revision_pages_use_management_protocol_and_strict_commands() {
        let op = MrfOperation::ListRevisions {
            cursor: None,
            limit: 12,
            parked: true,
        };
        assert_eq!(op.protocol_version(), MANAGEMENT_PROTOCOL_VERSION);
        assert_ne!(op.protocol_version(), LEGACY_PROTOCOL_VERSION);
        let mut value = serde_json::to_value(&op).expect("signed operation");
        assert_eq!(value["operation"], "listRevisions");
        assert!(serde_json::from_value::<MrfOperation>(value.clone()).is_ok());
        value["unknown"] = serde_json::json!(true);
        assert!(serde_json::from_value::<MrfOperation>(value).is_err());
    }

    #[test]
    fn guarded_action_requires_a_canonical_revision_and_non_nil_request_id() {
        let revision = "a".repeat(64);
        let mut request = refresh_request();
        assert!(validate_guarded_action(&request, &revision).is_err());
        request.request_id = Some(Uuid::nil());
        assert!(validate_guarded_action(&request, &revision).is_err());
        let request_id = Uuid::from_u128(2);
        request.request_id = Some(request_id);
        assert_eq!(validate_guarded_action(&request, &revision), Ok(request_id));
        for invalid in ["A".repeat(64), "g".repeat(64), "a".repeat(63), "a".repeat(65)] {
            assert!(validate_guarded_action(&request, &invalid).is_err());
        }
    }

    #[tokio::test]
    async fn refresh_accepts_authenticated_actor_above_256_bytes_while_risk_acceptance_caps_it() {
        let long_root_actor = "M".repeat(257);
        let refresh_err = execute_action(refresh_request(), long_root_actor.clone())
            .await
            .expect_err("uninitialized queue returns unavailable after passing actor validation");
        assert!(
            !matches!(&refresh_err, MrfLifecycleControlError::InvalidAction(reason) if reason == "invalid authenticated actor"),
            "refresh must not reject a 257-byte authenticated root actor: {refresh_err:?}"
        );

        let empty_err = execute_action(refresh_request(), "   ".into())
            .await
            .expect_err("blank actor must be rejected");
        assert!(matches!(empty_err, MrfLifecycleControlError::InvalidAction(reason) if reason == "invalid authenticated actor"));

        let risk_err = execute_action(accept_risk_request(), long_root_actor)
            .await
            .expect_err("persisted risk acceptance actor above 256 bytes must be rejected");
        assert!(matches!(risk_err, MrfLifecycleControlError::InvalidAction(reason) if reason == "invalid authenticated actor"));

        let bounded_actor = "M".repeat(MAX_ACCEPTED_RISK_ACTOR_BYTES);
        let bounded_err = execute_action(accept_risk_request(), bounded_actor)
            .await
            .expect_err("uninitialized queue returns unavailable after passing actor validation");
        assert!(
            !matches!(&bounded_err, MrfLifecycleControlError::InvalidAction(reason) if reason == "invalid authenticated actor"),
            "256-byte risk acceptance actor must pass validation: {bounded_err:?}"
        );
    }
}
