// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional key state changes. The key's state and revision are
//! checked together by the provider, including when the requested state is
//! already current.

use super::{
    AdminRequest, AdminResourceScope, AdminResponse, KmsAdminAudit, Operation, app_context_from_envelope,
    authenticate_settings_request, authorize_authenticated_admin_envelope_with_context_and_scope,
    keys::{impact_view, key_id},
    metadata::{receipt, revision, supported},
    write::{refusal, reply},
};
use crate::admin::{
    handlers::{
        admin_v5::{deployment_methods, read_limited_json_body},
        bucket_settings_v5::present_request_id,
        mutation_receipt_v5::{Admission, Request},
        recovery_identity,
    },
    runtime_sources::{AppContext, current_object_store_handle},
};
use crate::kms_deletion_gate::collect_key_impact;
use matchit::Params;
use rustfs_kms::{
    KeyImpactReport, KeyStateEdit, KmsAuditOperation, MAX_PENDING_DELETION_WINDOW_DAYS, MIN_PENDING_DELETION_WINDOW_DAYS,
    ReferenceCompleteness, ReferenceScope,
};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

#[derive(Clone, Copy)]
pub(in crate::admin::handlers) enum KeyLifecycleV5Handler {
    Enable,
    Disable,
    ScheduleDeletion,
    CancelDeletion,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StateChange {
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Schedule {
    etag: String,
    pending_window_in_days: u32,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

impl KeyLifecycleV5Handler {
    fn details(self) -> (&'static str, &'static str, KmsAction, KmsAuditOperation) {
        match self {
            Self::Enable => ("EnableKmsKey", ":enable", KmsAction::EnableKeyAction, KmsAuditOperation::EnableKey),
            Self::Disable => ("DisableKmsKey", ":disable", KmsAction::DisableKeyAction, KmsAuditOperation::DisableKey),
            Self::ScheduleDeletion => (
                "ScheduleKmsKeyDeletion",
                ":scheduleDeletion",
                KmsAction::DeleteKeyAction,
                KmsAuditOperation::ScheduleKeyDeletion,
            ),
            Self::CancelDeletion => (
                "CancelKmsKeyDeletion",
                ":cancelDeletion",
                KmsAction::DeleteKeyAction,
                KmsAuditOperation::CancelKeyDeletion,
            ),
        }
    }
}

async fn read_lifecycle_change(handler: KeyLifecycleV5Handler, req: &mut AdminRequest) -> S3Result<(KeyStateEdit, StateChange)> {
    let edit = match handler {
        KeyLifecycleV5Handler::Enable => KeyStateEdit::Enable,
        KeyLifecycleV5Handler::Disable => KeyStateEdit::Disable,
        KeyLifecycleV5Handler::CancelDeletion => KeyStateEdit::CancelDeletion,
        KeyLifecycleV5Handler::ScheduleDeletion => {
            let body: Schedule = read_limited_json_body(req, 16 * 1024).await?;
            if !(MIN_PENDING_DELETION_WINDOW_DAYS..=MAX_PENDING_DELETION_WINDOW_DAYS).contains(&body.pending_window_in_days) {
                return Err(s3_error!(InvalidArgument));
            }
            return Ok((
                KeyStateEdit::ScheduleDeletion(body.pending_window_in_days),
                StateChange {
                    etag: body.etag,
                    request_id: body.request_id,
                },
            ));
        }
    };
    Ok((edit, read_limited_json_body(req, 16 * 1024).await?))
}

/// Bound the durable receipt. GetKmsKey can still return the full live report.
/// Do not describe a partial reference list as an exhaustive inventory.
fn scheduled_impact(mut report: KeyImpactReport) -> Value {
    const LIMIT: usize = 1000;
    if report.references.len() > LIMIT {
        report.references.truncate(LIMIT);
        if report.completeness == ReferenceCompleteness::Exact {
            report.completeness = ReferenceCompleteness::ObservedOnly;
        }
    }
    impact_view(report)
}

/// A disabled key can still decrypt existing objects. Only configuration
/// selecting the key for new writes needs to be exhaustively checked here.
fn referenced(id: &str, report: &KeyImpactReport) -> S3Result<bool> {
    if report.key_id != id
        || report.completeness != ReferenceCompleteness::Exact
        || !report.coverage.scanned.contains(&ReferenceScope::BucketDefaultEncryption)
        || !report.coverage.scanned.contains(&ReferenceScope::ServiceDefaultKey)
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(!report.references.is_empty())
}

struct StateMutation {
    id: String,
    expected: [u8; 32],
    edit: KeyStateEdit,
    audit: KmsAdminAudit,
}

impl StateMutation {
    async fn perform(self, app: Arc<AppContext>, request: Request) -> S3Result<Value> {
        let operation = self.edit.audit_operation();
        let store = app.object_store();
        let manager = app.kms().handle();
        let mut guard = manager.admin_write().await;
        let snapshot = guard.admin_snapshot(false);
        let transit_plan = super::metadata::transit_deletion(&snapshot)
            && matches!(self.edit, KeyStateEdit::ScheduleDeletion(_) | KeyStateEdit::CancelDeletion);
        if !supported(&snapshot) && !transit_plan {
            self.audit.reject_key_control(operation, &self.id, "service_unavailable");
            return Err(s3_error!(PreconditionFailed));
        }
        if let Some(saved) = request.lookup(&store).await? {
            return Ok(saved);
        }

        let mut impact = None;
        if matches!(self.edit, KeyStateEdit::Disable | KeyStateEdit::ScheduleDeletion(_)) {
            // Bucket SSE lookups use the published instance's metadata. Never
            // pair an envelope's bucket inventory with another instance.
            let check = async {
                if current_object_store_handle().is_none_or(|active| !Arc::ptr_eq(&active, &store)) {
                    return Err(s3_error!(ServiceUnavailable));
                }
                let service = snapshot.service.as_ref().ok_or_else(|| s3_error!(ServiceUnavailable))?;
                let default = service.get_default_key_id().map(String::as_str);
                let report = collect_key_impact(&self.id, default, Some(store.clone())).await;
                let in_use = referenced(&self.id, &report)?;
                if self.edit == KeyStateEdit::Disable {
                    return Ok(in_use);
                }
                // As in v3, the schedule reports references. The existing
                // deletion worker checks live references again at expiry.
                impact = Some(scheduled_impact(report));
                Ok(false)
            };
            match tokio::time::timeout(Duration::from_secs(30), check).await {
                Ok(Ok(false)) => {}
                Ok(Ok(true)) => {
                    self.audit.reject_key_control(operation, &self.id, "invalid_operation");
                    return Err(s3_error!(PreconditionFailed));
                }
                Ok(Err(_)) | Err(_) => {
                    self.audit.reject_key_control(operation, &self.id, "service_unavailable");
                    return Err(s3_error!(ServiceUnavailable));
                }
            }
        }

        let permit = match request.begin(&store).await? {
            Admission::Replay(saved) => return Ok(saved),
            Admission::Fresh(permit) => permit,
        };
        let outcome = guard
            .update_key_state_if_current(&self.id, &self.expected, self.edit, self.audit.context())
            .await;
        drop(guard);
        let result = match outcome {
            Ok(Some(key)) => {
                let mut result = receipt(&key.metadata)?;
                result["etag"] = Value::String(super::metadata::revision_etag(&key.revision));
                if let Some(view) = impact {
                    let deadline = key.metadata.deletion_date.ok_or_else(|| s3_error!(ServiceUnavailable))?;
                    result["deleteTime"] = Value::String(deadline.timestamp().to_string());
                    result["impact"] = view;
                }
                result
            }
            Ok(None) => json!({"rejection":"ETAG_MISMATCH"}),
            Err(error) => refusal(&error)?,
        };
        permit.finish(&result).await?;
        Ok(result)
    }
}

#[async_trait::async_trait]
impl Operation for KeyLifecycleV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let (name, suffix, action, operation) = self.details();
        let id = key_id(
            req.uri()
                .path()
                .strip_suffix(suffix)
                .ok_or_else(|| s3_error!(InvalidArgument))?,
        )?;
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
        let allowed = authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            caller,
            info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
            vec![Action::KmsAction(action)],
            AdminResourceScope::kms_key(&id),
        )
        .await;
        audit.gate(allowed, operation, Some(&id))?;
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        let (edit, body) = read_lifecycle_change(*self, &mut req).await?;
        let expected = revision(&body.etag)?;
        let request = match edit {
            KeyStateEdit::ScheduleDeletion(days) => {
                Request::new(&req, name, body.request_id.as_deref(), &(&id, &body.etag, days))?
            }
            _ => Request::new(&req, name, body.request_id.as_deref(), &(&id, &body.etag))?,
        };
        if !deployment_methods(&req, &store).await.contains(&name) {
            audit.reject_key_control(operation, &id, "service_unavailable");
            return Err(s3_error!(PreconditionFailed));
        }
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let mutation = StateMutation {
            id,
            expected,
            edit,
            audit,
        };
        let result = tokio::spawn(mutation.perform(app, request))
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))??;
        reply(result)
    }
}

#[cfg(test)]
mod tests;
