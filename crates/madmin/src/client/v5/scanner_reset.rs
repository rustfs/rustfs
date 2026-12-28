// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{
    AdminClient, AdminClientError, RecoveryIntent, Resource, Scanner, invalid_resource, stable_id, uuid_v4, valid_digest_etag,
};
use serde::Deserialize;
use serde_json::{Value, json};

/// A durable reset operation or an explicitly non-persistent usage preview.
#[derive(Debug, Clone)]
pub struct ScannerResetOperation {
    pub name: String,
    /// A running or uncertain operation has no terminal outcome.
    pub state: String,
    pub outcome: Option<ScannerResetOutcome>,
}

#[derive(Debug, Clone)]
pub enum ScannerResetOutcome {
    Cycle(Scanner),
    /// Only a committed intent ID can be passed to get_usage_recovery_intent_v5.
    Usage {
        intent_id: String,
        intent: RecoveryIntent,
    },
    /// An ephemeral preview cannot be polled or used as a committed intent.
    Validated,
    Failed {
        code: i32,
        message: String,
    },
}

#[derive(Deserialize)]
struct Operation {
    name: String,
    done: bool,
    metadata: Metadata,
    response: Option<Value>,
    error: Option<Failure>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Metadata {
    target: String,
    state: String,
    #[serde(default)]
    validate_only: bool,
}

#[derive(Deserialize)]
struct Failure {
    code: i32,
    message: String,
}

fn reset_name(name: &str, preview: bool) -> bool {
    let prefix = if preview {
        "operations/scanner-preview-"
    } else {
        "operations/scanner-reset-"
    };
    name.strip_prefix(prefix).is_some_and(uuid_v4)
}

enum Reset {
    Cycle,
    Usage,
    Preview,
    Poll,
}

impl Operation {
    fn checked(self, kind: Reset) -> Result<ScannerResetOperation, AdminClientError> {
        let preview = matches!(kind, Reset::Preview);
        let state = self.metadata.state;
        if !reset_name(&self.name, preview)
            || self.metadata.target != "scanner"
            || self.metadata.validate_only != preview
            || state.is_empty()
        {
            return Err(invalid_resource());
        }
        let outcome = match (self.done, self.response, self.error) {
            (false, None, None) if !preview && !matches!(state.as_str(), "SUCCEEDED" | "FAILED") => None,
            (true, None, Some(error)) if !preview && state == "FAILED" => Some(ScannerResetOutcome::Failed {
                code: error.code,
                message: error.message,
            }),
            (true, Some(value), None) if state == "SUCCEEDED" => Some(kind.decode(value)?),
            _ => return Err(invalid_resource()),
        };
        Ok(ScannerResetOperation {
            name: self.name,
            state,
            outcome,
        })
    }
}

impl Reset {
    fn decode(self, value: Value) -> Result<ScannerResetOutcome, AdminClientError> {
        if value["name"] == "scanner" && matches!(self, Self::Cycle | Self::Poll) {
            let scanner: Scanner = serde_json::from_value(value).map_err(|_| invalid_resource())?;
            if !valid_digest_etag(&scanner.etag) || scanner.state.is_empty() {
                return Err(invalid_resource());
            }
            return Ok(ScannerResetOutcome::Cycle(scanner));
        }
        let intent: Resource<RecoveryIntent> = serde_json::from_value(value).map_err(|_| invalid_resource())?;
        let id = intent
            .name
            .strip_prefix("usageRecoveryIntents/")
            .filter(|id| stable_id(id))
            .ok_or_else(invalid_resource)?;
        match self {
            Self::Preview if intent.fields.state == "VALIDATED" => Ok(ScannerResetOutcome::Validated),
            Self::Usage | Self::Poll if !intent.fields.state.is_empty() && intent.fields.state != "VALIDATED" => {
                Ok(ScannerResetOutcome::Usage {
                    intent_id: id.to_owned(),
                    intent: intent.fields,
                })
            }
            _ => Err(invalid_resource()),
        }
    }
}

fn reset_input(etag: &str, reason: &str, request_id: Option<&str>) -> Result<Value, AdminClientError> {
    if !valid_digest_etag(etag)
        || reason.trim().is_empty()
        || reason.len() > 512
        || reason.chars().any(char::is_control)
        || request_id.is_some_and(|id| !uuid_v4(id))
    {
        return Err(AdminClientError::InvalidEndpoint(
            "invalid scanner reset etag, reason or request ID".into(),
        ));
    }
    let mut input = json!({"etag":etag,"reason":reason});
    if let Some(id) = request_id {
        input["requestId"] = json!(id);
    }
    Ok(input)
}

impl AdminClient {
    /// Reset only the observed scanner cycle. The caller must supply the current
    /// GetScanner etag and a reason. No version fallback or automatic retry.
    pub async fn reset_scanner_cycle_v5(
        &self,
        etag: &str,
        reason: &str,
        request_id: Option<&str>,
    ) -> Result<ScannerResetOperation, AdminClientError> {
        let input = reset_input(etag, reason, request_id)?;
        self.post_v5::<Operation>("scanner:resetCycle", &[], &input)
            .await?
            .checked(Reset::Cycle)
    }

    /// Validate or submit a usage rebuild. Validation never creates a durable
    /// operation. A submitted reset can outlive its initial HTTP response.
    pub async fn reset_scanner_usage_v5(
        &self,
        etag: &str,
        reason: &str,
        validate_only: bool,
        request_id: Option<&str>,
    ) -> Result<ScannerResetOperation, AdminClientError> {
        let mut input = reset_input(etag, reason, request_id)?;
        input["validateOnly"] = json!(validate_only);
        let kind = if validate_only { Reset::Preview } else { Reset::Usage };
        self.post_v5::<Operation>("scanner:resetUsage", &[], &input)
            .await?
            .checked(kind)
    }

    /// Poll a persisted scanner operation by its full name without issuing a reset.
    pub async fn get_scanner_reset_operation_v5(&self, name: &str) -> Result<ScannerResetOperation, AdminClientError> {
        if !reset_name(name, false) {
            return Err(AdminClientError::InvalidEndpoint("expected a persistent scanner reset name".into()));
        }
        let request = self
            .sign_and_build(http::Method::GET, self.v5_url(name, &[])?, Vec::new(), None)
            .await?;
        let operation: Operation = self.execute(request).await?;
        if operation.name != name {
            return Err(invalid_resource());
        }
        operation.checked(Reset::Poll)
    }
}

#[cfg(test)]
mod tests;
