// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

mod abandon;

use super::*;
use crate::admin::handlers::{
    admin_v5::{etag_mismatch, read_limited_json_body},
    artifact_v5::export_recovery_record,
    bucket_settings_v5::present_value,
    pagination_v5::PageScope,
    upload_v5::request_id,
};
pub(in crate::admin::handlers) use abandon::AbandonRemoteCleanupV5Handler;
use rustfs_s3_types::s3_error;

pub(in crate::admin::handlers) struct ExportRecoveryRecordV5Handler;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum Mode {
    DryRun,
    Execute,
}

impl Mode {
    pub(super) fn preview(self, confirm: Option<bool>) -> S3Result<bool> {
        match (self, confirm) {
            (Self::DryRun, None) => Ok(true),
            (Self::Execute, Some(true)) => Ok(false),
            _ => Err(s3_error!(InvalidArgument)),
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Export {
    observation_receipt: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

fn valid_observation(observed: &str, current: &str, expires: i64, now: i64) -> S3Result<()> {
    if observed != current || expires <= now {
        return Err(etag_mismatch());
    }
    Ok(())
}

fn observation_scope(req: &AdminRequest, record: &str) -> S3Result<PageScope> {
    PageScope::new(req, "GetRecoveryRecord", &format!("recoveryRecords/{record}"))
}

fn check_observation(scope: &PageScope, receipt: &str, tag: &str) -> S3Result<()> {
    let (observed, expires): (String, i64) = scope
        .decode(Some(receipt))
        .map_err(|_| etag_mismatch())?
        .ok_or_else(etag_mismatch)?;
    valid_observation(&observed, tag, expires, OffsetDateTime::now_utc().unix_timestamp())
}

async fn current_evidence(
    scope: &PageScope,
    store: Arc<ECStore>,
    record: &str,
    receipt: &str,
) -> S3Result<IlmRecoveryExportObservation> {
    let deployment = store.id;
    let current = inspect_recovery_export_observation(store, record)
        .await
        .map_err(map_recovery_export_error)?;
    if current.control_id != record {
        return Err(etag_mismatch());
    }
    let name = format!("recoveryRecords/{record}");
    let tag = reads_v5::etag(deployment, &name, &current)?;
    check_observation(scope, receipt, &tag)?;
    Ok(current)
}

#[async_trait::async_trait]
impl Operation for ExportRecoveryRecordV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = authorize_recovery_admin_request(&req, AdminAction::SetTierAction).await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let record = params.get("record").ok_or_else(|| s3_error!(InvalidArgument))?;
        validate_recovery_sha256(record, "invalid recovery record")?;
        let input: Export = read_limited_json_body(&mut req, 16 * 1024).await?;
        let id = request_id(input.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let scope = observation_scope(&req, record)?;
        let receipt = input.observation_receipt.as_str();
        export_recovery_record(&mut req, id, record, receipt, async move {
            // A restart changes the fleet observation. Only a fresh export needs
            // live evidence after the caller and the original receipt are checked.
            let current = current_evidence(&scope, store.clone(), record, receipt).await?;
            let export = create_recovery_export(store, &current, &actor)
                .await
                .map_err(map_recovery_export_error)?;
            Ok(export.encoded)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recovery_export_requires_a_live_matching_observation() {
        assert!(valid_observation("seen", "seen", 11, 10).is_ok());
        assert!(valid_observation("seen", "changed", 11, 10).is_err());
        assert!(valid_observation("seen", "seen", 10, 10).is_err());
        assert!(valid_observation("seen", "seen", 9, 10).is_err());
        for raw in [
            r#"{"observationReceipt":"token","requestId":null}"#,
            r#"{"observationReceipt":"one","observationReceipt":"two"}"#,
            r#"{"observationReceipt":"token","record":"other"}"#,
        ] {
            assert!(serde_json::from_str::<Export>(raw).is_err());
        }
    }
}
