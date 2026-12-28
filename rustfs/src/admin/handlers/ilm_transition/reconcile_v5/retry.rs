// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::ilm_transition::recovery_v5::Mode;

pub(in crate::admin::handlers) struct RetryTransitionRecoveryV5Handler;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct RetryRequest {
    mode: Mode,
    expected_control_revision: String,
    expected_source_generation_sha256: String,
    #[serde(default, deserialize_with = "present_value")]
    confirm: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

impl RetryRequest {
    fn revision(&self) -> S3Result<u64> {
        let revision = self.expected_control_revision.parse::<u64>().map_err(|_| invalid())?;
        if revision == 0 || self.expected_control_revision != revision.to_string() {
            return Err(invalid());
        }
        Ok(revision)
    }

    pub(super) fn parameters(&self, id: [u8; 32]) -> S3Result<(Target, bool, Uuid)> {
        let preview = self.mode.preview(self.confirm)?;
        self.revision()?;
        validate_recovery_sha256(&self.expected_source_generation_sha256, "invalid source generation")?;
        let request = request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        Ok((Target::Recovery(id), preview, request))
    }

    pub(super) async fn inspect(&self, store: &Arc<ECStore>, id: [u8; 32]) -> S3Result<Plan> {
        let record = faster_hex::hex_string(&id);
        let status = inspect_transition_recovery_retry_for_operator(store.clone(), &record)
            .await
            .map_err(map_transition_operator_error)?;
        if status.control_id != record
            || status.control_revision != self.revision()?
            || status.source_generation_sha256 != self.expected_source_generation_sha256
        {
            return Err(etag_mismatch());
        }
        if !status.retry_ready {
            return Err(map_transition_operator_error(TransitionOperatorError::RetryNotAllowed));
        }
        Ok(Plan::Retry(record, status.control_revision, status.source_generation_sha256))
    }
}

#[async_trait::async_trait]
impl Operation for RetryTransitionRecoveryV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let owner = authorize(&req).await?;
        let record = params.get("record").ok_or_else(invalid)?;
        validate_recovery_sha256(record, "invalid recovery record")?;
        let mut id = [0; 32];
        faster_hex::hex_decode(record.as_bytes(), &mut id).map_err(|_| invalid())?;
        let input = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        Input::Retry(id, input).submit(req, owner, None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_requires_a_canonical_live_revision_and_confirmation_only_for_execution() {
        let mut data = json!({"mode":"DRY_RUN","expectedControlRevision":u64::MAX.to_string(),"expectedSourceGenerationSha256":"a".repeat(64)});
        let accepts = |v: &Value| {
            serde_json::from_value::<RetryRequest>(v.clone())
                .ok()
                .and_then(|p| p.parameters([1; 32]).ok())
                .map(|(_, preview, _)| preview)
        };
        assert_eq!(accepts(&data), Some(true));
        for bad in [json!("0"), json!("01"), json!("+1"), json!(1), json!("18446744073709551616")] {
            let mut changed = data.clone();
            changed["expectedControlRevision"] = bad;
            assert_eq!(accepts(&changed), None);
        }
        for bad in [json!(false), json!(true), Value::Null] {
            let mut changed = data.clone();
            changed["confirm"] = bad;
            assert_eq!(accepts(&changed), None);
        }
        data["mode"] = json!("EXECUTE");
        assert_eq!(accepts(&data), None);
        data["confirm"] = json!(false);
        assert_eq!(accepts(&data), None);
        data["confirm"] = json!(true);
        assert_eq!(accepts(&data), Some(false));
        data["expectedSourceGenerationSha256"] = json!("A".repeat(64));
        assert_eq!(accepts(&data), None);
    }
}
