// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
    pub(super) input: Input,
    pub(super) generation: Uuid,
    pub(super) outcome: Outcome,
    created: OffsetDateTime,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) enum Outcome {
    Admitted,
    Reloading,
    Observed { fingerprint: String, expires: i64 },
    Conflict,
    Failed,
}

fn path(deployment: Uuid, owner: [u8; 32], id: Uuid) -> String {
    format!(
        "admin-v5/operations/tls-publish/{deployment}/{}/{id}.json",
        faster_hex::hex_string(&owner)
    )
}

impl Receipt {
    pub(super) fn new(deployment: Uuid, owner: [u8; 32], id: Uuid, input: Input) -> Self {
        Self {
            deployment,
            owner,
            id,
            input,
            generation: Uuid::new_v4(),
            outcome: Outcome::Admitted,
            created: OffsetDateTime::now_utc(),
        }
    }

    pub(super) async fn load(store: &Arc<ECStore>, owner: [u8; 32], id: Uuid) -> S3Result<Option<(Self, String)>> {
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &path(store.id, owner, id),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(value) => value,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let saved: Self = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        if saved.deployment != store.id
            || saved.owner != owner
            || saved.id != id
            || saved.generation.is_nil()
            || saved.input.ids().map_err(|_| unavailable())?.1 != id
        {
            return Err(unavailable());
        }
        if OffsetDateTime::now_utc() - saved.created >= TERMINAL_RETENTION {
            return Err(missing());
        }
        Ok(Some((saved, info.etag.filter(|etag| !etag.is_empty()).ok_or_else(unavailable)?)))
    }

    pub(super) async fn admit(&self, store: &Arc<ECStore>) -> S3Result<String> {
        let condition = HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        };
        write_operation_record(store.clone(), &path(store.id, self.owner, self.id), self, condition)
            .await
            .map_err(|_| unavailable())?;
        let (saved, revision) = Self::load(store, self.owner, self.id).await?.ok_or_else(unavailable)?;
        if saved != *self {
            return Err(unavailable());
        }
        Ok(revision)
    }

    pub(super) async fn save(&self, store: &Arc<ECStore>, revision: String, guard: &WriteCommitGuard) -> S3Result<()> {
        if guard.is_lock_lost() {
            return Err(unavailable());
        }
        let condition = HTTPPreconditions {
            if_match: Some(revision),
            ..Default::default()
        };
        write_operation_record(store.clone(), &path(store.id, self.owner, self.id), self, condition)
            .await
            .map_err(|_| unavailable())
    }

    pub(super) fn published(&self, result: &tls_publish::PublishReceipt) -> S3Result<Outcome> {
        if result.target_revision != self.generation.to_string() || result.issuance_id.to_string() != self.input.issuance_id {
            return Err(unavailable());
        }
        Ok(
            if result.observed_certificate_fingerprint.as_ref() == Some(&result.certificate_fingerprint) {
                Outcome::Observed {
                    fingerprint: result.certificate_fingerprint.clone(),
                    expires: result.not_after_unix,
                }
            } else {
                Outcome::Reloading
            },
        )
    }

    pub(super) fn observe(&self, state: &tls_publish::CertificateState) -> Outcome {
        if state.target_revision != self.generation.to_string()
            || state
                .last_issuance_id
                .is_none_or(|id| id.to_string() != self.input.issuance_id)
        {
            // A different issuance never completes this operation. The old
            // pointer alone cannot prove whether an interrupted write ran.
            return if self.outcome == Outcome::Admitted && state.target_revision == self.input.expected_target_revision {
                Outcome::Admitted
            } else {
                Outcome::Conflict
            };
        }
        if state.observed_certificate_fingerprint.as_ref() == Some(&state.certificate_fingerprint) {
            Outcome::Observed {
                fingerprint: state.certificate_fingerprint.clone(),
                expires: state.not_after_unix,
            }
        } else {
            Outcome::Reloading
        }
    }

    pub(super) async fn reconcile(mut self, store: &Arc<ECStore>, revision: String, guard: &WriteCommitGuard) -> S3Result<Value> {
        if matches!(self.outcome, Outcome::Admitted | Outcome::Reloading) {
            let state = tls_publish::certificate_state(tls_path().map_err(|_| unavailable())?)
                .await
                .map_err(|_| unavailable())?;
            let updated = self.observe(&state);
            if updated != self.outcome {
                self.outcome = updated;
                self.save(store, revision, guard).await?;
            }
        }
        self.operation()
    }

    pub(super) fn operation(&self) -> S3Result<Value> {
        let (state, response) = match &self.outcome {
            Outcome::Admitted => ("UNKNOWN", Value::Null),
            Outcome::Reloading => ("RUNNING", Value::Null),
            Outcome::Observed { fingerprint, expires } => {
                if !valid_fingerprint(fingerprint) {
                    return Err(unavailable());
                }
                let expires = OffsetDateTime::from_unix_timestamp(*expires)
                    .map_err(|_| unavailable())?
                    .format(&Rfc3339)
                    .map_err(|_| unavailable())?;
                (
                    "SUCCEEDED",
                    json!({"name":"tlsCertificate","revision":self.generation, "fingerprint":fingerprint,"expireTime":expires}),
                )
            }
            Outcome::Conflict | Outcome::Failed => ("FAILED", Value::Null),
        };
        let mut operation =
            managed_operation(&format!("operations/{PREFIX}{}", self.id), "tlsCertificate", response, state, false);
        if self.outcome == Outcome::Conflict {
            operation["error"] = json!({"code":10,"message":"certificate revision changed","details":[]});
        }
        Ok(operation)
    }
}
