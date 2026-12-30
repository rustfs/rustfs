// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The usage intent and operation share a single CAS record. Legacy
//! recovery-intent discovery must not enqueue a second, unconditional reset.
use super::*;
use crate::admin::handlers::operation_claims_v5::{
    MAX_RECORD_BYTES, TERMINAL_RETENTION, list_operation_ids, write_operation_record,
};
use crate::storage::storage_api::{contract::object::HTTPPreconditions, ecstore_config::com};
use rustfs_s3_types::s3_error;
use time::format_description::well_known::Rfc3339;

const PREFIX: &str = "scanner-reset-";

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    pub(super) owner: [u8; 32],
    id: Uuid,
}

fn prefix(deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/reset-scanner/{deployment}/{}/", faster_hex::hex_string(owner))
}

impl Key {
    pub(super) fn derive(deployment: Uuid, owner: [u8; 32], kind: Kind, request: Uuid) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"rustfs.admin.v5.scanner.claim.v1\0");
        hash.update(deployment.as_bytes());
        hash.update(kind.method().as_bytes());
        hash.update(owner);
        hash.update(request.as_bytes());
        let mut seed = [0; 16];
        seed.copy_from_slice(&hash.finalize()[..16]);
        Self {
            deployment,
            owner,
            id: uuid::Builder::from_random_bytes(seed).into_uuid(),
        }
    }

    // The canonical intent ID remains 64 lowercase hex digits. Its suffix is
    // the operation UUID. The prefix binds it to this deployment and owner.
    pub(super) fn intent(self, preview: bool) -> String {
        let mut hash = Sha256::new();
        hash.update(b"rustfs.admin.v5.scanner.intent.v1\0");
        hash.update(self.deployment.as_bytes());
        hash.update(self.owner);
        hash.update(self.id.as_bytes());
        hash.update([u8::from(preview)]);
        format!("{}{}", faster_hex::hex_string(&hash.finalize()[..16]), self.id.simple())
    }

    pub(super) fn from_intent(deployment: Uuid, owner: [u8; 32], intent: &str) -> Option<Self> {
        let id = Uuid::try_parse(intent.get(32..)?).ok()?;
        let key = Self { deployment, owner, id };
        (id.get_version_num() == 4 && key.intent(false) == intent).then_some(key)
    }

    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.owner), self.id)
    }

    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<Receipt>> {
        Ok(self.load(store).await?.map(|(row, _)| row))
    }

    async fn load(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
        if store.id != self.deployment || store.id.is_nil() {
            return Err(unavailable());
        }
        let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(result) => result,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let row: Receipt = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        row.validate(self)?;
        Ok(Some((row, info.etag.filter(|v| !v.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) enum Outcome {
    Cycle { state: String, etag: String },
    // Version 1 recorded only the fact that the rebuild completed.
    Usage,
    UsageReset(rustfs_scanner::scanner::ScannerUsageStateResetResult),
    Failed,
}

impl Outcome {
    pub(super) fn cycle(status: Value) -> Self {
        Self::Cycle {
            state: status["state"].as_str().unwrap_or_default().into(),
            etag: status["etag"].as_str().unwrap_or_default().into(),
        }
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    version: u8,
    key: Key,
    kind: Kind,
    digest: [u8; 32],
    created: OffsetDateTime,
    finished: Option<OffsetDateTime>,
    outcome: Option<Outcome>,
}

impl Receipt {
    pub(super) fn new(reset: &Reset) -> Self {
        Self {
            version: 1,
            key: reset.key,
            kind: reset.kind,
            digest: reset.digest,
            created: OffsetDateTime::now_utc(),
            finished: None,
            outcome: None,
        }
    }

    pub(super) fn validate(&self, key: Key) -> S3Result<()> {
        let valid = match &self.outcome {
            Some(Outcome::Cycle { state, etag }) => {
                self.kind == Kind::Cycle
                    && valid_etag(etag)
                    && matches!(state.as_str(), "DISABLED" | "UNAVAILABLE" | "RUNNING" | "IDLE")
            }
            Some(Outcome::Usage) => self.kind == Kind::Usage,
            Some(Outcome::UsageReset(reset)) => self.kind == Kind::Usage && reset.is_valid_completion(),
            Some(Outcome::Failed) | None => true,
        };
        let expected_version = if matches!(self.outcome, Some(Outcome::UsageReset(_))) {
            2
        } else {
            1
        };
        if self.version != expected_version || self.key != key || !valid || self.outcome.is_some() != self.finished.is_some() {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) async fn save(&self, store: &Arc<ECStore>, lock: &WriteCommitGuard, revision: Option<String>) -> S3Result<String> {
        if store.id != self.key.deployment || lock.is_lock_lost() {
            return Err(unavailable());
        }
        self.validate(self.key)?;
        let conditions = HTTPPreconditions {
            if_none_match: revision.is_none().then(|| "*".to_owned()),
            if_match: revision,
            ..Default::default()
        };
        write_operation_record(store.clone(), &self.key.path(), self, conditions)
            .await
            .map_err(|_| unavailable())?;
        let (saved, etag) = self.key.load(store).await?.ok_or_else(unavailable)?;
        if saved != *self || lock.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(etag)
    }

    pub(super) fn finish(&mut self, result: S3Result<Outcome>) {
        let outcome = result.unwrap_or(Outcome::Failed);
        if matches!(outcome, Outcome::UsageReset(_)) {
            self.version = 2;
        }
        self.outcome = Some(outcome);
        self.finished = Some(OffsetDateTime::now_utc());
    }

    pub(super) fn replay(&self, reset: &Reset) -> S3Result<Value> {
        if self.key != reset.key || self.kind != reset.kind || self.digest != reset.digest {
            return Err(request_id_reused());
        }
        self.render()
    }

    fn intent(&self) -> Value {
        let state = match self.outcome {
            Some(Outcome::Usage | Outcome::UsageReset(_)) => "COMPLETED",
            Some(_) => "FAILED",
            None => "ACCEPTED",
        };
        let mut intent = json!({"name":format!("usageRecoveryIntents/{}",self.key.intent(false)),"state":state});
        if let Some(Outcome::UsageReset(reset)) = &self.outcome {
            intent["reset"] = json!(reset);
        }
        intent
    }

    pub(super) fn preview(&self) -> S3Result<Value> {
        let mut value = self.render()?;
        value["name"] = json!(format!("operations/scanner-preview-{}", self.key.id));
        value["done"] = json!(true);
        value["metadata"]["state"] = json!("SUCCEEDED");
        value["metadata"]["validateOnly"] = json!(true);
        value["response"] = json!({"name":format!("usageRecoveryIntents/{}",self.key.intent(true)),"state":"VALIDATED"});
        Ok(value)
    }

    pub(super) fn render(&self) -> S3Result<Value> {
        let state = match self.outcome {
            Some(Outcome::Failed) => "FAILED",
            Some(_) => "SUCCEEDED",
            None if OffsetDateTime::now_utc() - self.created > time::Duration::minutes(15) => "UNKNOWN",
            None => "RUNNING",
        };
        let mut result = json!({
            "name":format!("operations/{PREFIX}{}",self.key.id),
            "done":self.outcome.is_some(),
            "metadata":{
                "target":"scanner","state":state,"resultsAvailable":false,"cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?,
            }
        });
        if let Some(finished) = self.finished {
            result["metadata"]["updateTime"] = json!(finished.format(&Rfc3339).map_err(|_| unavailable())?);
        }
        match &self.outcome {
            Some(Outcome::Cycle { state, etag }) => result["response"] = json!({"name":"scanner","state":state,"etag":etag}),
            Some(Outcome::Usage | Outcome::UsageReset(_)) => result["response"] = self.intent(),
            Some(Outcome::Failed) => {
                result["error"] = json!({"code":14,"message":"Scanner reset could not be confirmed.","details":[]})
            }
            None => {}
        }
        Ok(result)
    }
}

pub(in crate::admin::handlers) async fn usage_intent(
    store: &Arc<ECStore>,
    owner: [u8; 32],
    intent: &str,
) -> S3Result<Option<Value>> {
    let Some(key) = Key::from_intent(store.id, owner, intent) else { return Ok(None) };
    Ok(key
        .read(store)
        .await?
        .filter(|row| row.kind == Kind::Usage)
        .map(|row| row.intent()))
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix(PREFIX).and_then(canonical_id) else { return Ok(None) };
    visible(req, store, id, None).await
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let owner = caller_digest(req)?;
    let key = Key {
        deployment: store.id,
        owner,
        id,
    };
    let Some(row) = key.read(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|cutoff| row.created > cutoff)
        || row
            .finished
            .is_some_and(|t| OffsetDateTime::now_utc() - t >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    if authorize(req, store).await? != owner {
        return Err(s3_error!(AccessDenied));
    }
    row.render().map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let path = prefix(store.id, owner);
    list_operation_ids(store, path, after, continuation).await
}
