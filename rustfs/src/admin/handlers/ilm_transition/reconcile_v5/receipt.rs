// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{
    MAX_RECORD_BYTES, TERMINAL_RETENTION, list_operation_ids, write_operation_record,
};
use crate::storage::storage_api::{contract::object::HTTPPreconditions, ecstore_config::com};
use rustfs_s3_types::s3_error;
use time::format_description::well_known::Rfc3339;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Kind {
    State,
    Transaction,
    Recovery,
}

impl Kind {
    fn method(self) -> &'static str {
        match self {
            Self::State => "reconcile-transition-state",
            Self::Transaction => "reconcile-transition-transaction",
            Self::Recovery => "retry-transition-recovery",
        }
    }

    fn prefix(self, deployment: Uuid, owner: &[u8; 32]) -> String {
        format!("admin-v5/operations/{}/{deployment}/{}/", self.method(), faster_hex::hex_string(owner))
    }

    async fn visible(
        self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        id: Uuid,
        admitted_by: Option<OffsetDateTime>,
    ) -> S3Result<Option<Value>> {
        let key = Key {
            deployment: store.id,
            owner: caller_digest(req)?,
            id,
            kind: self,
        };
        let Some((receipt, _)) = key.read(store).await? else {
            return Ok(None);
        };
        if admitted_by.is_some_and(|cutoff| receipt.created > cutoff)
            || receipt
                .finished
                .is_some_and(|time| OffsetDateTime::now_utc() - time >= TERMINAL_RETENTION)
        {
            return Ok(None);
        }
        if authorize(req).await? != key.owner {
            return Err(s3_error!(AccessDenied));
        }
        receipt.render(None).map(Some)
    }
}

impl Target {
    fn kind(self) -> Kind {
        match self {
            Self::State => Kind::State,
            Self::Transaction(_) => Kind::Transaction,
            Self::Recovery(_) => Kind::Recovery,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
    kind: Kind,
}

impl Key {
    pub(super) fn new(deployment: Uuid, owner: [u8; 32], id: Uuid, target: Target) -> Self {
        Self {
            deployment,
            owner,
            id,
            kind: target.kind(),
        }
    }

    fn path(self) -> String {
        format!("{}{}.json", self.kind.prefix(self.deployment, &self.owner), self.id)
    }

    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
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
        let row: Receipt = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        row.validate(self)?;
        Ok(Some((row, info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    version: u8,
    key: Key,
    pub(super) binding: [u8; 32],
    pub(super) target: Target,
    created: OffsetDateTime,
    finished: Option<OffsetDateTime>,
    pub(super) outcome: Option<Outcome>,
}

impl Receipt {
    pub(super) fn new(key: Key, binding: [u8; 32], target: Target) -> Self {
        Self {
            version: 1,
            key,
            binding,
            target,
            created: OffsetDateTime::now_utc(),
            finished: None,
            outcome: None,
        }
    }

    fn validate(&self, key: Key) -> S3Result<()> {
        if self.version != 1
            || self.key != key
            || key.deployment.is_nil()
            || key.id.is_nil()
            || self.target.kind() != key.kind
            || matches!(self.target,Target::Transaction(id) if id.is_nil())
            || self.outcome.is_some() != self.finished.is_some()
            || !matches!(
                (self.target, self.outcome),
                (_, None | Some(Outcome::StateChanged | Outcome::CommitUnconfirmed))
                    | (Target::State, Some(Outcome::Migrated))
                    | (Target::Transaction(_), Some(Outcome::CandidateDeleted | Outcome::JournalFinalized))
                    | (Target::Recovery(_), Some(Outcome::RetryRequested))
            )
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) async fn save(
        &self,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: Option<String>,
    ) -> S3Result<String> {
        self.validate(self.key)?;
        if guard.is_lock_lost() || store.id != self.key.deployment {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: revision.is_none().then(|| "*".to_owned()),
            if_match: revision,
            ..Default::default()
        };
        write_operation_record(store.clone(), &self.key.path(), self, conditions)
            .await
            .map_err(|_| unavailable())?;
        let (saved, revision) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if saved != *self || guard.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(revision)
    }

    pub(super) async fn finish(
        &mut self,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: String,
        outcome: Outcome,
    ) -> S3Result<()> {
        self.finished = Some(OffsetDateTime::now_utc());
        self.outcome = Some(outcome);
        self.save(store, guard, Some(revision)).await?;
        Ok(())
    }

    pub(super) fn render(&self, preview: Option<Value>) -> S3Result<Value> {
        self.validate(self.key)?;
        let state = match self.outcome {
            None if preview.is_none() => "RUNNING",
            Some(Outcome::CommitUnconfirmed) => "UNKNOWN",
            Some(Outcome::StateChanged) => "FAILED",
            _ => "SUCCEEDED",
        };
        let method = match (self.key.kind, preview.is_some()) {
            (Kind::State, true) => "validate-transition-state",
            (Kind::Transaction, true) => "validate-transition-transaction",
            (Kind::Recovery, true) => "validate-transition-recovery",
            (kind, false) => kind.method(),
        };
        let mut operation = json!({
            "name":format!("operations/{method}-{}",self.key.id),"done":preview.is_some() || self.finished.is_some(),
            "metadata":{"target":self.target.name(),"state":state,"validateOnly":preview.is_some(),"resultsAvailable":false,"cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?,
                "updateTime":self.finished.unwrap_or(self.created).format(&Rfc3339).map_err(|_|unavailable())?}
        });
        if let Some(result) = preview {
            operation["response"] = result;
        } else if let Some(outcome) = self.outcome {
            match outcome {
                Outcome::StateChanged => {
                    operation["error"] = json!({"code":10,"message":"The observed transition changed.","details":[]});
                }
                Outcome::CommitUnconfirmed => {
                    operation["error"] =
                        json!({"code":2,"message":"The outcome of this transition could not be confirmed.","details":[]});
                }
                _ => operation["response"] = json!({"state":outcome}),
            }
        }
        Ok(operation)
    }
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    for kind in [Kind::State, Kind::Transaction, Kind::Recovery] {
        if let Some(id) = name
            .strip_prefix(kind.method())
            .and_then(|raw| raw.strip_prefix('-'))
            .and_then(canonical_id)
        {
            return kind.visible(req, store, id, None).await;
        }
    }
    Ok(None)
}

pub(in crate::admin::handlers) mod state {
    use super::*;

    pub(in crate::admin::handlers) async fn visible(
        req: &AdminRequest,
        store: &Arc<ECStore>,
        id: Uuid,
        admitted_by: Option<OffsetDateTime>,
    ) -> S3Result<Option<Value>> {
        Kind::State.visible(req, store, id, admitted_by).await
    }

    pub(in crate::admin::handlers) async fn list_ids(
        store: Arc<ECStore>,
        owner: &[u8; 32],
        after: Option<Uuid>,
        continuation: Option<String>,
    ) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
        let prefix = Kind::State.prefix(store.id, owner);
        list_operation_ids(store, prefix, after, continuation).await
    }
}

pub(in crate::admin::handlers) mod recovery {
    use super::*;

    pub(in crate::admin::handlers) async fn visible(
        req: &AdminRequest,
        store: &Arc<ECStore>,
        id: Uuid,
        admitted_by: Option<OffsetDateTime>,
    ) -> S3Result<Option<Value>> {
        Kind::Recovery.visible(req, store, id, admitted_by).await
    }

    pub(in crate::admin::handlers) async fn list_ids(
        store: Arc<ECStore>,
        owner: &[u8; 32],
        after: Option<Uuid>,
        continuation: Option<String>,
    ) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
        let prefix = Kind::Recovery.prefix(store.id, owner);
        list_operation_ids(store, prefix, after, continuation).await
    }
}

pub(in crate::admin::handlers) mod transaction {
    use super::*;

    pub(in crate::admin::handlers) async fn visible(
        req: &AdminRequest,
        store: &Arc<ECStore>,
        id: Uuid,
        admitted_by: Option<OffsetDateTime>,
    ) -> S3Result<Option<Value>> {
        Kind::Transaction.visible(req, store, id, admitted_by).await
    }

    pub(in crate::admin::handlers) async fn list_ids(
        store: Arc<ECStore>,
        owner: &[u8; 32],
        after: Option<Uuid>,
        continuation: Option<String>,
    ) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
        let prefix = Kind::Transaction.prefix(store.id, owner);
        list_operation_ids(store, prefix, after, continuation).await
    }
}
