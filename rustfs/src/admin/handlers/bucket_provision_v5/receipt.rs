// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{
    MAX_RECORD_BYTES, TERMINAL_RETENTION, list_operation_ids, write_operation_record,
};
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use serde_json::json;
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

const PROVISION: &str = "provision-bucket";
const RESUME: &str = "resume-bucket-provisioning";

pub(super) fn parse_name(name: &str) -> Option<(bool, Uuid)> {
    for (method, resume) in [(PROVISION, false), (RESUME, true)] {
        if let Some(raw) = name.strip_prefix(method).and_then(|s| s.strip_prefix('-')) {
            return canonical_id(raw).map(|id| (resume, id));
        }
    }
    None
}

fn method(resume: bool) -> &'static str {
    if resume { RESUME } else { PROVISION }
}

#[derive(Clone, Copy, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
    resume: bool,
}

fn prefix(deployment: Uuid, owner: &[u8; 32], resume: bool) -> String {
    format!("admin-v5/operations/{}/{deployment}/{}/", method(resume), faster_hex::hex_string(owner))
}

impl Key {
    pub(super) fn new(req: &AdminRequest, store: &ECStore, id: Uuid, resume: bool) -> S3Result<Self> {
        if store.id.is_nil() {
            return Err(unavailable());
        }
        Ok(Self {
            deployment: store.id,
            owner: caller_digest(req)?,
            id,
            resume,
        })
    }

    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.owner, self.resume), self.id)
    }

    pub(super) fn setup_lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
        let (raw, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(v) => v,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let receipt: Receipt = serde_json::from_slice(&raw).map_err(|_| unavailable())?;
        if receipt.version != 1
            || receipt.key != self
            || receipt.incarnation.is_nil()
            || receipt.bound_etag.is_some() != self.resume
            || (receipt.state == State::Pending) != receipt.finished.is_none()
            || (!self.resume && receipt.plan.request_id != self.id.to_string())
            || canonical_id(&receipt.plan.request_id).is_none()
        {
            return Err(unavailable());
        }
        Ok(Some((receipt, info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum State {
    Pending,
    Failed,
    Conflict,
    Complete,
    Partial,
}

impl State {
    pub(super) fn succeeded(self) -> bool {
        matches!(self, Self::Complete | Self::Partial)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    version: u8,
    key: Key,
    pub(super) plan: Plan,
    pub(super) incarnation: Uuid,
    pub(super) state: State,
    created: OffsetDateTime,
    finished: Option<OffsetDateTime>,
    pub(super) bound_etag: Option<String>,
    // Advancing the setup invalidates old resume attempts without changing the original result.
    latest: Option<(Uuid, State)>,
}

impl Receipt {
    pub(super) fn new(key: Key, plan: Plan) -> Self {
        Self {
            version: 1,
            key,
            plan,
            incarnation: Uuid::new_v4(),
            state: State::Pending,
            created: OffsetDateTime::now_utc(),
            finished: None,
            bound_etag: None,
            latest: None,
        }
    }

    pub(super) fn matches(&self, input: &Plan) -> S3Result<bool> {
        let canonical = |v: &Plan| serde_json::to_vec(v).map_err(|_| unavailable());
        Ok(canonical(&self.plan)? == canonical(input)?)
    }

    pub(super) fn resume(&self, key: Key, etag: String) -> Self {
        Self {
            incarnation: self.incarnation,
            bound_etag: Some(etag),
            ..Self::new(key, self.plan.clone())
        }
    }

    fn etag(&self, id: Uuid, resume: bool) -> String {
        let mut hash = Sha256::new();
        hash.update(self.incarnation.as_bytes());
        hash.update([u8::from(resume)]);
        hash.update(id.as_bytes());
        format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
    }

    pub(super) fn can_resume(&self, etag: &str) -> bool {
        let (id, state) = self.latest.unwrap_or((self.key.id, self.state));
        state == State::Partial && self.etag(id, self.latest.is_some()) == etag
    }

    async fn save(&self, store: &Arc<ECStore>, revision: Option<String>, guard: &WriteCommitGuard) -> S3Result<()> {
        if guard.is_lock_lost() || store.id != self.key.deployment {
            return Err(unavailable());
        }
        let preconditions = HTTPPreconditions {
            if_none_match: revision.is_none().then(|| "*".to_owned()),
            if_match: revision,
            ..Default::default()
        };
        write_operation_record(store.clone(), &self.key.path(), self, preconditions)
            .await
            .map_err(|_| unavailable())
    }

    pub(super) async fn admit(&self, store: &Arc<ECStore>, guard: &WriteCommitGuard) -> S3Result<String> {
        self.save(store, None, guard).await?;
        let (row, revision) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if row.incarnation != self.incarnation || row.state != State::Pending || !row.matches(&self.plan)? {
            return Err(unavailable());
        }
        Ok(revision)
    }

    pub(super) async fn finish(
        &mut self,
        store: &Arc<ECStore>,
        revision: String,
        state: State,
        guard: &WriteCommitGuard,
    ) -> S3Result<()> {
        self.state = state;
        self.finished = Some(OffsetDateTime::now_utc());
        self.save(store, Some(revision), guard).await
    }

    pub(super) async fn advance(
        &mut self,
        store: &Arc<ECStore>,
        revision: String,
        resume: &Self,
        guard: &WriteCommitGuard,
    ) -> S3Result<()> {
        self.latest = Some((resume.key.id, resume.state));
        self.save(store, Some(revision), guard).await
    }

    fn steps(&self) -> Vec<Value> {
        let mut steps =
            vec![json!({"step": if self.plan.object_lock { "CREATE_WITH_LOCK" } else { "CREATE" }, "state":"SUCCEEDED"})];
        if self.plan.versioning {
            steps.push(json!({"step":"VERSIONING","state":"SUCCEEDED"}));
        }
        if self.plan.retention.is_some() {
            steps.push(json!({"step":"RETENTION","state":"SUCCEEDED"}));
        }
        if self.plan.quota.is_some() {
            steps.push(if self.state == State::Partial {
                json!({"step":"QUOTA","state":"FAILED","reason":"QUOTA_RELOAD_UNCONFIRMED","retryable":true})
            } else {
                json!({"step":"QUOTA","state":"SUCCEEDED"})
            });
        } else if self.state == State::Partial {
            steps.push(json!({"step":"RELOAD","state":"FAILED","reason":"METADATA_RELOAD_UNCONFIRMED","retryable":true}));
        }
        steps
    }

    pub(super) fn render(&self) -> S3Result<Value> {
        let state = match self.state {
            State::Pending => "PENDING",
            State::Complete => "SUCCEEDED",
            State::Partial => "PARTIAL",
            State::Conflict | State::Failed => "FAILED",
        };
        let mut op = json!({
            "name":format!("operations/{}-{}", method(self.key.resume), self.key.id),
            "metadata":{
                "target":format!("buckets/{}", self.plan.bucket),
                "state":state, "resultsAvailable":false, "cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_| unavailable())?,
                "updateTime":self.finished.unwrap_or(self.created).format(&Rfc3339).map_err(|_| unavailable())?,
            },
            "done":self.state != State::Pending,
        });
        if self.state.succeeded() {
            op["response"] = json!({
                "@type":"type.googleapis.com/rustfs.admin.v5.BucketSetup",
                "name":format!("bucketSetups/{}", self.plan.request_id),
                "bucket": self.plan.bucket, "state":state, "steps":self.steps(),
                "etag": self.etag(self.key.id, self.key.resume)
            });
        } else if self.state != State::Pending {
            op["error"] = json!({"code": if self.state == State::Conflict { 6 } else { 13 },
                "message":"The bucket could not be provisioned.", "details":[]});
        }
        Ok(op)
    }
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    resume: bool,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let key = Key::new(req, store, id, resume)?;
    let Some((receipt, _)) = key.read(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|t| receipt.created > t)
        || receipt
            .finished
            .is_some_and(|t| OffsetDateTime::now_utc() - t >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    receipt.plan.authorize(req, resume).await?;
    if receipt.state.succeeded() && current(store, &receipt.plan.bucket).await? != Some(receipt.incarnation) {
        return Ok(None);
    }
    receipt.render().map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    resume: bool,
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let key = prefix(store.id, owner, resume);
    list_operation_ids(store, key, after, continuation).await
}
