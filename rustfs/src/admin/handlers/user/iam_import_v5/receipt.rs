// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{TERMINAL_RETENTION, list_operation_ids, write_bounded_operation_record};
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use rustfs_s3_types::s3_error;
use time::format_description::well_known::Rfc3339;

const MAX_RECEIPT: usize = 256 * 1024;

// A writer keeps the lifecycle lock while applying entries. A concurrent
// retry only needs the first durable receipt, never another worker.
pub(super) static PUBLISHED: tokio::sync::Notify = tokio::sync::Notify::const_new();

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    pub(super) deployment: Uuid,
    pub(super) owner: [u8; 32],
    pub(super) id: Uuid,
}

fn prefix(deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/create-iam-import/{deployment}/{}/", faster_hex::hex_string(owner))
}

impl Key {
    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.owner), self.id)
    }

    pub(super) async fn wait_for_claim(
        self,
        store: &Arc<ECStore>,
        mut published: tokio::sync::futures::Notified<'static>,
    ) -> S3Result<Receipt> {
        loop {
            published.await;
            // Subscribe before reading. A different import can wake us too.
            published = PUBLISHED.notified();
            if let Some((receipt, _)) = self.load(store).await? {
                return Ok(receipt);
            }
        }
    }

    pub(super) async fn load(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECEIPT,
        )
        .await
        {
            Ok(result) => result,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let receipt: Receipt = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        receipt.validate(self)?;
        Ok(Some((receipt, info.etag.filter(|s| !s.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Category {
    Policies,
    Users,
    Groups,
    ServiceAccounts,
    UserPolicyBindings,
    GroupPolicyBindings,
    StsPolicyBindings,
}

#[derive(Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
pub(super) enum Outcome {
    Pending,
    Applying,
    Applied,
    Failed,
    Skipped,
    Unconfirmed,
}

impl Outcome {
    fn state(self) -> Option<&'static str> {
        match self {
            Self::Applied => Some("SUCCEEDED"),
            Self::Failed => Some("FAILED"),
            Self::Skipped => Some("SKIPPED"),
            Self::Unconfirmed => Some("UNCONFIRMED"),
            Self::Applying | Self::Pending => None,
        }
    }
}

// No access keys, policy documents, credential material, archive bytes or
// backend errors belong in this record. Row numbers refer to sorted ZIP maps.
#[derive(Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::admin::handlers) struct Receipt {
    pub(super) key: Key,
    pub(super) upload: Uuid,
    pub(super) revision: Uuid,
    pub(super) sha256: String,
    pub(super) plan: String,
    pub(super) validate_only: bool,
    pub(super) entries: Vec<(Category, Outcome)>,
    pub(super) worker: Uuid,
    pub(super) created: OffsetDateTime,
    pub(super) updated: OffsetDateTime,
}

impl Receipt {
    fn validate(&self, key: Key) -> S3Result<()> {
        let completed = self.completed();
        if self.key != key
            || key.deployment.is_nil()
            || key.id.is_nil()
            || self.upload.is_nil()
            || self.revision.is_nil()
            || !digest(&self.sha256)
            || self.plan_id().is_none()
            || self.validate_only
                && (self.plan_id() != Some(key.id)
                    || self
                        .entries
                        .iter()
                        .any(|(_, state)| !matches!(state, Outcome::Skipped | Outcome::Failed)))
            || self.worker.is_nil()
            || self.entries.len() > LIMIT
            || self.entries.windows(2).any(|pair| pair[0].0 > pair[1].0)
            || self
                .entries
                .iter()
                .skip(completed + 1)
                .any(|(_, state)| *state != Outcome::Pending)
        {
            return Err(unavailable());
        }
        Ok(())
    }

    fn plan_id(&self) -> Option<Uuid> {
        preview_id(&self.plan)
    }

    pub(super) async fn save(&self, store: &Arc<ECStore>, lock: &WriteCommitGuard, previous: Option<String>) -> S3Result<String> {
        self.validate(self.key)?;
        if lock.is_lock_lost() || self.key.deployment != store.id {
            return Err(unavailable());
        }
        let initial = previous.is_none();
        let conditions = HTTPPreconditions {
            if_none_match: initial.then(|| "*".to_owned()),
            if_match: previous,
            ..Default::default()
        };
        write_bounded_operation_record(store.clone(), &self.key.path(), self, conditions, MAX_RECEIPT)
            .await
            .map_err(|_| unavailable())?;
        let (stored, etag) = self.key.load(store).await?.ok_or_else(unavailable)?;
        if stored != *self || lock.is_lock_lost() {
            return Err(unavailable());
        }
        if initial {
            PUBLISHED.notify_waiters();
        }
        Ok(etag)
    }

    pub(super) fn matches(&self, input: &Import, upload: Uuid) -> bool {
        self.upload == upload
            && self.validate_only == input.validate_only
            && (input.validate_only || input.plan_id.as_ref() == Some(&self.plan))
    }

    pub(super) fn confirms(&self, request: &Self) -> bool {
        self.validate_only
            && !request.validate_only
            && self.plan == request.plan
            && self.key.owner == request.key.owner
            && self.key.deployment == request.key.deployment
            && self.upload == request.upload
            && self.revision == request.revision
            && self.sha256 == request.sha256
            && self.entries == request.entries
            && self.entries.iter().all(|(_, state)| *state == Outcome::Skipped)
    }

    pub(super) fn interrupt(&mut self) {
        for (_, state) in &mut self.entries {
            *state = match *state {
                Outcome::Applying => Outcome::Unconfirmed,
                Outcome::Pending => Outcome::Skipped,
                terminal => terminal,
            }
        }
    }

    pub(super) fn observe(&mut self, store: &Arc<ECStore>) -> S3Result<()> {
        if !self.done() && !batch::Worker::active(self.worker) {
            let _pin = store.try_pin_topology().ok_or_else(unavailable)?;
            if !single_node_deployment(store) {
                return Err(unavailable());
            }
            // An abandoned write is never resumed, even when the client
            // supplies the same requestId after a restart.
            self.interrupt();
        }
        Ok(())
    }

    pub(in crate::admin::handlers) fn completed(&self) -> usize {
        self.entries.iter().take_while(|(_, state)| state.state().is_some()).count()
    }

    pub(super) fn done(&self) -> bool {
        self.completed() == self.entries.len()
    }

    fn name(&self) -> String {
        format!("operations/{PREFIX}{}", self.key.id)
    }

    pub(in crate::admin::handlers) fn results(&self, upper: usize, filter: Option<&str>) -> Vec<Value> {
        self.entries
            .iter()
            .take(upper)
            .enumerate()
            .filter_map(|(index, (category, outcome))| {
                let state = outcome.state()?;
                if filter.is_some_and(|expected| expected != state) {
                    return None;
                }
                let mut result = json!({
                    "name": format!("{}/results/{index}",self.name()), "target":category,
                    "inputIndex":index, "sequence":(index+1).to_string(), "state":state, "retryable":false,
                });
                if matches!(outcome, Outcome::Failed | Outcome::Unconfirmed) {
                    result["error"] = if *outcome == Outcome::Failed {
                        json!({"code":9, "message":"IAM import rejected this entry.", "details":[]})
                    } else {
                        json!({"code":2, "message":"Check the original target before taking further action.", "details":[]})
                    };
                }
                Some(result)
            })
            .collect()
    }

    pub(in crate::admin::handlers) fn render(&self) -> S3Result<Value> {
        let count = |value: Outcome| self.entries.iter().filter(|(_, outcome)| *outcome == value).count();
        let (applied, skipped, failed, unconfirmed) = (
            count(Outcome::Applied),
            count(Outcome::Skipped),
            count(Outcome::Failed),
            count(Outcome::Unconfirmed),
        );
        let done = self.done();
        let state = if !done {
            "RUNNING"
        } else if failed + unconfirmed > 0 || (!self.validate_only && skipped > 0) {
            "PARTIAL"
        } else {
            "SUCCEEDED"
        };
        let mut result = json!({"name":self.name(),"done":done,"metadata":{
            "target":"iamImports","state":state,"resultsAvailable":self.completed()>0,"cancelable":false,
            "validateOnly":self.validate_only,"totalCount":self.entries.len(),
            "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?,
            "updateTime":self.updated.format(&Rfc3339).map_err(|_|unavailable())?,
        }});
        if done {
            result["response"] = json!({"applied":applied.to_string(),"skipped":skipped.to_string(),
                "failed":failed.to_string(),"unconfirmed":unconfirmed.to_string()});
            if !self.validate_only || failed == 0 {
                result["response"]["planId"] = json!(self.plan);
            }
        }
        Ok(result)
    }
}

async fn read(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Receipt>> {
    let key = Key {
        deployment: store.id,
        owner: batch::owner(req).await?,
        id,
    };
    let Some((mut receipt, _)) = key.load(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|time| receipt.created > time) {
        return Ok(None);
    }
    authorize(req, AdminAction::ImportIAMAction).await?;
    if !receipt.done() && !batch::Worker::active(receipt.worker) {
        // The worker may have committed the last result between the first
        // read and dropping its active marker. Only the final read is stable.
        receipt = key.load(store).await?.ok_or_else(unavailable)?.0;
        receipt.observe(store)?;
    }
    if receipt.done() && OffsetDateTime::now_utc() - receipt.updated >= TERMINAL_RETENTION {
        return Ok(None);
    }
    Ok(Some(receipt))
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, id: Uuid) -> S3Result<Receipt> {
    read(req, store, id, None)
        .await?
        .ok_or_else(|| s3_error!(NoSuchKey, "operation not found"))
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: OffsetDateTime,
) -> S3Result<Option<Value>> {
    read(req, store, id, Some(admitted_by))
        .await?
        .map(|receipt| receipt.render())
        .transpose()
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    list_operation_ids(store.clone(), prefix(store.id, owner), after, continuation).await
}
