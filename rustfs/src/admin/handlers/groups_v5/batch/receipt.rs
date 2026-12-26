// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A bounded receipt per caller and request. Persist intent before each IAM change,
//! then its outcome. Losing a worker never gives a second worker permission to write.

use super::{Actions, DirectoryRequest, LIMIT, OPERATION_PREFIX, uuid_v4};
use crate::admin::handlers::admin_v5::single_node_deployment;
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, TERMINAL_RETENTION, write_operation_record};
use crate::admin::operation::AdminRequest;
use crate::storage::storage_api::{
    ECStore, StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com,
    ecstore_error::Error as StorageError, with_config_object_write_lock,
};
use parking_lot::Mutex;
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, LazyLock};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

// The API is restricted to a single serving node. Never infer that a remote
// worker stopped from this process-local set after a topology change.
static ACTIVE: LazyLock<Mutex<HashSet<Uuid>>> = LazyLock::new(Mutex::default);

pub(super) struct Worker(Uuid);

impl Worker {
    pub(super) fn reserve() -> S3Result<Self> {
        let mut workers = ACTIVE.lock();
        let id = Uuid::new_v4();
        if workers.len() >= 8 || !workers.insert(id) {
            return Err(s3_error!(ServiceUnavailable));
        }
        Ok(Self(id))
    }

    pub(super) fn id(&self) -> Uuid {
        self.0
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        ACTIVE.lock().remove(&self.0);
    }
}

#[derive(Clone, Copy, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    pub(super) caller: [u8; 32],
    id: Uuid,
}

pub(super) fn prefix(deployment: Uuid, caller: &[u8; 32]) -> String {
    format!(
        "admin-v5/operations/batch-modify-group-members/{deployment}/{}/",
        faster_hex::hex_string(caller)
    )
}

impl Key {
    pub(super) fn new(store: &ECStore, caller: [u8; 32], id: Uuid) -> Self {
        Self {
            deployment: store.id,
            caller,
            id,
        }
    }

    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.caller), self.id)
    }

    async fn load(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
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
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        };
        let receipt: Receipt = serde_json::from_slice(&bytes).map_err(|_| s3_error!(ServiceUnavailable))?;
        if receipt.key != self || !receipt.valid() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let revision = info
            .etag
            .filter(|value| !value.is_empty())
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        Ok(Some((receipt, revision)))
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<Receipt>> {
        match self.load(store).await? {
            Some((receipt, _)) if receipt.expired() => Err(s3_error!(NoSuchKey, "operation expired")),
            other => Ok(other.map(|(receipt, _)| receipt)),
        }
    }

    // Serialize cancellation with intent and completion. The attempt object
    // is separate from the receipt, whose revision is also checked on write.
    pub(super) async fn transition(self, store: &Arc<ECStore>, change: Transition) -> S3Result<Receipt> {
        let store = store.clone();
        with_config_object_write_lock(store.clone(), format!("{}:attempt", self.path()), move |guard| async move {
            let (mut receipt, revision) = self.load(&store).await?.ok_or_else(|| s3_error!(NoSuchKey))?;
            if receipt.advance(change)? {
                if guard.is_lock_lost() {
                    return Err(s3_error!(ServiceUnavailable));
                }
                let options = HTTPPreconditions {
                    if_match: Some(revision),
                    ..Default::default()
                };
                write_operation_record(store, &self.path(), &receipt, options)
                    .await
                    .map_err(|_| s3_error!(ServiceUnavailable))?;
            }
            Ok(receipt)
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
    }
}

pub(super) enum Transition {
    Start(Uuid, usize),
    Finish(Uuid, usize, Outcome),
    Cancel,
    Recover,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Outcome {
    Succeeded,
    Denied,
    NotFound,
    Conflict,
    Invalid,
    Unavailable,
    Unconfirmed,
    Cancelled,
}

impl Outcome {
    fn error(self) -> Option<Value> {
        let (code, message) = match self {
            Self::Succeeded => return None,
            Self::Cancelled => (1, "Change cancelled before execution."),
            Self::Unconfirmed => (2, "Outcome unconfirmed. Check membership before retrying."),
            Self::Invalid => (3, "Invalid membership change."),
            Self::NotFound => (5, "Group or user not found."),
            Self::Denied => (7, "Permission denied."),
            Self::Conflict => (10, "Group changed. Refresh before retrying."),
            Self::Unavailable => (14, "Change could not be started."),
        };
        Some(json!({"code": code, "message": message, "details": []}))
    }

    fn state(self) -> &'static str {
        match self {
            Self::Succeeded => "SUCCEEDED",
            Self::Unconfirmed => "UNCONFIRMED",
            Self::Cancelled => "CANCELLED",
            _ => "FAILED",
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(in crate::admin::handlers) struct Receipt {
    version: u8,
    pub(super) key: Key,
    pub(super) digest: [u8; 32],
    worker: Uuid,
    pub(super) actions: Actions,
    pub(in crate::admin::handlers) created: OffsetDateTime,
    updated: OffsetDateTime,
    total: usize,
    applying: bool,
    cancelled: bool,
    // A contiguous prefix in request order. If applying, its index is results.len().
    results: Vec<Outcome>,
}

impl Receipt {
    pub(super) fn new(key: Key, digest: [u8; 32], worker: Uuid, actions: Actions, total: usize) -> Self {
        let now = OffsetDateTime::now_utc();
        Self {
            version: 1,
            key,
            digest,
            worker,
            actions,
            created: now,
            updated: now,
            total,
            applying: false,
            cancelled: false,
            results: Vec::new(),
        }
    }

    fn valid(&self) -> bool {
        self.version == 1
            && uuid_v4(self.worker)
            && uuid_v4(self.key.id)
            && !self.key.deployment.is_nil()
            && (self.actions.add || self.actions.remove)
            && (1..=LIMIT).contains(&self.total)
            && self.results.len() <= self.total
            && !(self.applying && self.done())
            && (!self.results.contains(&Outcome::Cancelled) || (self.cancelled && self.done()))
    }

    pub(super) async fn create(&self, store: Arc<ECStore>) -> Result<(), StorageError> {
        if !self.valid() {
            return Err(StorageError::other("invalid group batch admission"));
        }
        let options = HTTPPreconditions {
            if_none_match: Some("*".to_owned()),
            ..Default::default()
        };
        write_operation_record(store, &self.key.path(), self, options).await
    }

    pub(super) fn done(&self) -> bool {
        self.results.len() == self.total
    }

    fn expired(&self) -> bool {
        self.done() && OffsetDateTime::now_utc() - self.updated >= TERMINAL_RETENTION
    }

    pub(super) async fn authorize(&self, req: &AdminRequest) -> S3Result<()> {
        self.actions.require(&DirectoryRequest::resolve(req).await?).await
    }

    pub(super) async fn observe(self, store: &Arc<ECStore>) -> S3Result<Self> {
        if self.done() || ACTIVE.lock().contains(&self.worker) {
            return Ok(self);
        }
        let _pin = store.try_pin_topology().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if !single_node_deployment(store) {
            return Err(s3_error!(ServiceUnavailable));
        }
        // Re-read under the lock. A worker can have finished between load and observation.
        self.key.transition(store, Transition::Recover).await
    }

    fn advance(&mut self, change: Transition) -> S3Result<bool> {
        if self.done() {
            return Ok(false);
        }
        match change {
            Transition::Start(id, index) if self.worker == id && self.results.len() == index && !self.applying => {
                self.applying = true;
            }
            Transition::Finish(id, index, result) if self.worker == id && self.results.len() == index && self.applying => {
                self.results.push(result);
                self.applying = false;
            }
            Transition::Cancel => self.cancelled = true,
            Transition::Recover if !ACTIVE.lock().contains(&self.worker) => {
                if self.applying {
                    self.results.push(Outcome::Unconfirmed);
                    self.applying = false;
                }
                if !self.cancelled {
                    self.results.resize(self.total, Outcome::Unavailable);
                }
            }
            _ => return Err(s3_error!(ServiceUnavailable)),
        }
        if self.cancelled && !self.applying {
            self.results.resize(self.total, Outcome::Cancelled);
        }
        self.updated = OffsetDateTime::now_utc();
        Ok(true)
    }

    fn name(&self) -> String {
        format!("operations/{OPERATION_PREFIX}{}", self.key.id)
    }

    pub(in crate::admin::handlers) fn render(&self) -> S3Result<Value> {
        let failed: BTreeMap<_, _> = self
            .results
            .iter()
            .enumerate()
            .filter_map(|(index, outcome)| outcome.error().map(|error| (index, error)))
            .collect();
        let succeeded = self.results.len() - failed.len();
        let state = if !self.done() {
            if self.results.is_empty() && !self.applying {
                "PENDING"
            } else {
                "RUNNING"
            }
        } else if failed.is_empty() {
            "SUCCEEDED"
        } else if succeeded > 0 {
            "PARTIAL"
        } else if self.results.iter().all(|item| *item == Outcome::Cancelled) {
            "CANCELLED"
        } else {
            "FAILED"
        };
        let mut result = json!({
            "name": self.name(), "done": self.done(),
            "metadata": {
                "target": "groups", "state": state, "totalCount": self.total,
                "succeededCount": succeeded, "failedRequests": failed,
                "createTime": self.created.format(&Rfc3339).map_err(|_| s3_error!(ServiceUnavailable))?,
                "updateTime": self.updated.format(&Rfc3339).map_err(|_| s3_error!(ServiceUnavailable))?,
                "resultsAvailable": !self.results.is_empty(), "cancelable": !self.cancelled && !self.done(),
            },
        });
        if self.done() {
            if succeeded > 0 {
                result["response"] = json!({});
            } else if let Some(index) = self.results.iter().position(|outcome| *outcome == Outcome::Unconfirmed) {
                result["error"] = result["metadata"]["failedRequests"][index.to_string()].clone();
            } else if self.total == 1 || state == "CANCELLED" {
                result["error"] = result["metadata"]["failedRequests"]["0"].clone();
            } else {
                result["error"] = json!({"code": 10, "message": "No group change succeeded.", "details": []});
            }
        }
        Ok(result)
    }

    pub(in crate::admin::handlers) fn completed(&self) -> usize {
        self.results.len()
    }

    pub(in crate::admin::handlers) fn results(&self, upper: usize, state: Option<&str>) -> Vec<Value> {
        self.results
            .iter()
            .take(upper)
            .enumerate()
            .filter(|(_, outcome)| state.is_none_or(|state| outcome.state() == state))
            .map(|(index, &outcome)| {
                let mut result = json!({
                    "name": format!("{}/results/{index}", self.name()), "inputIndex": index,
                    "sequence": (index + 1).to_string(), "state": outcome.state(),
                    "retryable": matches!(outcome, Outcome::Unavailable | Outcome::Cancelled),
                });
                if let Some(error) = outcome.error() {
                    result["error"] = error;
                }
                result
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(total: usize) -> Receipt {
        let key = Key {
            id: Uuid::new_v4(),
            caller: [1; 32],
            deployment: Uuid::new_v4(),
        };
        Receipt::new(key, [2; 32], Uuid::new_v4(), Actions { add: true, remove: true }, total)
    }

    #[test]
    fn partial_completion_and_cancellation_keep_the_original_indices() {
        let mut receipt = record(4);
        let worker = receipt.worker;
        assert!(receipt.advance(Transition::Start(Uuid::new_v4(), 0)).is_err());
        assert!(receipt.advance(Transition::Finish(worker, 0, Outcome::Succeeded)).is_err());
        receipt.advance(Transition::Start(worker, 0)).unwrap();
        assert!(receipt.advance(Transition::Start(worker, 0)).is_err());
        receipt.advance(Transition::Finish(worker, 0, Outcome::Denied)).unwrap();
        receipt.advance(Transition::Start(worker, 1)).unwrap();
        receipt.advance(Transition::Cancel).unwrap();
        let progress = receipt.render().unwrap();
        assert_eq!(progress["done"], false);
        assert_eq!(progress["metadata"]["cancelable"], false);
        assert!(progress.get("response").is_none());
        assert!(progress["metadata"]["failedRequests"].get("1").is_none());
        let upper = receipt.completed();
        receipt.advance(Transition::Finish(worker, 1, Outcome::Succeeded)).unwrap();
        let response = receipt.render().unwrap();
        assert_eq!(response["done"], true);
        assert_eq!(response["metadata"]["state"], "PARTIAL");
        assert_eq!(response["metadata"]["succeededCount"], 1);
        assert_eq!(response["response"], json!({}));
        assert!(response.get("error").is_none());
        assert_eq!(response["metadata"]["failedRequests"]["0"]["code"], 7);
        assert_eq!(response["metadata"]["failedRequests"]["2"]["code"], 1);
        assert_eq!(receipt.results(upper, None).len(), 1);
        let cancelled = receipt.results(4, Some("CANCELLED"));
        assert_eq!(cancelled.len(), 2);
        assert_eq!(cancelled[0]["sequence"], "3");
        assert_eq!(cancelled[0], receipt.results(4, None)[2]);
        assert_eq!(cancelled[0]["inputIndex"], 2);
        assert!(!receipt.advance(Transition::Start(worker, 2)).unwrap());
    }

    #[test]
    fn interruption_never_replays_a_change_with_no_confirmation() {
        let mut receipt = record(3);
        let worker = receipt.worker;
        receipt.advance(Transition::Start(worker, 0)).unwrap();
        receipt.advance(Transition::Finish(worker, 0, Outcome::Conflict)).unwrap();
        receipt.advance(Transition::Start(worker, 1)).unwrap();
        receipt.advance(Transition::Recover).unwrap();
        assert_eq!(receipt.results, vec![Outcome::Conflict, Outcome::Unconfirmed, Outcome::Unavailable]);
        let outcome = receipt.render().unwrap();
        assert_eq!(outcome["metadata"]["state"], "FAILED");
        assert!(outcome.get("response").is_none());
        assert_eq!(outcome["error"]["code"], 2);
        assert_eq!(outcome["error"], outcome["metadata"]["failedRequests"]["1"]);
        assert_eq!(receipt.results(3, None)[1]["retryable"], false);
        assert!(!receipt.advance(Transition::Recover).unwrap());
        assert!(!receipt.advance(Transition::Finish(worker, 1, Outcome::Succeeded)).unwrap());
    }

    #[test]
    fn bounded_receipt_and_recovery_do_not_require_credentials_or_the_original_request() {
        let mut receipt = record(100);
        receipt.results = vec![Outcome::Unconfirmed; 100];
        assert!(receipt.valid());
        let bytes = serde_json::to_vec(&receipt).unwrap();
        assert!(bytes.len() <= MAX_RECORD_BYTES);
        let mut decoded: Receipt = serde_json::from_slice(&bytes).unwrap();
        assert!(decoded.valid());
        decoded.applying = true;
        assert!(!decoded.valid());
        decoded.applying = false;
        decoded.total = 101;
        assert!(!decoded.valid());
        decoded.total = 99;
        assert!(!decoded.valid());
        let mut cancelled = record(2);
        cancelled.advance(Transition::Cancel).unwrap();
        assert_eq!(cancelled.render().unwrap()["error"]["code"], 1);
        assert!(cancelled.done());
    }

    #[test]
    #[serial_test::serial]
    fn interrupted_group_commit_is_never_reapplied_after_losing_its_receipt() {
        use rustfs_iam::store::{GroupChange, Store as _, object::IAM_CONFIG_PREFIX, object::ObjectStore};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

        crate::app::gating_test_env::run_large_stack_test("group-batch-recovery", || async {
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            ObjectStore::new(store.clone())
                .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
            let group = "receipt-test";
            let user = "receipt-user";
            iam.create_user(
                user,
                &AddOrUpdateUserReq {
                    secret_key: Uuid::new_v4().simple().to_string(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .unwrap();
            iam.create_group(group, Vec::new()).await.unwrap();
            let (_, original) = iam.get_group_description_with_revision(group).await.unwrap();
            let key = Key::new(&store, [7; 32], Uuid::new_v4());
            let worker = Worker::reserve().unwrap();
            let receipt = Receipt::new(
                key,
                [3; 32],
                worker.id(),
                Actions {
                    add: true,
                    remove: false,
                },
                2,
            );
            receipt.create(store.clone()).await.unwrap();
            assert!(matches!(receipt.create(store.clone()).await, Err(StorageError::PreconditionFailed)));
            let stale = key.read(&store).await.unwrap().unwrap();
            key.transition(&store, Transition::Start(worker.id(), 0)).await.unwrap();
            iam.update_group_if_revision(
                group,
                |revision| Some(revision) == original,
                GroupChange::ModifyMembers {
                    add: vec![user.to_owned()],
                    remove: Vec::new(),
                },
            )
            .await
            .unwrap();
            let (after, version) = iam.get_group_description_with_revision(group).await.unwrap();
            assert_ne!(version, original);
            assert_eq!(after.members, [user]);
            // Cut between the durable membership change and Finish. Even an earlier
            // observation must recover the locked revision, not its stale pending view.
            drop(worker);
            let recovered = stale.observe(&store).await.unwrap();
            assert_eq!(recovered.results, [Outcome::Unconfirmed, Outcome::Unavailable]);
            let stored = key.read(&store).await.unwrap().unwrap();
            assert_eq!(stored.render().unwrap(), recovered.render().unwrap());
            assert_eq!(stored.render().unwrap()["error"]["code"], 2);
            assert!(!stored.results(2, None)[0]["retryable"].as_bool().unwrap());
            assert!(
                key.transition(&store, Transition::Start(receipt.worker, 0))
                    .await
                    .unwrap()
                    .done()
            );
            assert_eq!(iam.get_group_description_with_revision(group).await.unwrap().1, version);
            let other_key = Key::new(&store, [8; 32], key.id);
            assert!(other_key.read(&store).await.unwrap().is_none());
        });
    }
}
