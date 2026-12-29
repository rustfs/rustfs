// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{TERMINAL_RETENTION, list_operation_ids};
use crate::admin::handlers::pagination_v5::{PageScope, invalid_page_token};
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
    ecstore_object::WriteCompletion, with_config_object_write_lock,
};
use parking_lot::Mutex;
use rustfs_s3_types::s3_error;
use serde::de::DeserializeOwned;
use std::collections::HashMap;
use std::sync::LazyLock;
use time::{Duration, format_description::well_known::Rfc3339};
use tokio_util::sync::CancellationToken;

// A local concurrency cap and cancellation hint. Only the original
// single-node protocol uses process-local worker absence as a verdict.
static ACTIVE: LazyLock<Mutex<HashMap<Uuid, CancellationToken>>> = LazyLock::new(Mutex::default);
const MAX_PAGE_BYTES: usize = 512 * 1024;
const MAX_RECEIPT_BYTES: usize = 2 * 1024 * 1024;

pub(super) struct Worker(Uuid, CancellationToken);

impl Worker {
    pub(super) fn reserve() -> S3Result<Self> {
        let mut live = ACTIVE.lock();
        let id = Uuid::new_v4();
        if live.len() >= 4 || live.contains_key(&id) {
            return Err(unavailable());
        }
        let cancel = CancellationToken::new();
        live.insert(id, cancel.clone());
        Ok(Self(id, cancel))
    }
    pub(super) fn id(&self) -> Uuid {
        self.0
    }
    pub(super) fn cancellation(&self) -> CancellationToken {
        self.1.clone()
    }
    pub(super) fn cancelled(&self) -> bool {
        self.1.is_cancelled()
    }
}
impl Drop for Worker {
    fn drop(&mut self) {
        ACTIVE.lock().remove(&self.0);
    }
}

#[derive(Clone, Copy, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    caller: [u8; 32],
    id: Uuid,
}

fn prefix(store: &ECStore, caller: &[u8; 32]) -> String {
    format!("admin-v5/operations/object-deletion/{}/{}/", store.id, faster_hex::hex_string(caller))
}

async fn read<T: DeserializeOwned>(store: &Arc<ECStore>, path: &str, limit: usize) -> S3Result<Option<(T, String)>> {
    match com::read_config_limited_preserve_empty_with_metadata_opts(store.clone(), path, &StorageObjectOptions::default(), limit)
        .await
    {
        Ok((bytes, info)) => Ok(Some((
            serde_json::from_slice(&bytes).map_err(|_| unavailable())?,
            info.etag.filter(|s| !s.is_empty()).ok_or_else(unavailable)?,
        ))),
        Err(StorageError::ConfigNotFound) => Ok(None),
        Err(_) => Err(unavailable()),
    }
}

async fn write(store: &Arc<ECStore>, path: &str, value: &impl Serialize, limit: usize, etag: Option<String>) -> S3Result<bool> {
    let bytes = serde_json::to_vec(value).map_err(|_| unavailable())?;
    if bytes.len() > limit {
        return Err(unavailable());
    }
    let options = StorageObjectOptions {
        max_parity: true,
        write_completion: WriteCompletion::TailDrained,
        http_preconditions: Some(HTTPPreconditions {
            if_none_match: etag.is_none().then(|| "*".to_owned()),
            if_match: etag,
            ..Default::default()
        }),
        ..Default::default()
    };
    match com::save_config_with_opts_quiet(store.clone(), path, bytes, &options).await {
        Ok(()) => Ok(true),
        Err(StorageError::PreconditionFailed) => Ok(false),
        Err(_) => Err(unavailable()),
    }
}

impl Key {
    pub(super) fn id(&self) -> Uuid {
        self.id
    }
    pub(super) fn new(store: &ECStore, caller: [u8; 32], id: Uuid) -> Self {
        Self {
            deployment: store.id,
            caller,
            id,
        }
    }
    fn path(self, store: &ECStore) -> String {
        format!("{}{}.json", prefix(store, &self.caller), self.id)
    }
    pub(super) fn execution(self, store: &ECStore) -> String {
        format!("{}:execute", self.path(store))
    }
    fn page(self, number: usize, results: bool) -> String {
        let kind = if results { "results" } else { "plan" };
        format!(
            "admin-v5/object-deletion-pages/{}/{}/{}/{kind}/{number}.json",
            self.deployment,
            faster_hex::hex_string(&self.caller),
            self.id
        )
    }
    pub(super) async fn save_page(
        self,
        store: &Arc<ECStore>,
        number: usize,
        results: bool,
        value: &impl Serialize,
    ) -> S3Result<()> {
        if self.deployment != store.id {
            return Err(unavailable());
        }
        let path = self.page(number, results);
        if !write(store, &path, value, MAX_PAGE_BYTES, None).await? {
            // After a lost response only the original immutable page is valid.
            let (existing, _) = read::<Value>(store, &path, MAX_PAGE_BYTES).await?.ok_or_else(unavailable)?;
            if existing != serde_json::to_value(value).map_err(|_| unavailable())? {
                return Err(s3_error!(PreconditionFailed));
            }
        }
        Ok(())
    }
    pub(super) async fn saved_outcomes(self, store: &Arc<ECStore>, number: usize) -> S3Result<Option<Vec<Outcome>>> {
        Ok(read(store, &self.page(number, true), MAX_PAGE_BYTES)
            .await?
            .map(|(rows, _)| rows))
    }
    pub(super) async fn load_page<T: DeserializeOwned>(
        self,
        store: &Arc<ECStore>,
        number: usize,
        results: bool,
    ) -> S3Result<Vec<T>> {
        let (items, _) = read::<Vec<T>>(store, &self.page(number, results), MAX_PAGE_BYTES)
            .await?
            .ok_or_else(unavailable)?;
        if items.is_empty() || items.len() > PAGE {
            return Err(unavailable());
        }
        Ok(items)
    }
    async fn load(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
        let Some((receipt, etag)) = read::<Receipt>(store, &self.path(store), MAX_RECEIPT_BYTES).await? else {
            return Ok(None);
        };
        if self.deployment != store.id
            || receipt.key != self
            || !matches!((receipt.version, &receipt.binding), (1, None) | (2, Some(_)))
            || (receipt.shared() && receipt.binding_etag.is_some())
            || receipt.incarnation.is_nil()
            || receipt.worker.is_nil()
            || receipt.completed() > receipt.total
            || receipt.finished.is_some() != receipt.state.terminal()
            || matches!(&receipt.grant, Grant::Listings(scopes) if scopes.is_empty())
        {
            return Err(unavailable());
        }
        if receipt
            .finished
            .is_some_and(|t| OffsetDateTime::now_utc() - t >= TERMINAL_RETENTION)
        {
            return Err(s3_error!(NoSuchKey));
        }
        Ok(Some((receipt, etag)))
    }
    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<Receipt>> {
        Ok(self.load(store).await?.map(|(r, _)| r))
    }
    async fn update(self, store: &Arc<ECStore>, change: Change) -> S3Result<Receipt> {
        let store = store.clone();
        with_config_object_write_lock(store.clone(), format!("{}:attempt", self.path(&store)), move |guard| async move {
            let (mut entry, revision) = self.load(&store).await?.ok_or_else(|| s3_error!(NoSuchKey))?;
            if entry.advance(change)?
                && (guard.is_lock_lost() || !write(&store, &self.path(&store), &entry, MAX_RECEIPT_BYTES, Some(revision)).await?)
            {
                return Err(unavailable());
            }
            Ok(entry)
        })
        .await
        .map_err(|_| unavailable())?
    }
}

#[derive(Clone, Copy, Serialize, Deserialize, Eq, PartialEq)]
pub(super) enum Outcome {
    Deleted,
    Changed,
    Denied,
    Unavailable,
    Cancelled,
}

impl Outcome {
    fn state(self) -> &'static str {
        match self {
            Self::Deleted => "SUCCEEDED",
            Self::Changed => "SKIPPED",
            Self::Denied | Self::Unavailable => "FAILED",
            Self::Cancelled => "CANCELLED",
        }
    }
    fn result(self, name: &str, index: usize, explicit: bool) -> Value {
        let mut row = json!({"name":format!("{name}/results/{index}"),"sequence":(index+1).to_string(),"state":self.state(),"retryable":false});
        if explicit {
            row["inputIndex"] = json!(index);
        }
        let (code, message) = match self {
            Self::Deleted => return row,
            Self::Changed => (10, "The selected generation changed or no longer exists."),
            Self::Denied => (7, "Deletion was not allowed."),
            Self::Cancelled => (1, "Deletion was cancelled before this item."),
            Self::Unavailable => (14, "Deletion could not be confirmed."),
        };
        row["error"] = json!({"code":code,"message":message,"details":[]});
        row
    }
}

#[derive(Clone, Copy, Serialize, Deserialize, Eq, PartialEq)]
enum State {
    Planning,
    Running,
    Complete,
    Cancelled,
    Interrupted,
}

impl State {
    fn terminal(self) -> bool {
        matches!(self, Self::Complete | Self::Cancelled | Self::Interrupted)
    }
}

enum Change {
    Start(usize),
    Page(usize, Vec<Outcome>),
    Finish,
    Cancel,
    Interrupt,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Binding {
    owner: [u8; 32],
    versioning: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::admin::handlers) struct Receipt {
    version: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    binding: Option<Binding>,
    pub(super) key: Key,
    pub(super) bucket: String,
    pub(super) incarnation: Uuid,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) binding_etag: Option<String>,
    digest: [u8; 32],
    grant: Grant,
    worker: Uuid,
    created: OffsetDateTime,
    updated: OffsetDateTime,
    finished: Option<OffsetDateTime>,
    state: State,
    cancelled: bool,
    total: usize,
    deleted: usize,
    failed: usize,
    skipped: usize,
}

impl Receipt {
    pub(super) fn new(key: Key, bucket: String, incarnation: Uuid, digest: [u8; 32], grant: Grant, worker: Uuid) -> Self {
        let now = OffsetDateTime::now_utc();
        Self {
            version: 1,
            binding: None,
            key,
            bucket,
            incarnation,
            binding_etag: None,
            digest,
            grant,
            worker,
            created: now,
            updated: now,
            finished: None,
            state: State::Planning,
            cancelled: false,
            total: 0,
            deleted: 0,
            failed: 0,
            skipped: 0,
        }
    }
    pub(super) async fn bind(&mut self, req: &AdminRequest, versioning: &[u8]) -> S3Result<()> {
        self.version = 2;
        self.binding = Some(Binding {
            owner: super::super::groups_v5::batch::owner(req).await?,
            versioning: Sha256::digest(versioning).into(),
        });
        Ok(())
    }
    pub(super) fn shared(&self) -> bool {
        self.binding.is_some()
    }
    pub(super) fn finished(&self) -> bool {
        self.state.terminal()
    }
    pub(super) fn cancelled(&self) -> bool {
        self.cancelled
    }
    pub(super) fn checkpoint(&self) -> Option<(usize, usize)> {
        (self.state == State::Running).then(|| (self.completed(), self.total))
    }
    pub(super) async fn check_binding(&self, req: &AdminRequest, versioning: Option<&[u8]>) -> S3Result<()> {
        if let Some(binding) = &self.binding {
            if let Grant::Force { prefix } = &self.grant {
                plan::authorize_force(req, &self.bucket, prefix).await?;
            }
            if super::super::groups_v5::batch::owner(req).await? != binding.owner {
                return Err(s3_error!(AccessDenied));
            }
            if versioning.is_some_and(|xml| <[u8; 32]>::from(Sha256::digest(xml)) != binding.versioning) {
                return Err(s3_error!(PreconditionFailed));
            }
        }
        Ok(())
    }
    pub(super) async fn admit(&self, store: &Arc<ECStore>) -> S3Result<bool> {
        write(store, &self.key.path(store), self, MAX_RECEIPT_BYTES, None).await
    }
    fn completed(&self) -> usize {
        self.deleted.saturating_add(self.failed).saturating_add(self.skipped)
    }
    fn advance(&mut self, change: Change) -> S3Result<bool> {
        if self.state.terminal() {
            return Ok(false);
        }
        match change {
            Change::Start(total) if self.state == State::Planning => {
                self.total = total;
                self.state = State::Running;
            }
            Change::Page(offset, outcomes)
                if self.state == State::Running
                    && self.completed() == offset
                    && outcomes.len() == PAGE.min(self.total.saturating_sub(offset))
                    && !outcomes.is_empty() =>
            {
                for outcome in outcomes {
                    match outcome {
                        Outcome::Deleted => self.deleted += 1,
                        Outcome::Changed | Outcome::Cancelled => self.skipped += 1,
                        Outcome::Denied | Outcome::Unavailable => self.failed += 1,
                    }
                }
            }
            Change::Cancel if self.cancelled => return Ok(false),
            Change::Cancel => self.cancelled = true,
            Change::Finish if self.completed() == self.total && self.state == State::Running => {
                self.state = if self.cancelled { State::Cancelled } else { State::Complete };
            }
            Change::Interrupt => self.state = State::Interrupted,
            _ => return Err(unavailable()),
        }
        self.updated = OffsetDateTime::now_utc();
        if self.state.terminal() {
            self.finished = Some(self.updated);
        }
        Ok(true)
    }

    pub(super) async fn start(&self, store: &Arc<ECStore>, total: usize) -> S3Result<()> {
        self.key.update(store, Change::Start(total)).await.map(|_| ())
    }
    pub(super) async fn publish(&self, store: &Arc<ECStore>, offset: usize, outcomes: Vec<Outcome>) -> S3Result<()> {
        self.key.save_page(store, offset / PAGE, true, &outcomes).await?;
        self.key.update(store, Change::Page(offset, outcomes)).await.map(|_| ())
    }
    pub(super) async fn finish(&self, store: &Arc<ECStore>, success: bool) -> S3Result<()> {
        self.key
            .update(store, if success { Change::Finish } else { Change::Interrupt })
            .await
            .map(|_| ())
    }
    pub(super) async fn replay(
        &self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        incarnation: Uuid,
        digest: [u8; 32],
    ) -> S3Result<AdminResponse> {
        if self.incarnation != incarnation || self.digest != digest {
            return Err(request_id_reused());
        }
        let latest = get(req, store, self.key.id).await?;
        owned_json_response(StatusCode::OK, &latest.render()?)
    }
    fn name(&self) -> String {
        format!("operations/{PREFIX}{}", self.key.id)
    }
    pub(in crate::admin::handlers) fn render(&self) -> S3Result<Value> {
        let state = match self.state {
            State::Planning => "PENDING",
            State::Running => "RUNNING",
            State::Complete if self.failed + self.skipped == 0 => "SUCCEEDED",
            State::Complete if self.deleted != 0 => "PARTIAL",
            State::Complete | State::Interrupted => "FAILED",
            State::Cancelled => "CANCELLED",
        };
        let mut op = json!({"name":self.name(),"done":self.state.terminal(),"metadata":{
            "target":format!("buckets/{}",self.bucket),"state":state,"resultsAvailable":self.completed()>0,
            "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?,
            "updateTime":self.updated.format(&Rfc3339).map_err(|_|unavailable())?,
            "cancelable":!self.state.terminal()&&!self.cancelled}});
        if matches!(state, "SUCCEEDED" | "PARTIAL") {
            op["response"] = json!({"@type":"type.googleapis.com/rustfs.admin.v5.DeletionResult","state":state,
                "deletedCount":self.deleted.to_string(),"failedCount":self.failed.to_string(),"skippedCount":self.skipped.to_string()});
        } else if self.state.terminal() {
            let (code, message) = if self.state == State::Cancelled {
                (1, "Deletion was cancelled. Completed deletions are not reversed.")
            } else if self.state == State::Interrupted {
                (14, "The worker stopped. Unconfirmed items will not be replayed.")
            } else {
                (10, "No item was deleted.")
            };
            op["error"] = json!({"code":code,"message":message,"details":[]});
        }
        Ok(op)
    }
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, id: Uuid) -> S3Result<Receipt> {
    let key = Key::new(store, caller_digest(req)?, id);
    let mut receipt = key.read(store).await?.ok_or_else(|| s3_error!(NoSuchKey))?;
    receipt.check_binding(req, None).await?;
    receipt.grant.authorize(req, &receipt.bucket).await?;
    let incarnation = match &receipt.binding_etag {
        Some(tag) => kv::Binding::observe(store, &receipt.bucket, tag).await?.incarnation(),
        None => snapshot(store, &receipt.bucket).await?.0,
    };
    if incarnation != receipt.incarnation {
        return Err(s3_error!(NoSuchKey));
    }
    if !receipt.shared() && !receipt.state.terminal() && !ACTIVE.lock().contains_key(&receipt.worker) {
        let _pin = store.try_pin_topology().ok_or_else(unavailable)?;
        if !single_node_deployment(store) {
            return Err(unavailable());
        }
        receipt = key.update(store, Change::Interrupt).await?;
    }
    Ok(receipt)
}

pub(in crate::admin::handlers) async fn cancel(req: &AdminRequest, store: &Arc<ECStore>, id: Uuid) -> S3Result<()> {
    let entry = get(req, store, id).await?;
    let current = entry.key.update(store, Change::Cancel).await?;
    if let Some(cancel) = ACTIVE.lock().get(&current.worker) {
        cancel.cancel();
    }
    Ok(())
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let entry = get(req, store, id).await?;
    if admitted_by.is_some_and(|t| entry.created > t) {
        return Ok(None);
    }
    entry.render().map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let path = prefix(&store, owner);
    list_operation_ids(store, path, after, continuation).await
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cursor {
    offset: usize,
    upper: usize,
    issued: OffsetDateTime,
}

pub(in crate::admin::handlers) async fn results(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    size: usize,
    state: Option<String>,
    token: Option<&str>,
) -> S3Result<AdminResponse> {
    let entry = get(req, store, id).await?;
    let scope = PageScope::new(req, "ListOperationResults", &(entry.key, entry.incarnation, &state))?;
    let now = OffsetDateTime::now_utc();
    let mut cursor = scope.decode::<Cursor>(token)?.unwrap_or(Cursor {
        offset: 0,
        upper: entry.completed(),
        issued: now,
    });
    if cursor.offset > cursor.upper || cursor.upper > entry.completed() || now - cursor.issued >= Duration::minutes(15) {
        return Err(invalid_page_token());
    }
    let mut rows = Vec::with_capacity(size);
    let start = cursor.offset;
    while cursor.offset < cursor.upper && rows.len() < size && cursor.offset - start < 1024 {
        let page = entry.key.load_page::<Outcome>(store, cursor.offset / PAGE, true).await?;
        let skip = cursor.offset % PAGE;
        if page.len() <= skip {
            return Err(unavailable());
        }
        for outcome in page.into_iter().skip(skip) {
            let index = cursor.offset;
            cursor.offset += 1;
            if state.as_deref().is_none_or(|s| s == outcome.state()) {
                rows.push(outcome.result(&entry.name(), index, matches!(entry.grant, Grant::Item(_))));
            }
            if rows.len() == size || cursor.offset == cursor.upper {
                break;
            }
        }
    }
    let mut response = json!({"results":rows});
    if cursor.offset < cursor.upper {
        response["nextPageToken"] = json!(scope.encode(&cursor)?);
    }
    owned_json_response(StatusCode::OK, &response)
}
