// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{TERMINAL_RETENTION, list_operation_ids, write_bounded_operation_record};
use rustfs_s3_types::s3_error;

// A receipt contains at most 10,000 immutable part proofs. It never contains
// payloads, credentials, client encryption keys, or the staging encryption key.
const MAX_RECORD: usize = 8 * 1024 * 1024;
const LIFETIME: Duration = Duration::hours(24);

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    pub deployment: Uuid,
    pub owner: [u8; 32],
    pub id: Uuid,
}

fn prefix(deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/object-upload/{deployment}/{}/", faster_hex::hex_string(owner))
}

fn active_root(deployment: Uuid) -> String {
    format!("admin-v5/operations/object-upload-active/{deployment}/")
}

impl Key {
    pub async fn new(req: &AdminRequest, store: &ECStore, id: Uuid) -> S3Result<Self> {
        if store.id.is_nil() {
            return Err(unavailable());
        }
        Ok(Self {
            deployment: store.id,
            owner: owner(req).await?,
            id,
        })
    }

    pub async fn reauthorize(self, req: &mut AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        let current = authenticate_settings_request(req).await?;
        if !Arc::ptr_eq(&current, store) || Self::new(req, store, self.id).await? != self {
            return Err(s3_error!(AccessDenied));
        }
        Ok(())
    }

    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.owner), self.id)
    }

    pub fn active_path(self) -> String {
        format!("{}{}/{}", active_root(self.deployment), faster_hex::hex_string(&self.owner), self.id)
    }

    pub fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub fn part_lock(self, number: u32) -> String {
        format!("{}:part:{number}", self.path())
    }

    pub async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Session, String)>> {
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECORD,
        )
        .await
        {
            Ok(entry) => entry,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let row: Session = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        row.validate(self)?;
        Ok(Some((row, info.etag.filter(|value| !value.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum State {
    Reserved,
    Prepared,
    Installing,
    Open,
    Finalizing,
    Reconciling,
    Completed,
    Aborting,
    CleanupPending,
    Aborted,
}

impl State {
    fn cancelling(self) -> bool {
        matches!(self, Self::Aborting | Self::CleanupPending | Self::Aborted)
    }

    fn terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Aborted)
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Part {
    pub number: u32,
    pub size: u64,
    pub sha256: String,
    pub stage: Uuid,
    pub native_etag: Option<String>,
}

impl Part {
    pub fn render(&self) -> Value {
        json!({
            "partNumber":self.number, "sizeBytes":self.size.to_string(),
            "sha256":self.sha256, "etag":format!("\"part-{}\"", self.stage)
        })
    }

    fn valid(&self, plan: &Plan) -> bool {
        !self.stage.is_nil()
            && protocol::valid_digest(&self.sha256)
            && plan.bytes(self.number).ok() == Some(self.size)
            && self
                .native_etag
                .as_ref()
                .is_none_or(|value| !value.is_empty() && value.len() <= 256)
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Pending {
    pub part: Part,
    pub native_started: bool,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Publication {
    pub request: Complete,
    pub id: Uuid,
    pub parts_revision: Uuid,
    pub manifest_digest: String,
    pub result: Option<Value>,
    pub staging_released: bool,
    pub effects: super::settlement::Effects,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Installation {
    pub upload_id: String,
    pub pool: usize,
    pub set: usize,
    pub write_quorum: usize,
    pub data_dir: Uuid,
    pub version_id: Option<Uuid>,
    pub source_digest: [u8; 32],
    pub disks: Vec<Uuid>,
    pub eligible: Vec<bool>,
    pub installed: Vec<bool>,
}

impl Installation {
    fn valid(&self) -> bool {
        !self.upload_id.is_empty()
            && self.upload_id.len() <= 1024
            && !self.data_dir.is_nil()
            && self.write_quorum > 0
            && self.write_quorum <= self.disks.len()
            && self.disks.iter().all(|id| !id.is_nil())
            && self.disks.iter().collect::<std::collections::HashSet<_>>().len() == self.disks.len()
            && self.disks.len() == self.eligible.len()
            && self.disks.len() == self.installed.len()
            && self
                .installed
                .iter()
                .zip(&self.eligible)
                .all(|(installed, eligible)| !installed || *eligible)
            && self.installed.iter().filter(|slot| **slot).count() >= self.write_quorum
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Session {
    pub version: u8,
    pub key: Key,
    pub plan: Plan,
    pub incarnation: Uuid,
    pub revision: Uuid,
    pub state: State,
    pub created: OffsetDateTime,
    pub updated: OffsetDateTime,
    pub allocation: Uuid,
    // Captured before issuing the first slot CAS. It contains the same
    // sealed key material as the native metadata, never a plaintext key.
    pub prepared: Option<(String, [u8; 32])>,
    pub installation: Option<Installation>,
    pub parts_revision: Uuid,
    pub parts: BTreeMap<u32, Part>,
    pub pending: BTreeMap<u32, Pending>,
    pub publication: Option<Publication>,
    pub cancellation: Option<Cancel>,
    pub rejected: Option<Complete>,
    pub cleanup_cursor: u64,
    pub retired: bool,
}

impl Session {
    pub fn new(key: Key, plan: Plan, incarnation: Uuid) -> Self {
        let created = OffsetDateTime::now_utc();
        Self {
            version: 1,
            key,
            plan,
            incarnation,
            revision: Uuid::new_v4(),
            state: State::Reserved,
            created,
            updated: created,
            allocation: Uuid::new_v4(),
            prepared: None,
            installation: None,
            parts_revision: Uuid::new_v4(),
            parts: BTreeMap::new(),
            pending: BTreeMap::new(),
            publication: None,
            cancellation: None,
            rejected: None,
            cleanup_cursor: 0,
            retired: false,
        }
    }

    pub fn manifest_digest(&self) -> S3Result<String> {
        let data = serde_json::to_vec(&(
            self.key,
            self.revision,
            self.incarnation,
            &self.plan,
            self.allocation,
            &self.installation,
            self.parts_revision,
            &self.parts,
        ))
        .map_err(|_| unavailable())?;
        Ok(faster_hex::hex_string(&Sha256::digest(data)))
    }

    pub fn validate(&self, key: Key) -> S3Result<()> {
        let original = Create {
            request_id: key.id.to_string(),
            bucket_etag: self.plan.bucket_etag.clone(),
            file: self.plan.file.clone(),
        };
        let plan = Plan::new(self.plan.bucket.clone(), original).map_err(|_| unavailable())?;
        if self.version != 1
            || self.key != key
            || plan != self.plan
            || self.incarnation.is_nil()
            || self.revision.is_nil()
            || self.parts_revision.is_nil()
            || self.allocation.is_nil()
            || self.prepared.is_some() != (self.plan.multipart() && matches!(self.state, State::Prepared | State::Installing))
            || self.prepared.as_ref().is_some_and(|(raw, digest)| {
                raw.is_empty() || raw.len() > 1024 * 1024 || <[u8; 32]>::from(Sha256::digest(raw.as_bytes())) != *digest
            })
            || (self.installation.is_some()
                != (self.plan.multipart() && !matches!(self.state, State::Reserved | State::Prepared | State::Installing)))
            || self.installation.as_ref().is_some_and(|proof| !proof.valid())
            || (self.state == State::Installing && !self.plan.multipart())
            || self
                .parts
                .iter()
                .any(|(n, p)| *n != p.number || !p.valid(&self.plan) || self.plan.multipart() != p.native_etag.is_some())
            || self.pending.iter().any(|(number, p)| {
                *number != p.part.number
                    || (p.native_started && !self.plan.multipart())
                    || !p.part.valid(&self.plan)
                    || p.part.native_etag.is_some()
                    || self.parts.contains_key(number)
            })
            || self.cancellation.is_some() != self.state.cancelling()
            || self.rejected.as_ref().is_some_and(|rejected| {
                rejected.validate().is_err() || rejected.etag != self.etag() || self.publication.is_some()
            })
            || self
                .cancellation
                .as_ref()
                .is_some_and(|cancel| cancel.validate().is_err() || cancel.etag != self.etag())
            || self.publication.is_some() != matches!(self.state, State::Finalizing | State::Reconciling | State::Completed)
        {
            return Err(unavailable());
        }
        if let Some(proof) = &self.publication
            && (proof.id.is_nil()
                || proof.request.validate().is_err()
                || proof.request.etag != self.etag()
                || proof.parts_revision != self.parts_revision
                || proof.manifest_digest != self.manifest_digest()?
                || proof.result.is_some() != (self.state == State::Completed)
                || (self.state != State::Completed && proof.effects != Default::default())
                || (proof.staging_released && (self.state != State::Completed || !proof.effects.done()))
                || !self.pending.is_empty()
                || self.parts.len() != self.plan.part_count as usize)
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub fn expiration_due(&self) -> bool {
        matches!(self.state, State::Open | State::Reserved | State::Prepared | State::Installing) && self.expired()
    }

    pub fn needs_active_marker(&self) -> bool {
        match self.state {
            State::Aborted => false,
            State::Completed => self.settlement_pending(),
            State::Reserved | State::Prepared | State::Installing | State::Open => {
                !self.retired || !self.parts.is_empty() || !self.pending.is_empty()
            }
            State::Finalizing | State::Reconciling | State::Aborting | State::CleanupPending => true,
        }
    }

    pub fn settlement_pending(&self) -> bool {
        (self.expiration_due() && (!self.retired || !self.parts.is_empty() || !self.pending.is_empty()))
            || self.state == State::CleanupPending
            || self.state == State::Reconciling
            || (self.state == State::Completed
                && self
                    .publication
                    .as_ref()
                    .is_some_and(|proof| !proof.staging_released || !proof.effects.done()))
    }

    pub fn terminal_receipt_expired(&self, now: OffsetDateTime) -> bool {
        !self.needs_active_marker()
            && !self.settlement_pending()
            && (self.state.terminal() || self.retired)
            && now - self.updated >= TERMINAL_RETENTION
    }

    pub fn active(&self) -> S3Result<()> {
        if self.state != State::Open || self.expired() || self.rejected.is_some() {
            return Err(conflict());
        }
        Ok(())
    }

    pub fn expired(&self) -> bool {
        self.retired || OffsetDateTime::now_utc() - self.created >= LIFETIME
    }

    pub fn etag(&self) -> String {
        format!("\"upload-{}\"", self.revision)
    }

    pub fn name(&self) -> String {
        format!("objectUploads/{}", self.key.id)
    }

    pub fn render(&self) -> S3Result<Value> {
        let received = self.parts.values().map(|p| p.size).sum::<u64>();
        let mut value = json!({
            "name":self.name(), "bucket":self.plan.bucket, "object":self.plan.file.object,
            "sizeBytes":self.plan.size.to_string(), "state":self.state, "receivedBytes":received.to_string(),
            "partSizeBytes":self.plan.part_size.to_string(), "partCount":self.plan.part_count,
            "expireTime":self.created.checked_add(LIFETIME).ok_or_else(unavailable)?.format(&Rfc3339).map_err(|_| unavailable())?,
            "etag":self.etag(),
        });
        if self.expiration_due() {
            value["state"] = json!("EXPIRED");
        } else if self.state == State::Open && self.rejected.is_some() {
            value["state"] = json!("FAILED");
        }
        if !self.expiration_due()
            && matches!(
                self.state,
                State::Installing | State::Finalizing | State::Reconciling | State::Aborting | State::CleanupPending
            )
        {
            value["retryAfterSeconds"] = json!(5);
        }
        Ok(value)
    }

    pub async fn page(&self, req: &AdminRequest, query: Get) -> S3Result<Value> {
        let revision = format!("parts_{}", self.parts_revision);
        if query.parts_revision.as_ref().is_some_and(|v| v != &revision) {
            return Err(conflict());
        }
        let size = page_size(query.page_size.as_deref())?;
        let scope = PageScope::for_media(req, &self.key.owner, self.key.id, "GetObjectUpload")?;
        let start = match scope.decode::<(Uuid, Uuid, u32)>(query.page_token.as_deref())? {
            Some((session, parts, last)) if session == self.revision && parts == self.parts_revision => last,
            Some(_) => return Err(conflict()),
            None => 0,
        };
        let mut parts = self
            .parts
            .range((std::ops::Bound::Excluded(start), std::ops::Bound::Unbounded));
        let page: Vec<_> = parts.by_ref().take(size).map(|(_, p)| p).collect();
        let mut value = self.render()?;
        if let Some(last) = page.last()
            && parts.next().is_some()
        {
            value["nextPageToken"] = json!(scope.encode(&(self.revision, self.parts_revision, last.number))?);
        }
        value["parts"] = Value::Array(page.into_iter().map(Part::render).collect());
        value["partsRevision"] = Value::String(revision);
        if let Some(result) = self.publication.as_ref().and_then(|proof| proof.result.as_ref()) {
            value["result"] = self.project_result(req, result).await?;
        }
        if req
            .headers()
            .get("x-rustfs-admin-features")
            .is_some_and(|v| v == "RECOVERY_DETAILS,UPLOAD_RECOVERY_REASON")
        {
            let reason = match self.state {
                State::Installing if !self.expiration_due() => Some("MANUAL_REVIEW_INSTALLATION_UNCONFIRMED"),
                State::Open if !self.expiration_due() && self.pending.values().any(|p| p.native_started) => {
                    Some("PART_UNCONFIRMED")
                }
                State::Reconciling => Some("MANUAL_REVIEW_PUBLICATION_UNCONFIRMED"),
                State::CleanupPending => Some("CLEANUP_PENDING"),
                _ => None,
            };
            if let Some(reason) = reason {
                value["recoveryReason"] = json!(reason);
            }
        }
        Ok(value)
    }

    pub fn cancel_condition(&self) -> S3Result<Value> {
        if self.state != State::Open {
            return Err(conflict());
        }
        Ok(json!({"name": self.name(), "etag": self.etag()}))
    }

    pub fn cancel_result(&self, request_id: Option<&str>) -> S3Result<Value> {
        let cancel = self.cancellation.as_ref().ok_or_else(|| s3_error!(NoSuchUpload))?;
        if request_id != Some(cancel.request_id.as_str()) || !self.state.cancelling() {
            return Err(s3_error!(NoSuchUpload));
        }
        let mut value = json!({"name":self.name(), "state":self.state});
        if self.state != State::Aborted {
            value["retryAfterSeconds"] = json!(5);
        }
        Ok(value)
    }

    fn operation(&self) -> S3Result<Value> {
        let status = match self.state {
            _ if self.expiration_due() || (self.state == State::Open && self.rejected.is_some()) => "FAILED",
            State::Reserved | State::Prepared => "PENDING",
            State::Aborting | State::CleanupPending => "STOPPING",
            State::Aborted => "CANCELLED",
            State::Completed => "SUCCEEDED",
            State::Installing | State::Reconciling => "UNKNOWN",
            _ => "RUNNING",
        };
        let mut value = json!({
            "name":format!("operations/object-upload-{}", self.key.id), "done":self.state.terminal() || status == "FAILED",
            "metadata":{
                "target":self.name(), "state":status, "resultsAvailable":false, "cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_| unavailable())?,
                "updateTime":self.updated.format(&Rfc3339).map_err(|_| unavailable())?,
            }
        });
        if let Some(cancel) = &self.cancellation {
            value["metadata"]["cancelRequestId"] = json!(cancel.request_id);
        }
        if let Some(proof) = &self.publication {
            value["metadata"]["completeRequestId"] = json!(proof.request.request_id);
        }
        if self.expiration_due() {
            value["error"] = json!({"code":4,"message":"Upload expired.","details":[]});
        } else if status == "FAILED" {
            value["error"] = json!({"code":9,"message":"Upload precondition failed.","details":[]});
        } else if self.state == State::Aborted {
            value["error"] = json!({"code":1, "message":"Upload cancelled.", "details":[]});
        } else if self.state == State::Completed {
            value["response"] = json!({"@type":"type.googleapis.com/rustfs.admin.ObjectUpload", "name":self.name()});
        }
        Ok(value)
    }
}

/// The distributed claim covers admission through the native call. Each
/// durable transition also uses the previous exact storage ETag as a fence.
pub(super) struct Claim {
    pub store: Arc<ECStore>,
    pub guard: WriteCommitGuard,
    pub row: Option<Session>,
    revision: Option<String>,
    has_active_marker: bool,
}

impl Claim {
    pub async fn acquire(store: Arc<ECStore>, guard: WriteCommitGuard, key: Key) -> S3Result<Self> {
        let (row, revision) = match key.read(&store).await? {
            Some((row, tag)) => (Some(row), Some(tag)),
            None => (None, None),
        };
        let has_active_marker = row.as_ref().is_some_and(Session::needs_active_marker);
        Ok(Self {
            store,
            guard,
            row,
            revision,
            has_active_marker,
        })
    }

    pub fn session(&self) -> S3Result<&Session> {
        self.row.as_ref().ok_or_else(|| s3_error!(NoSuchUpload))
    }

    pub fn session_mut(&mut self) -> S3Result<&mut Session> {
        self.row.as_mut().ok_or_else(|| s3_error!(NoSuchUpload))
    }

    pub fn held(&self) -> S3Result<()> {
        if self.guard.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(())
    }

    /// Retain the original session lease even when the native PUT commit
    /// outlives its waiter. Exactly one FINALIZING revision may arm rename.
    pub fn arm_put(&self, envelope: &mut RequestEnvelope) -> S3Result<()> {
        let row = self.session()?;
        let key = row.key;
        let id = row.publication.as_ref().ok_or_else(unavailable)?.id;
        if row.plan.multipart() || row.state != State::Finalizing {
            return Err(unavailable());
        }
        let etag = self.revision.clone().ok_or_else(unavailable)?;
        let store = self.store.clone();
        let guard = self.guard.clone();
        envelope.admin_upload_commit = Some(Arc::new(move || {
            let (store, guard, etag) = (store.clone(), guard.clone(), etag.clone());
            Box::pin(async move {
                let Ok(mut claim) = Self::acquire(store, guard, key).await else { return false };
                if claim.revision.as_ref() != Some(&etag) {
                    return false;
                }
                let Ok(row) = claim.session_mut() else { return false };
                if row.state != State::Finalizing || row.plan.multipart() || row.publication.as_ref().is_none_or(|p| p.id != id) {
                    return false;
                }
                row.state = State::Reconciling;
                claim.save().await.is_ok()
            })
        }));
        Ok(())
    }

    pub async fn remove_active_marker(&mut self) {
        if let Ok(row) = self.session() {
            let _ = com::delete_config(self.store.clone(), &row.key.active_path()).await;
            self.has_active_marker = false;
        }
    }

    pub async fn save(&mut self) -> S3Result<()> {
        self.held()?;
        self.session_mut()?.updated = OffsetDateTime::now_utc();
        let (needs_marker, active_path) = {
            let row = self.session()?;
            row.validate(row.key)?;
            if self.store.id != row.key.deployment {
                return Err(unavailable());
            }
            (row.needs_active_marker(), row.key.active_path())
        };
        if needs_marker && !self.has_active_marker {
            let marker_opts = StorageObjectOptions {
                max_parity: true,
                write_completion: crate::storage::storage_api::ecstore_object::WriteCompletion::TailDrained,
                ..Default::default()
            };
            com::save_config_with_opts_quiet(self.store.clone(), &active_path, vec![0], &marker_opts)
                .await
                .map_err(|_| unavailable())?;
            self.has_active_marker = true;
        }
        let row = self.session()?;
        let conditions = HTTPPreconditions {
            if_none_match: self.revision.is_none().then(|| "*".to_owned()),
            if_match: self.revision.clone(),
            ..Default::default()
        };
        write_bounded_operation_record(self.store.clone(), &row.key.path(), row, conditions, MAX_RECORD)
            .await
            .map_err(|_| unavailable())?;
        let (observed, etag) = row.key.read(&self.store).await?.ok_or_else(unavailable)?;
        if observed != *row {
            return Err(unavailable());
        }
        self.held()?;
        self.revision = Some(etag);
        if !needs_marker {
            self.remove_active_marker().await;
        }
        Ok(())
    }
}

fn active_sweep_key(deployment: Uuid, name: &str) -> Option<Key> {
    let root = active_root(deployment);
    let (raw, id) = name.strip_prefix(&root)?.split_once('/')?;
    if !protocol::valid_digest(raw) {
        return None;
    }
    let mut owner = [0; 32];
    faster_hex::hex_decode(raw.as_bytes(), &mut owner).ok()?;
    let key = Key {
        deployment,
        owner,
        id: canonical_id(id)?,
    };
    (key.active_path() == name).then_some(key)
}

fn receipt_sweep_key(deployment: Uuid, name: &str) -> Option<Key> {
    let root = format!("admin-v5/operations/object-upload/{deployment}/");
    let (raw, file) = name.strip_prefix(&root)?.split_once('/')?;
    if !protocol::valid_digest(raw) {
        return None;
    }
    let mut owner = [0; 32];
    faster_hex::hex_decode(raw.as_bytes(), &mut owner).ok()?;
    let key = Key {
        deployment,
        owner,
        id: canonical_id(file.strip_suffix(".json")?)?,
    };
    (key.path() == name).then_some(key)
}

/// A service maintenance pass has no user credentials. It can only verify a
/// previous publication and reclaim private staged data. It must never call
/// CreateMultipart, Put, CompleteMultipart or Abort on the user's behalf.
pub(in crate::admin::handlers) async fn sweep(
    store: Arc<ECStore>,
    cursor: Option<String>,
) -> Result<Option<String>, StorageError> {
    use crate::storage::storage_api::{RUSTFS_META_BUCKET, contract::list::ListOperations as _};
    let root = active_root(store.id);
    let page = store
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, &root, cursor.clone(), None, 16, false, None, false)
        .await?;
    for object in page.objects {
        let Some(key) = active_sweep_key(store.id, &object.name) else { continue };
        match key.read(&store).await {
            Ok(Some((session, _))) => {
                if !session.settlement_pending() && session.needs_active_marker() {
                    continue;
                }
                let current = store.clone();
                let _ = with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
                    let mut claim = Claim::acquire(current, guard, key).await?;
                    claim.settle().await
                })
                .await;
            }
            Ok(None) => {
                let current = store.clone();
                let _ = with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
                    let claim = Claim::acquire(current, guard, key).await?;
                    if claim.row.is_none() {
                        let _ = com::delete_config(claim.store.clone(), &key.active_path()).await;
                    }
                    Ok::<_, S3Error>(())
                })
                .await;
            }
            Err(_) => continue,
        }
    }
    if page.is_truncated {
        return page
            .next_continuation_token
            .filter(|next| !next.is_empty() && cursor.as_ref() != Some(next))
            .map(Some)
            .ok_or(StorageError::CorruptedFormat);
    }
    Ok(None)
}

/// Bounded TTL garbage collection for terminal/retired object-upload receipts
/// once they have settled and passed `TERMINAL_RETENTION`.
pub(in crate::admin::handlers) async fn sweep_terminal_receipts(
    store: Arc<ECStore>,
    cursor: Option<String>,
    now: OffsetDateTime,
) -> Result<Option<String>, StorageError> {
    use crate::storage::storage_api::{RUSTFS_META_BUCKET, contract::list::ListOperations as _};
    let root = format!("admin-v5/operations/object-upload/{}/", store.id);
    let page = store
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, &root, cursor.clone(), None, 64, false, None, false)
        .await?;
    for object in page.objects {
        let Some(key) = receipt_sweep_key(store.id, &object.name) else {
            continue;
        };
        if object.mod_time.is_some_and(|modified| now - modified < TERMINAL_RETENTION) {
            continue;
        }
        let Ok(Some((session, _))) = key.read(&store).await else {
            continue;
        };
        if !session.terminal_receipt_expired(now) {
            continue;
        }
        let current = store.clone();
        let _ = with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
            let claim = Claim::acquire(current, guard, key).await?;
            if claim.row.as_ref().is_some_and(|row| row.terminal_receipt_expired(now)) {
                let _ = com::delete_config(claim.store.clone(), &key.path()).await;
                let _ = com::delete_config(claim.store.clone(), &key.active_path()).await;
            }
            Ok::<_, S3Error>(())
        })
        .await;
    }
    if page.is_truncated {
        return page
            .next_continuation_token
            .filter(|next| !next.is_empty() && cursor.as_ref() != Some(next))
            .map(Some)
            .ok_or(StorageError::CorruptedFormat);
    }
    Ok(None)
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

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let key = Key::new(req, store, id).await?;
    let Some((row, _)) = key.read(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|at| row.created > at)
        || (row.state.terminal() && OffsetDateTime::now_utc() - row.updated >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    let access = match row.authorize_write(req, store).await {
        Err(error) if error.code() == &S3ErrorCode::AccessDenied && (row.state == State::Open || row.cancellation.is_some()) => {
            row.authorize_abort(req, store).await.map(|_| ())
        }
        result => result,
    };
    match access {
        Ok(()) => row.operation().map(Some),
        Err(error) if error.code() == &S3ErrorCode::PreconditionFailed => Ok(None),
        Err(error) => Err(error),
    }
}
