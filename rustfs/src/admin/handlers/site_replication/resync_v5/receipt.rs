// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
    ecstore_object::WriteCompletion,
};
use rustfs_s3_types::s3_error;

// A receipt holds at most the first public page, never the internal manifest,
// target addresses or backend errors. Re-issue the cursor for this listener.
const MAX_BYTES: usize = 128 * 1024;

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    owner: [u8; 32],
    id: Option<Uuid>,
    cancel: bool,
}

impl Key {
    pub(super) fn new(deployment: Uuid, owner: [u8; 32], id: Option<Uuid>, command: &Command) -> Self {
        Self {
            deployment,
            owner,
            id,
            cancel: matches!(command, Command::Cancel { .. }),
        }
    }
    fn path(self) -> String {
        let method = if self.cancel {
            "cancel-site-resync"
        } else {
            "create-site-resync"
        };
        format!(
            "admin-v5/requests/{method}/{}/{}/{}.json",
            self.deployment,
            faster_hex::hex_string(&self.owner),
            self.id.unwrap_or_default()
        )
    }
    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }
    pub(super) async fn authorize(self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        if self.deployment != store.id || authorize(req, store).await? != self.owner {
            return Err(s3_error!(AccessDenied));
        }
        Ok(())
    }
    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<Record>> {
        Ok(self.load(store).await?.map(|(record, _)| record))
    }
    async fn load(self, store: &Arc<ECStore>) -> S3Result<Option<(Record, String)>> {
        if self.id.is_none() {
            return Ok(None);
        }
        if self.deployment.is_nil() || self.deployment != store.id {
            return Err(unavailable());
        }
        let (raw, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_BYTES,
        )
        .await
        {
            Ok(value) => value,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let record: Record = serde_json::from_slice(&raw).map_err(|_| unavailable())?;
        if record.version != 1 || record.key != self || resource_id(&record.peer).is_err() || resource_id(&record.run).is_err() {
            return Err(unavailable());
        }
        Ok(Some((record, info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct View {
    manifest: String,
    body: Value,
    next: Option<usize>,
}

impl View {
    fn new(key: Key, peer: &str, status: &mut SRResyncOpStatus) -> S3Result<Self> {
        let (manifest, body, next) = first_page(key.deployment, peer, status)?;
        Ok(Self { manifest, body, next })
    }
    fn render(&self, req: &AdminRequest) -> S3Result<Value> {
        let mut result = self.body.clone();
        if let Some(offset) = self.next {
            result["nextPageToken"] = Value::String(PageScope::new(req, "GetSiteResync", &self.manifest)?.encode(&offset)?);
        }
        Ok(result)
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    version: u8,
    key: Key,
    request: [u8; 32],
    peer: String,
    run: String,
    generation: u64,
    initial: [u8; 32],
    result: Option<View>,
}

impl Record {
    pub(super) fn new(key: Key, request: [u8; 32], plan: &Plan) -> S3Result<Self> {
        Ok(Self {
            version: 1,
            key,
            request,
            peer: plan.peer.clone(),
            run: plan.status.resync_id.clone(),
            generation: plan.status.generation,
            initial: digest(&plan.status)?,
            result: None,
        })
    }

    async fn save(&self, store: &Arc<ECStore>, tag: Option<String>) -> S3Result<()> {
        let bytes = serde_json::to_vec(self).map_err(|_| unavailable())?;
        if bytes.len() > MAX_BYTES {
            return Err(unavailable());
        }
        let options = StorageObjectOptions {
            max_parity: true,
            write_completion: WriteCompletion::TailDrained,
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: tag.is_none().then(|| "*".to_owned()),
                if_match: tag,
                ..Default::default()
            }),
            ..Default::default()
        };
        com::save_config_with_opts_quiet(store.clone(), &self.key.path(), bytes, &options)
            .await
            .map_err(|_| unavailable())
    }

    pub(super) async fn admit(&self, store: &Arc<ECStore>) -> S3Result<Option<String>> {
        if self.key.id.is_none() {
            return Ok(None);
        }
        self.save(store, None).await?;
        let (actual, tag) = self.key.load(store).await?.ok_or_else(unavailable)?;
        if actual != *self {
            return Err(unavailable());
        }
        Ok(Some(tag))
    }

    pub(super) async fn complete(
        mut self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        admission: Option<String>,
        status: &mut SRResyncOpStatus,
    ) -> S3Result<Value> {
        if self.run != status.resync_id || self.generation != status.generation {
            return Err(unavailable());
        }
        let view = View::new(self.key, &self.peer, status)?;
        let result = view.render(req)?;
        if let Some(tag) = admission {
            self.result = Some(view);
            if self.save(store, Some(tag)).await.is_err() && self.key.read(store).await?.as_ref() != Some(&self) {
                return Err(unavailable());
            }
        }
        Ok(result)
    }

    pub(super) async fn replay(&self, req: &AdminRequest, store: &Arc<ECStore>, request: [u8; 32]) -> S3Result<Value> {
        if self.request != request {
            return Err(request_id_reused());
        }
        if let Some(view) = &self.result {
            return view.render(req);
        }
        // An interrupted admission is not permission to start another run.
        // For creates, only the unique reserved run can prove publication.
        // Cancels refer to an existing run, so require the exact committed
        // cancel transition rather than inferring success from a later event.
        let state = load_site_replication_state().await?;
        let recorded = state.resync_status.get(&self.peer).ok_or_else(unavailable)?;
        if self.key.deployment != store.id
            || recorded.resync_id != self.run
            || recorded.generation != self.generation
            || (self.key.cancel && digest(recorded)? != self.initial)
        {
            return Err(unavailable());
        }
        let (peer, mut status) = read_site_resync_status(&self.run).await?;
        if peer != self.peer || status.generation != self.generation {
            return Err(unavailable());
        }
        View::new(self.key, &peer, &mut status)?.render(req)
    }
}
