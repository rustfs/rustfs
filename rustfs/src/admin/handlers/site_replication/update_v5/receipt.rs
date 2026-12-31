// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{
    read_bounded_operation_record, record_write_preconditions, write_bounded_operation_record,
};
use rustfs_s3_types::s3_error;

const MAX_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    owner: [u8; 32],
    id: Option<Uuid>,
    pub(super) method: Method,
}

impl Key {
    pub(super) fn new(deployment: Uuid, owner: [u8; 32], id: Option<Uuid>, method: Method) -> Self {
        Self {
            deployment,
            owner,
            id,
            method,
        }
    }

    pub(super) async fn check_owner(self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        if self.deployment != store.id || self.method.owner(req, store).await? != self.owner {
            return Err(s3_error!(AccessDenied));
        }
        Ok(())
    }

    fn path(self) -> String {
        let name = match self.method {
            Method::Member => "update-replication-site",
            Method::Update => "update-site-replication",
            Method::Edit => "edit-site-replication-state",
        };
        format!(
            "admin-v5/requests/{name}/{}/{}/{}.json",
            self.deployment,
            faster_hex::hex_string(&self.owner),
            self.id.unwrap_or_default()
        )
    }

    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<Record>> {
        Ok(self.load(store).await?.map(|(record, _)| record))
    }

    async fn load(self, store: &Arc<ECStore>) -> S3Result<Option<(Record, String)>> {
        if self.id.is_none() {
            return Ok(None);
        }
        if store.id.is_nil() || self.deployment != store.id {
            return Err(unavailable());
        }
        read_bounded_operation_record(store, &self.path(), MAX_BYTES, unavailable, |record: &Record| {
            if record.version != 1
                || record.key != self
                || record.response["name"] != "siteReplication"
                || !record.response["etag"].as_str().is_some_and(valid_etag)
                || !record.response["sites"].is_array()
            {
                return Err(unavailable());
            }
            Ok(())
        })
        .await
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    version: u8,
    key: Key,
    digest: [u8; 32],
    committed: bool,
    response: Value,
}

impl Record {
    pub(super) fn new(key: Key, digest: [u8; 32], mut response: Value) -> Self {
        if matches!(key.method, Method::Member | Method::Update) {
            response["propagationStatus"] = json!({"state":"UNAVAILABLE","reason":"PEER_EDIT_PENDING"});
        }
        Self {
            version: 1,
            key,
            digest,
            committed: false,
            response,
        }
    }
    async fn save(&self, store: &Arc<ECStore>, tag: Option<String>) -> S3Result<()> {
        let conditions = record_write_preconditions(tag);
        write_bounded_operation_record(store.clone(), &self.key.path(), self, conditions, MAX_BYTES)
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
    pub(super) async fn finish(mut self, store: &Arc<ECStore>, tag: Option<String>, delivered: Option<bool>) -> S3Result<Value> {
        self.committed = true;
        if delivered == Some(true) {
            self.response["propagationStatus"] = json!({"state":"AVAILABLE"});
        }
        if let Some(tag) = tag
            && self.save(store, Some(tag)).await.is_err()
            && self.key.read(store).await?.as_ref() != Some(&self)
        {
            return Err(unavailable());
        }
        Ok(self.response)
    }
    pub(super) async fn verify_commit(&self) -> S3Result<()> {
        // A lost completion record can only be confirmed by the exact
        // reserved topology revision. Never repeat the edit or its sends.
        let state = load_site_replication_state().await?;
        let view = health_v5::topology(&state, &admin_endpoint::registered_peers().await?)?;
        if view["etag"] != self.response["etag"] {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) async fn replay(self, digest: [u8; 32]) -> S3Result<Value> {
        if digest != self.digest {
            return Err(request_id_reused());
        }
        if !self.committed {
            self.verify_commit().await?;
        }
        Ok(self.response)
    }
}
