// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The mutation receipt is encrypted and bound to the original actor and
//! inputs. The operation index holds only what is needed to find that receipt.

use super::*;
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, TERMINAL_RETENTION, write_operation_record};
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
};

const PREFIX: &str = "restore-config-revision-";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Index {
    revision: Uuid,
    etag: String,
    created: OffsetDateTime,
}

pub(super) fn request(req: &AdminRequest, actor: &Actor, id: Uuid, revision: Uuid, etag: &str) -> S3Result<Request> {
    Request::for_owner(req, "RestoreConfigRevision", Some(&id.to_string()), &(revision, etag), || {
        Ok(actor.identity)
    })
}

fn path(deployment: Uuid, owner: [u8; 32], id: Uuid) -> String {
    format!(
        "admin-v5/operations/configuration/{deployment}/{}/{id}.json",
        faster_hex::hex_string(&owner)
    )
}

pub(super) async fn save(store: &Arc<ECStore>, owner: [u8; 32], id: Uuid, revision: Uuid, etag: String) -> S3Result<()> {
    let index = Index {
        revision,
        etag,
        created: OffsetDateTime::now_utc(),
    };
    let options = HTTPPreconditions {
        if_none_match: Some("*".to_owned()),
        ..Default::default()
    };
    write_operation_record(store.clone(), &path(store.id, owner, id), &index, options)
        .await
        .map_err(|_| unavailable())
}

pub(super) fn result(id: Uuid, preview: bool, view: Value) -> Value {
    let prefix = if preview { "validate-config-revision-" } else { PREFIX };
    let mut result = managed_operation(&format!("operations/{prefix}{id}"), "configuration", view, "SUCCEEDED", false);
    result["metadata"]["validateOnly"] = json!(preview);
    result
}

pub(in crate::admin::handlers) async fn read_operation(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    name: &str,
) -> S3Result<Option<AdminResponse>> {
    let Some(raw) = name.strip_prefix(PREFIX) else { return Ok(None) };
    let id = canonical_id(raw).ok_or_else(missing)?;
    let actor = Actor::authorize(req).await?;
    if !Arc::ptr_eq(store, &actor.app.object_store()) {
        return Err(unavailable());
    }
    let (bytes, _) = match com::read_config_limited_preserve_empty_with_metadata_opts(
        store.clone(),
        &path(store.id, actor.identity, id),
        &StorageObjectOptions::default(),
        MAX_RECORD_BYTES,
    )
    .await
    {
        Ok(row) => row,
        Err(StorageError::ConfigNotFound) => return Err(missing()),
        Err(_) => return Err(unavailable()),
    };
    let index: Index = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
    if OffsetDateTime::now_utc() - index.created >= TERMINAL_RETENTION {
        return Err(missing());
    }
    let receipt = request(req, &actor, id, index.revision, &index.etag)?;
    let result = ResultView::saved(receipt.lookup(store).await?.ok_or_else(unavailable)?)?;
    if result.value["name"] != format!("operations/{name}") {
        return Err(unavailable());
    }
    result.respond(req, &actor).await.map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restore_index_isolated_by_deployment_owner_and_id() {
        let deploy = Uuid::new_v4();
        let id = Uuid::new_v4();
        let base = path(deploy, [1; 32], id);
        assert_ne!(base, path(Uuid::new_v4(), [1; 32], id));
        assert_ne!(base, path(deploy, [2; 32], id));
        assert_ne!(base, path(deploy, [1; 32], Uuid::new_v4()));
        let preview = result(id, true, json!({}));
        let committed = result(id, false, json!({}));
        assert_ne!(preview["name"], committed["name"]);
        assert_eq!(committed["name"], format!("operations/{PREFIX}{id}"));
    }
}
