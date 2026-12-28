// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! One transaction for a group of explicit section edits. Global revisions
//! fence the history set too, since a purge need not modify config.json.

use super::*;
use crate::admin::handlers::{
    bucket_settings_v5::present_request_id,
    operation_cancel_v5::managed_operation,
    upload_v5::{canonical_id, request_id},
};
use crate::admin::storage_api::config::AdminServerConfigSnapshot;
use crate::admin::storage_api::runtime::ECStore;
use request::{SectionInput, valid_section_etag};
use serde_json::json;
use view::{configuration, history};

mod operation;
mod restore;
#[cfg(test)]
mod tests;
mod view;

pub(in crate::admin::handlers) use operation::read_operation;
pub(in crate::admin) const WRITES: [&str; 3] = ["UpdateConfiguration", "RestoreConfigRevision", "PurgeConfigRevisions"];

pub(in crate::admin) fn dependency_disabled(method: &str, disabled: &[String]) -> bool {
    let required: &[&str] = match method {
        "UpdateConfiguration" => &["GetConfiguration", "GetConfigSchema"],
        "RestoreConfigRevision" => &["GetConfiguration", "GetConfigSchema", "ListConfigRevisions", "GetOperation"],
        "PurgeConfigRevisions" => &["GetConfiguration", "ListConfigRevisions"],
        _ => return false,
    };
    disabled.iter().any(|method| required.contains(&method.as_str()))
}

pub(in crate::admin::handlers) struct GetConfigurationV5Handler;
pub(in crate::admin::handlers) struct UpdateConfigurationV5Handler;
pub(in crate::admin::handlers) struct RestoreConfigRevisionV5Handler;
pub(in crate::admin::handlers) struct PurgeConfigRevisionsV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    name: String,
    etag: String,
    sections: Vec<SectionInput>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Restore {
    etag: String,
    validate_only: bool,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Purge {
    etag: String,
    revisions: Vec<String>,
    confirm: bool,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResultView {
    federation: bool,
    value: Value,
}

impl ResultView {
    fn saved(value: Value) -> S3Result<Self> {
        serde_json::from_value(value).map_err(|_| unavailable())
    }

    async fn respond(self, req: &AdminRequest, actor: &Actor) -> S3Result<AdminResponse> {
        actor.confirm(req, self.federation).await?;
        owned_json_response(StatusCode::OK, &self.value)
    }
}

enum Intent {
    Update(BTreeMap<String, Edit>),
    Restore { revision: Uuid, operation: Uuid, preview: bool },
    Purge(BTreeSet<Uuid>),
}

struct Change {
    etag: String,
    intent: Intent,
    receipt: Request,
}

fn edit_list(input: Update, mask: &str) -> S3Result<BTreeMap<String, Edit>> {
    if input.name != "configuration" || mask != "sections" || !valid_section_etag(&input.etag) || input.sections.is_empty() {
        return Err(invalid());
    }
    let mut edits = BTreeMap::new();
    for entry in input.sections {
        let edit = entry.edit(&input.etag)?;
        if edits.insert(edit.id.clone(), edit).is_some() {
            return Err(invalid());
        }
    }
    Ok(edits)
}

fn purge_ids(input: &Purge) -> S3Result<BTreeSet<Uuid>> {
    if !input.confirm || !valid_section_etag(&input.etag) || !(1..=100).contains(&input.revisions.len()) {
        return Err(invalid());
    }
    let mut ids = BTreeSet::new();
    for name in &input.revisions {
        let id = name
            .strip_prefix("configRevisions/")
            .and_then(canonical_id)
            .ok_or_else(invalid)?;
        if !ids.insert(id) {
            return Err(invalid());
        }
    }
    Ok(ids)
}

fn client(actor: &Actor) -> ServerConfigTransactionClient {
    ServerConfigTransactionClient::new(actor.app.object_store(), Some(actor.app.clone()))
}

async fn current(actor: &Actor, expected: Option<Uuid>) -> S3Result<Value> {
    let client = client(actor);
    let snapshot = client.load_snapshot().await.map_err(|_| unavailable())?;
    if expected.is_some() && snapshot.generation() != expected {
        return Err(unavailable());
    }
    let key = revision_key(&actor.app)?;
    let history = history(client.store(), &snapshot, &key, BTreeSet::new()).await?;
    configuration(&client.store(), &snapshot, &snapshot.config, &key, &history)
}

#[async_trait::async_trait]
impl Operation for GetConfigurationV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::GET || !req.body_is_known_empty() || req.uri().query().is_some() {
            return Err(invalid());
        }
        let actor = Actor::authorize(&req).await?;
        let value = current(&actor, None).await?;
        actor.confirm(&req, false).await?;
        owned_json_response(StatusCode::OK, &value)
    }
}

#[async_trait::async_trait]
impl Operation for UpdateConfigurationV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = Actor::authorize(&req).await?;
        let query: PatchQuery = parse_query(req.uri().query())?;
        let input: Update = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let etag = input.etag.clone();
        let edits = edit_list(input, &query.update_mask)?;
        let key = revision_key(&actor.app)?;
        let binding = edits.values().map(|edit| edit.binding(&key)).collect::<S3Result<Vec<_>>>()?;
        let receipt =
            Request::for_owner(&req, "UpdateConfiguration", query.request_id.as_deref(), &binding, || Ok(actor.identity))?;
        execute_change(
            req,
            actor,
            Change {
                etag,
                intent: Intent::Update(edits),
                receipt,
            },
        )
        .await
    }
}

#[async_trait::async_trait]
impl Operation for RestoreConfigRevisionV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = Actor::authorize(&req).await?;
        let revision = params.get("revision").and_then(canonical_id).ok_or_else(invalid)?;
        let input: Restore = read_limited_json_body(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        if !valid_section_etag(&input.etag) {
            return Err(invalid());
        }
        let id = request_id(input.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let receipt = if input.validate_only {
            Request::for_owner(&req, "RestoreConfigRevision", None, &(), || Ok(actor.identity))?
        } else {
            operation::request(&req, &actor, id, revision, &input.etag)?
        };
        let intent = Intent::Restore {
            revision,
            operation: id,
            preview: input.validate_only,
        };
        execute_change(
            req,
            actor,
            Change {
                etag: input.etag,
                intent,
                receipt,
            },
        )
        .await
    }
}

#[async_trait::async_trait]
impl Operation for PurgeConfigRevisionsV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let actor = Actor::authorize(&req).await?;
        let input: Purge = read_limited_json_body(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let ids = purge_ids(&input)?;
        let receipt =
            Request::for_owner(&req, "PurgeConfigRevisions", input.request_id.as_deref(), &(&input.etag, &ids), || {
                Ok(actor.identity)
            })?;
        execute_change(
            req,
            actor,
            Change {
                etag: input.etag,
                intent: Intent::Purge(ids),
                receipt,
            },
        )
        .await
    }
}

async fn execute_change(req: AdminRequest, actor: Actor, change: Change) -> S3Result<AdminResponse> {
    supervise_admin_mutation("configuration transaction", async move {
        let result = change.apply(&req, &actor).await?;
        result.respond(&req, &actor).await
    })
    .await
}

async fn purge(store: Arc<ECStore>, snapshot: &AdminServerConfigSnapshot, ids: BTreeSet<Uuid>) -> S3Result<Value> {
    for (deleted, id) in ids.into_iter().enumerate() {
        if snapshot.ensure_lock_held().is_err() || delete_server_config_history(store.clone(), &id.to_string()).await.is_err() {
            if deleted == 0 {
                return Err(unavailable());
            }
            return Ok(json!({"accepted":false,"state":"PARTIAL","warnings":["CONFIG_REVISION_DELETE_FAILED"]}));
        }
    }
    Ok(json!({"accepted":true,"state":"SUCCEEDED"}))
}

impl Change {
    async fn apply(self, req: &AdminRequest, actor: &Actor) -> S3Result<ResultView> {
        crate::pool_reload::wait_or_fence_s3_write_during_cutover(req.envelope().server_context())
            .await
            .map_err(|_| unavailable())?;
        let client = client(actor);
        let store = client.store();
        let _pin = store.try_pin_topology().ok_or_else(unavailable)?;
        actor.confirm(req, false).await?;
        if let Some(value) = self.receipt.lookup(&store).await? {
            return ResultView::saved(value);
        }
        let snapshot = if matches!(self.intent, Intent::Purge(_)) {
            client.load_snapshot().await
        } else {
            client.begin_server_config_mutation(None).await
        }
        .map_err(validation_error)?;
        if let Some(value) = self.receipt.lookup(&store).await? {
            return ResultView::saved(value);
        }
        let key = revision_key(&actor.app)?;
        let wanted = match &self.intent {
            Intent::Restore { revision, .. } => BTreeSet::from([*revision]),
            Intent::Purge(ids) => ids.clone(),
            Intent::Update(_) => BTreeSet::new(),
        };
        let inventory = history(store.clone(), &snapshot, &key, wanted).await?;
        let before = configuration(&store, &snapshot, &snapshot.config, &key, &inventory)?;
        if before["etag"] != self.etag {
            return Err(etag_mismatch());
        }
        if !inventory.missing.is_empty() {
            return Err(missing());
        }
        let candidate = match &self.intent {
            Intent::Purge(_) => None,
            Intent::Update(edits) => Some(restore::merged(&snapshot.config, edits)?),
            Intent::Restore { revision, .. } => Some(restore::load(store.clone(), *revision, &snapshot.config).await?),
        };
        let federation = candidate
            .as_ref()
            .is_some_and(|next| next.0.get(IDENTITY_OPENID_SUB_SYS) != snapshot.config.0.get(IDENTITY_OPENID_SUB_SYS));
        actor.confirm(req, federation).await?;
        if let Some(next) = &candidate {
            client
                .prepare_mutation(next, None, restore::storage_check(&snapshot.config, next))
                .await
                .map_err(validation_error)?;
            actor.confirm(req, federation).await?;
            if let Intent::Restore {
                operation,
                preview: true,
                ..
            } = self.intent
            {
                let value = configuration(&store, &snapshot, next, &key, &inventory)?;
                return Ok(ResultView {
                    federation,
                    value: operation::result(operation, true, value),
                });
            }
        }
        snapshot.ensure_lock_held().map_err(|_| unavailable())?;
        let permit = match self.receipt.begin(&store).await? {
            Admission::Replay(value) => return ResultView::saved(value),
            Admission::Fresh(permit) => permit,
        };
        let value = match self.intent {
            Intent::Purge(ids) => purge(store.clone(), &snapshot, ids).await?,
            intent => {
                let next = candidate.ok_or_else(unavailable)?;
                let restored = matches!(intent, Intent::Restore { .. });
                let view = if next == snapshot.config {
                    before
                } else {
                    let generation = restore::commit(&client, snapshot, next, restored).await?;
                    current(actor, Some(generation)).await?
                };
                if let Intent::Restore { revision, operation, .. } = intent {
                    operation::save(&store, actor.identity, operation, revision, self.etag).await?;
                    operation::result(operation, false, view)
                } else {
                    view
                }
            }
        };
        let result = ResultView { federation, value };
        permit
            .finish(&serde_json::to_value(&result).map_err(|_| unavailable())?)
            .await?;
        Ok(result)
    }
}
