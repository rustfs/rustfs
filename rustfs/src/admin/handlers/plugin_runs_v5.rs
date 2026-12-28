// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Manual runs always retain the original IAM user and immutable delegation revision.

use super::{
    admin_v5::{read_json_body, read_json_body_with_validated_query},
    mutation_receipt_v5::{Admission, Request},
    operation_claims_v5::credential_digest,
    pagination_v5::{PageScope, page_size, parse_query},
    plugin_delegation::{authorized_owner, owner, response, storage_error},
    plugin_delegations_v5::{VersionedObject, named_fields, now, present_string, valid_delegation_id},
};
use crate::admin::{
    operation::{AdminRequest, AdminResponse, Operation},
    plugin_runner::{
        self, ObjectReference, ReplayRequest, SubmitRequest,
        projection::{self, Run, State},
    },
    runtime_sources::object_store_from_envelope,
};
use http::Method;
use matchit::Params;
use rustfs_iam::delegation::Delegation;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(super) enum PluginRunV5Handler {
    Create,
    Get,
    List,
    Events,
    Cancel,
    Replay,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct CreateQuery {
    instance_id: String,
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Create {
    idempotency_key: String,
    #[serde(deserialize_with = "named_fields")]
    object: VersionedObject,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Replay {
    idempotency_key: String,
    deadline: String,
    #[serde(default, deserialize_with = "present_string")]
    request_id: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Cancel {
    #[serde(default, deserialize_with = "present_string")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ListQuery {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct EventsQuery {
    page_size: Option<String>,
    page_token: Option<String>,
}

fn parse_id(raw: &str) -> S3Result<Uuid> {
    Uuid::parse_str(raw)
        .ok()
        .filter(|id| !id.is_nil() && id.to_string() == raw)
        .ok_or_else(|| s3_error!(InvalidArgument))
}

fn run_id(params: &Params<'_, '_>) -> S3Result<Uuid> {
    parse_id(params.get("run").ok_or_else(|| s3_error!(InvalidArgument))?)
}

fn deadline_micros(value: &str) -> S3Result<i64> {
    let nanos = OffsetDateTime::parse(value, &Rfc3339)
        .map_err(|_| s3_error!(InvalidArgument))?
        .unix_timestamp_nanos();
    if nanos <= 0 || nanos % 1000 != 0 {
        return Err(s3_error!(InvalidArgument));
    }
    (nanos / 1000).try_into().map_err(|_| s3_error!(InvalidArgument))
}

fn state_filter(filter: Option<&str>) -> S3Result<Option<State>> {
    let Some(filter) = filter else { return Ok(None) };
    let raw = filter
        .trim()
        .strip_prefix("state")
        .and_then(|s| s.trim_start().strip_prefix('='))
        .ok_or_else(|| s3_error!(InvalidArgument))?;
    let raw = raw.trim();
    if !raw.starts_with('"') {
        return Err(s3_error!(InvalidArgument));
    }
    serde_json::from_str(raw).map(Some).map_err(|_| s3_error!(InvalidArgument))
}

fn run_view(record: &Delegation, run: &Run) -> Value {
    let parent = format!("pluginDelegations/{}/runs", record.id);
    let mut value = json!({"name":format!("{parent}/{}",run.run_id),"instanceId":run.instance_id,"state":run.state});
    if let Some(origin) = run.origin_run_id {
        value["originRun"] = json!(format!("{parent}/{origin}"));
    }
    value
}

async fn list(req: &AdminRequest, record: &Delegation) -> S3Result<AdminResponse> {
    let query: ListQuery = parse_query(req.uri().query())?;
    let state = state_filter(query.filter.as_deref())?;
    let scope = PageScope::new(req, "ListPluginRuns", &(&record.id, &record.revision, state))?;
    let cursor = scope.decode(query.page_token.as_deref())?;
    let limit = page_size(query.page_size.as_deref())?.min(100) as u32;
    let page = projection::list(record, limit, cursor, state).await?;
    let mut value = json!({"runs":page.runs.iter().map(|run| run_view(record,run)).collect::<Vec<_>>()});
    if let Some(next) = page.next_cursor {
        value["nextPageToken"] = json!(scope.encode(&next)?);
    }
    response(&value)
}

async fn events(req: &AdminRequest, record: &Delegation, id: Uuid) -> S3Result<AdminResponse> {
    let query: EventsQuery = parse_query(req.uri().query())?;
    let scope = PageScope::new(req, "ListPluginRunEvents", &(&record.id, &record.revision, id))?;
    let after = scope.decode(query.page_token.as_deref())?;
    let limit = page_size(query.page_size.as_deref())?.min(100) as u32;
    let page = projection::events(record, id, after, limit).await?;
    let mut events = Vec::with_capacity(page.events.len());
    for event in page.events {
        let timestamp = OffsetDateTime::from_unix_timestamp_nanos(i128::from(event.created_at_unix_micros) * 1000)
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .format(&Rfc3339)
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        events.push(json!({"name":format!("pluginDelegations/{}/runs/{id}/events/{}",record.id,event.id),
            "time":timestamp,"state":event.state}));
    }
    let mut value = json!({"events":events});
    if let Some(next) = page.next_after {
        value["nextPageToken"] = json!(scope.encode(&next)?);
    }
    response(&value)
}

// Body reads and the Runner preflight can outlive a permission change.
// Check the same live principal and immutable scope before claiming any write.
async fn revalidate(req: &AdminRequest, record: &Delegation, action: AdminAction) -> S3Result<[u8; 32]> {
    let historical = action == AdminAction::CancelPluginRunAction;
    let (iam, credentials) = authorized_owner(req, action).await?;
    let live = if historical {
        iam.read_owned_plugin_delegation(&credentials.access_key, &record.id).await
    } else {
        iam.read_active_plugin_delegation(&credentials.access_key, &record.id, now()?)
            .await
    }
    .map_err(storage_error)?;
    if &live != record || live.restrictions.deployment != plugin_runner::configured_deployment()? {
        return Err(s3_error!(AccessDenied));
    }
    Ok(credential_digest(&credentials))
}

async fn admit(
    req: &AdminRequest,
    method: &'static str,
    request_id: Option<&str>,
    scope: &impl Serialize,
    caller: [u8; 32],
) -> S3Result<Admission> {
    let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    Request::for_owner(req, method, request_id, scope, || Ok(caller))?
        .begin(&store)
        .await
}

fn saved_run(reference: &Value) -> S3Result<Uuid> {
    reference["id"]
        .as_str()
        .and_then(|s| parse_id(s).ok())
        .ok_or_else(|| s3_error!(ServiceUnavailable))
}

async fn create(req: &mut AdminRequest, record: &Delegation) -> S3Result<AdminResponse> {
    let query: CreateQuery = parse_query(req.uri().query())?;
    let instance = parse_id(&query.instance_id)?;
    let body: Create = read_json_body_with_validated_query(req, 16 * 1024).await?;
    if !plugin_runner::valid_idempotency_key(&body.idempotency_key) {
        return Err(s3_error!(InvalidArgument));
    }
    let object = || ObjectReference {
        bucket: &body.object.bucket,
        key: &body.object.object,
        version_id: &body.object.version_id,
    };
    if !plugin_runner::validate_delegation_scope(
        record,
        &record.owner_access_key,
        &record.id,
        &plugin_runner::configured_deployment()?,
        object(),
        now()?,
    ) {
        return Err(s3_error!(AccessDenied));
    }
    let caller = revalidate(req, record, AdminAction::SubmitPluginJobAction).await?;
    let scope = (&record.id, &record.revision, instance, &body);
    let id = match admit(req, "CreatePluginRun", query.request_id.as_deref(), &scope, caller).await? {
        Admission::Replay(reference) => saved_run(&reference)?,
        Admission::Fresh(permit) => {
            let id = projection::submit(&SubmitRequest {
                version: 1,
                instance_id: &query.instance_id,
                idempotency_key: &body.idempotency_key,
                object: object(),
                delegation_id: &record.id,
                delegation_revision: &record.revision,
                actual_signer_access_key: &record.owner_access_key,
            })
            .await?;
            permit.finish(&json!({"id":id})).await?;
            id
        }
    };
    let run = projection::get(record, id).await?;
    if run.instance_id != instance || run.origin_run_id.is_some() {
        return Err(s3_error!(ServiceUnavailable));
    }
    response(&run_view(record, &run))
}

async fn replay(req: &mut AdminRequest, record: &Delegation, origin: Uuid) -> S3Result<AdminResponse> {
    let body: Replay = read_json_body(req).await?;
    let deadline = deadline_micros(&body.deadline)?;
    if !plugin_runner::valid_idempotency_key(&body.idempotency_key) {
        return Err(s3_error!(InvalidArgument));
    }
    let source = projection::get(record, origin).await?;
    let caller = revalidate(req, record, AdminAction::ReplayPluginRunAction).await?;
    let scope = (&record.id, &record.revision, origin, deadline, &body.idempotency_key);
    let id = match admit(req, "ReplayPluginRun", body.request_id.as_deref(), &scope, caller).await? {
        Admission::Replay(reference) => saved_run(&reference)?,
        Admission::Fresh(permit) => {
            let id = projection::replay(&ReplayRequest {
                version: 1,
                origin_run_id: origin,
                idempotency_key: &body.idempotency_key,
                deadline_unix_micros: deadline,
                actual_signer_access_key: &record.owner_access_key,
                delegation_id: &record.id,
                delegation_revision: &record.revision,
            })
            .await?;
            permit.finish(&json!({"id":id})).await?;
            id
        }
    };
    let run = projection::get(record, id).await?;
    if run.origin_run_id != Some(origin) || run.instance_id != source.instance_id {
        return Err(s3_error!(ServiceUnavailable));
    }
    response(&run_view(record, &run))
}

async fn cancel(req: &mut AdminRequest, record: &Delegation, id: Uuid) -> S3Result<AdminResponse> {
    if req.uri().query().is_some() {
        return Err(s3_error!(InvalidArgument));
    }
    let body: Cancel = if req.body_is_known_empty() {
        Cancel::default()
    } else {
        read_json_body(req).await?
    };
    let current = projection::get(record, id).await?;
    let caller = revalidate(req, record, AdminAction::CancelPluginRunAction).await?;
    let scope = (&record.id, &record.revision, id);
    let run = match admit(req, "CancelPluginRun", body.request_id.as_deref(), &scope, caller).await? {
        Admission::Replay(reference) => {
            if saved_run(&reference)? != id || current.state != State::Cancelled {
                return Err(s3_error!(ServiceUnavailable));
            }
            current
        }
        Admission::Fresh(permit) => {
            let run = projection::cancel(record, current).await?;
            permit.finish(&json!({"id":id})).await?;
            run
        }
    };
    response(&run_view(record, &run))
}

#[async_trait::async_trait]
impl Operation for PluginRunV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (method, action) = match self {
            Self::Create => (Method::POST, AdminAction::SubmitPluginJobAction),
            Self::Replay => (Method::POST, AdminAction::ReplayPluginRunAction),
            Self::Cancel => (Method::POST, AdminAction::CancelPluginRunAction),
            Self::Get => (Method::GET, AdminAction::GetPluginRunAction),
            Self::List | Self::Events => (Method::GET, AdminAction::ListPluginRunsAction),
        };
        if req.method() != method {
            return Err(s3_error!(MethodNotAllowed));
        }
        let (iam, user) = owner(&req, action).await?;
        if method == Method::GET && !req.body_is_known_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        let id = params
            .get("delegation")
            .filter(|s| valid_delegation_id(s))
            .ok_or_else(|| s3_error!(InvalidArgument))?;
        let record = if matches!(self, Self::Create | Self::Replay) {
            iam.read_active_plugin_delegation(&user, id, now()?).await
        } else {
            iam.read_owned_plugin_delegation(&user, id).await
        }
        .map_err(storage_error)?;
        if record.restrictions.deployment != plugin_runner::configured_deployment()? {
            return Err(s3_error!(AccessDenied));
        }
        match self {
            Self::Create => create(&mut req, &record).await,
            Self::List => list(&req, &record).await,
            Self::Events => events(&req, &record, run_id(&params)?).await,
            Self::Get => {
                if req.uri().query().is_some() {
                    return Err(s3_error!(InvalidArgument));
                }
                response(&run_view(&record, &projection::get(&record, run_id(&params)?).await?))
            }
            Self::Cancel => cancel(&mut req, &record, run_id(&params)?).await,
            Self::Replay => replay(&mut req, &record, run_id(&params)?).await,
        }
    }
}

#[cfg(test)]
mod tests;
