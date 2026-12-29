// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! One process-local runtime capture. The sampler owns the shared collector
//! lease until its final snapshot. Only an authenticated stop publishes bytes.
use super::*;
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body, single_node_deployment, valid_etag},
    bucket_settings_v5::present_request_id,
    mutation_receipt_v5::{Admission, Request},
    operation_claims_v5::list_operation_ids,
};
use http::Method;
use rustfs_connect::diagnostics::{ProfileError, RuntimeThreadSampler};
use rustfs_s3_types::s3_error;
use std::sync::Mutex;
use std::time::Duration as StdDuration;
use tokio::sync::{Semaphore, watch};
use tokio_util::sync::CancellationToken;

pub(in crate::admin::handlers) struct CreateProfileV5Handler;
pub(in crate::admin::handlers) struct StopProfileV5Handler;

const KIND: Purpose = Purpose::Profile;
const BODY_LIMIT: usize = 16 * 1024;

// Serialize admission and publication, not the sampling interval. Neither
// the timer nor GET takes CONTROL; SESSION never spans an await.
static CONTROL: Semaphore = Semaphore::const_new(1);
static SESSION: Mutex<Option<Session>> = Mutex::new(None);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    kind: String,
    duration: String,
}

impl Create {
    fn duration(&self) -> S3Result<StdDuration> {
        let invalid = || s3_error!(InvalidArgument);
        let raw = self.duration.strip_suffix('s').ok_or_else(invalid)?;
        let seconds = raw.parse::<u64>().map_err(|_| invalid())?;
        if self.kind != "THREADS" || !(1..=30).contains(&seconds) || seconds.to_string() != raw {
            return Err(invalid());
        }
        Ok(StdDuration::from_secs(seconds))
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Stop {
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Clone)]
struct Session {
    deployment: Uuid,
    owner: String,
    id: Uuid,
    stop: CancellationToken,
    result: watch::Receiver<Option<Arc<Vec<u8>>>>,
}

fn revision(deployment: Uuid, owner: &str, id: Uuid) -> String {
    let hash = Sha256::digest(format!("rustfs.admin.v5.profile/{deployment}/{owner}/{id}"));
    format!("\"{}\"", faster_hex::hex_string(&hash))
}

impl Session {
    fn reference(&self) -> Value {
        json!({"name": format!("profiles/{}",self.id), "etag":revision(self.deployment,&self.owner,self.id)})
    }

    fn state(&self) -> &'static str {
        if self.result.borrow().is_some() {
            "STOPPED"
        } else {
            "RUNNING"
        }
    }

    fn view(&self) -> Value {
        let mut profile = self.reference();
        profile["kind"] = json!("THREADS");
        profile["state"] = json!(self.state());
        profile
    }

    fn owned(&self, deployment: Uuid, owner: &str, id: Uuid) -> bool {
        self.deployment == deployment && self.owner == owner && self.id == id
    }

    async fn finish(mut self) -> S3Result<Vec<u8>> {
        self.stop.cancel();
        let completed = tokio::time::timeout(StdDuration::from_secs(5), self.result.wait_for(Option::is_some))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        completed.as_deref().cloned().ok_or_else(unavailable)
    }
}

fn forget(id: Uuid) {
    if let Ok(mut slot) = SESSION.lock()
        && slot.as_ref().is_some_and(|session| session.id == id)
    {
        *slot = None;
    }
}

fn start(deployment: Uuid, owner: String, collector: RuntimeThreadSampler, duration: StdDuration) -> S3Result<Value> {
    let id = Uuid::new_v4();
    let stop = CancellationToken::new();
    let collection = collector.collect(duration, stop.clone()).map_err(|_| unavailable())?;
    let (sender, result) = watch::channel(None);
    let session = Session {
        deployment,
        owner,
        id,
        stop,
        result,
    };
    let response = session.view();
    *SESSION.lock().map_err(|_| unavailable())? = Some(session);
    tokio::spawn(async move {
        let Ok(data) = collection.await else {
            forget(id);
            return;
        };
        if sender.send(Some(Arc::new(data))).is_err() {
            return;
        }
        // An unpublished capture lasts until its owner collects it, a new
        // session replaces it, or the artifact lifetime elapses.
        tokio::select! {
            _ = sender.closed() => {},
            _ = tokio::time::sleep(LIFETIME.unsigned_abs()) => forget(id),
        }
    });
    Ok(response)
}

pub(in crate::admin::handlers) fn supported(store: &ECStore) -> bool {
    !store.id.is_nil() && single_node_deployment(store) && RuntimeThreadSampler::supported()
}

pub(in crate::admin::handlers) fn status(deployment: Uuid, owner: &str, available: bool) -> S3Result<Value> {
    if !available {
        return Ok(json!({"name":"profilingStatus","state":"NOT_SUPPORTED"}));
    }
    let mut view = json!({"name":"profilingStatus","state":"IDLE"});
    let slot = SESSION.lock().map_err(|_| unavailable())?;
    if let Some(session) = slot.as_ref().filter(|s| s.deployment == deployment) {
        view["state"] = json!(session.state());
        if session.owner == owner {
            view["profile"] = session.reference();
        }
    }
    Ok(view)
}

fn current(caller: &Caller, id: Uuid) -> S3Result<Session> {
    SESSION
        .lock()
        .map_err(|_| unavailable())?
        .as_ref()
        .filter(|s| s.owned(caller.store.id, &caller.owner, id))
        .cloned()
        .ok_or_else(not_found)
}

fn replay(caller: &Caller, saved: &Value) -> S3Result<AdminResponse> {
    let id = saved["name"]
        .as_str()
        .and_then(|name| name.strip_prefix("profiles/"))
        .and_then(canonical_id)
        .ok_or_else(unavailable)?;
    let profile = current(caller, id)?;
    if saved["etag"] != profile.reference()["etag"] {
        return Err(unavailable());
    }
    owned_json_response(StatusCode::OK, &profile.view())
}

async fn authorize(req: &mut AdminRequest, method: &str) -> S3Result<Caller> {
    if req.method() != Method::POST {
        return Err(s3_error!(MethodNotAllowed));
    }
    if req.credentials().is_none() {
        return Err(s3_error!(AccessDenied));
    }
    let caller = Caller::authenticate(req, KIND).await?;
    if !supported(&caller.store) || !deployment_methods(req, &caller.store).await.contains(&method) {
        return Err(unavailable());
    }
    Ok(caller)
}

#[async_trait::async_trait]
impl Operation for CreateProfileV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = authorize(&mut req, "CreateProfile").await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let input: Create = read_json_body_with_validated_query(&mut req, BODY_LIMIT).await?;
        let duration = input.duration()?;
        let request = Request::new(&req, "CreateProfile", query.request_id.as_deref(), &(input.kind, duration))?;
        let _control = CONTROL.try_acquire().map_err(|_| s3_error!(OperationAborted))?;
        if let Some(saved) = request.lookup(&caller.store).await? {
            return replay(&caller, &saved);
        }
        if SESSION
            .lock()
            .map_err(|_| unavailable())?
            .as_ref()
            .is_some_and(|s| s.result.borrow().is_none())
        {
            return Err(s3_error!(OperationAborted));
        }
        let collector = RuntimeThreadSampler::reserve().map_err(|error| match error {
            ProfileError::Busy => s3_error!(OperationAborted),
            _ => unavailable(),
        })?;
        let permit = match request.begin(&caller.store).await? {
            Admission::Fresh(permit) => permit,
            Admission::Replay(saved) => return replay(&caller, &saved),
        };
        let value = start(caller.store.id, caller.owner, collector, duration)?;
        permit.finish(&value).await?;
        owned_json_response(StatusCode::OK, &value)
    }
}

#[async_trait::async_trait]
impl Operation for StopProfileV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = authorize(&mut req, "StopProfile").await?;
        let profile = params.get("profile").and_then(canonical_id).ok_or_else(not_found)?;
        let input: Stop = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        if !valid_etag(&input.etag) {
            return Err(s3_error!(InvalidArgument));
        }
        let id = request_id(input.request_id.as_deref())?.unwrap_or(profile);
        let source = Source::Profile {
            deployment: caller.store.id,
            profile,
        };
        let _control = CONTROL.try_acquire().map_err(|_| s3_error!(OperationAborted))?;
        if input.etag != revision(caller.store.id, &caller.owner, profile) {
            return Err(etag_mismatch());
        }
        if let Some(response) = existing(&caller, &mut req, id, &source).await? {
            // A disconnected publisher may have committed before clearing the slot.
            forget(profile);
            return Ok(response);
        }
        let data = current(&caller, profile)?.finish().await?;
        let response = publish(&caller, &mut req, id, source, data).await?;
        forget(profile);
        Ok(response)
    }
}

pub(super) fn prefix(deployment: Uuid) -> String {
    format!("{}profiles/", diagnostic_report_v5::prefix(deployment))
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let root = format!("{}{}/", prefix(store.id), faster_hex::hex_string(owner));
    list_operation_ids(store, root, after, continuation).await
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    diagnostic_report_v5::visible_export(req, store, id, admitted_by, KIND).await
}

#[cfg(test)]
mod tests;
