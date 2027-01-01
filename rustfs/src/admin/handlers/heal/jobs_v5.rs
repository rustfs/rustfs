// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Admin heals share the v3 coordinator and its durable execution history.
//! Only the admission binding is new. Neither polling nor replay starts a scan.

mod automatic;
mod claims;
mod execution;
mod repair;
mod report;
#[cfg(test)]
mod tests;

use super::{
    HealInitParams, HealOpts, HealScanMode, HealTaskStatusPayload, PreparedHealControlRoute, build_heal_channel_request,
    encode_heal_control_path, heal_channel_response_status, new_heal_control_metadata, prepare_heal_control_route,
    require_cluster_heal_control_capability, route_cluster_heal_control, submit_cluster_heal_channel_command,
    validate_heal_request_mode, validate_heal_selector, validate_heal_start_options, validate_heal_target,
};
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_json_body_with_validated_query, read_limited_json_body, valid_etag},
    bucket_settings_v5::present_value,
    operation_claims_v5::credential_digest,
    pagination_v5::{PageScope, invalid_page_token, page_size, parse_query},
    upload_v5::{canonical_id, request_id, request_id_reused},
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, object_store_from_envelope};
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock};
use claims::{Claim, Disposition, Job, Key};
use http::StatusCode;
use matchit::Params;
use report::{Page, State};
use rustfs_heal::heal::channel::INVALID_HEAL_CLIENT_TOKEN;
use rustfs_heal_contracts::heal_channel::{HealAdmissionDropReason, HealAdmissionResult, HealChannelResponse};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_protos::heal_control::{Envelope, Outcome};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub(in crate::admin::handlers) struct CreateHealJobV5Handler;
pub(in crate::admin::handlers) struct GetHealJobV5Handler;
pub(in crate::admin::handlers) struct CancelHealJobV5Handler;

const MAX_BODY: usize = 16 * 1024;
const CREATE: &str = "CreateHealJob";
const GET: &str = "GetHealJob";
const CANCEL: &str = "CancelHealJob";

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn digest(data: &impl Serialize) -> S3Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(data).map_err(|_| unavailable())?).into())
}

fn job_id(params: Params<'_, '_>) -> S3Result<Uuid> {
    params
        .get("job")
        .and_then(canonical_id)
        .ok_or_else(|| s3_error!(InvalidArgument))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    request_id: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    #[serde(default, deserialize_with = "present_value")]
    bucket: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    prefix: Option<String>,
    #[serde(default, deserialize_with = "heal_options")]
    options: HealOpts,
    #[serde(default)]
    force_start: bool,
    #[serde(default)]
    require_new: bool,
}

// Legacy HealOpts accepts explicit null selectors and arbitrary numeric
// strings. Do not let a supplied selector silently become a cluster scan.
fn heal_options<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<HealOpts, D::Error> {
    use serde::de::{Error, MapAccess, Visitor};

    struct Options;

    impl<'de> Visitor<'de> for Options {
        type Value = HealOpts;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("named heal options")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<HealOpts, M::Error> {
            let mut fields = serde_json::Map::new();
            while let Some((name, value)) = map.next_entry::<String, Value>()? {
                if value.is_null() || fields.contains_key(&name) {
                    return Err(M::Error::custom("null or duplicate heal option"));
                }
                if name == "scanMode"
                    && let Some(mode) = value.as_str()
                    && !matches!(mode, "normal" | "Normal" | "deep" | "Deep" | "1" | "2")
                {
                    return Err(M::Error::custom("invalid heal scan mode"));
                }
                fields.insert(name, value);
            }
            HealOpts::deserialize(Value::Object(fields)).map_err(M::Error::custom)
        }
    }

    decoder.deserialize_map(Options)
}

impl Create {
    fn normalize(self) -> S3Result<HealInitParams> {
        if (self.force_start && self.require_new)
            || self.bucket.as_ref().is_some_and(String::is_empty)
            || self
                .prefix
                .as_deref()
                .is_some_and(|prefix| prefix.is_empty() || prefix.len() > 1024 || prefix.contains('\0'))
            || self.options.no_lock
            || self.options.scan_mode == HealScanMode::Unknown
            || self.options.pool.is_some() != self.options.set.is_some()
        {
            return Err(s3_error!(InvalidArgument));
        }
        let mut input = HealInitParams {
            bucket: self.bucket.unwrap_or_default(),
            obj_prefix: self.prefix.unwrap_or_default(),
            hs: self.options,
            force_start: self.force_start,
            ..Default::default()
        };
        validate_heal_target(&input.bucket, &input.obj_prefix)?;
        if input.obj_prefix.is_empty() {
            // A root or bucket target is always a traversal, just as on the coordinator.
            input.hs.recursive = true;
        }
        validate_heal_request_mode(&input)?;
        validate_heal_start_options(&input.hs)?;
        Ok(input)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Cancel {
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

struct Access {
    app: Arc<AppContext>,
    store: Arc<ECStore>,
    cred: rustfs_credentials::Credentials,
    owner: bool,
}

impl Access {
    async fn authenticate(req: &AdminRequest, method: &'static str) -> S3Result<Self> {
        if req.method()
            != if method == GET {
                http::Method::GET
            } else {
                http::Method::POST
            }
        {
            return Err(s3_error!(MethodNotAllowed));
        }
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let credentials = req
            .credentials()
            .ok_or_else(|| s3_error!(InvalidRequest, "authentication required"))?;
        let (cred, owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        if store.id.is_nil()
            || !Arc::ptr_eq(&store, &app.object_store())
            || !deployment_methods(req, &store).await.contains(&method)
        {
            return Err(unavailable());
        }
        Ok(Self { app, store, cred, owner })
    }

    fn caller(&self) -> [u8; 32] {
        credential_digest(&self.cred)
    }

    async fn authorize(&self, req: &AdminRequest, scope: AdminResourceScope<'_>) -> S3Result<()> {
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            &self.cred,
            self.owner,
            vec![Action::AdminAction(AdminAction::HealAdminAction)],
            scope,
        )
        .await
    }

    async fn read_job(&self, req: &AdminRequest, id: Uuid) -> S3Result<Job> {
        let job = Job::read(&self.store, id).await;
        // A caller without a global grant cannot use a missing record to probe job IDs.
        let scope = match &job {
            Ok(job) => job.scope(),
            Err(_) => AdminResourceScope::bucket_object("", ""),
        };
        self.authorize(req, scope).await?;
        job
    }

    async fn recheck(
        &self,
        req: &AdminRequest,
        method: &'static str,
        guard: &WriteCommitGuard,
        scope: AdminResourceScope<'_>,
    ) -> S3Result<()> {
        let current = Self::authenticate(req, method).await?;
        if guard.is_lock_lost()
            || current.caller() != self.caller()
            || !Arc::ptr_eq(&current.app, &self.app)
            || !Arc::ptr_eq(&current.store, &self.store)
        {
            return Err(unavailable());
        }
        current.authorize(req, scope).await
    }

    async fn status(&self, job: &Job, items: bool) -> S3Result<HealTaskStatusPayload> {
        self.status_since(job, (!items).then_some(u64::MAX)).await
    }

    async fn status_since(&self, job: &Job, since: Option<u64>) -> S3Result<HealTaskStatusPayload> {
        let path = job.path();
        let is_root = path.is_empty();
        let response = self.query(job, path, since).await?;
        if !is_root && token_mismatch(&response) {
            // v3 reports a mismatched token when the old report expires while
            // another job still owns this path. Confirm absence by the original
            // ID on the same coordinator. Never expose a result for another path.
            let confirmation = self.query(job, String::new(), Some(u64::MAX)).await?;
            status_payload(&confirmation)?;
            return Err(unavailable());
        }
        status_payload(&response)
    }

    async fn query(&self, job: &Job, path: String, since: Option<u64>) -> S3Result<HealChannelResponse> {
        let route = job.route(&self.app)?;
        let id = Uuid::new_v4().to_string();
        let command = Envelope::query(id.clone(), new_heal_control_metadata(&route)?, path, job.token.to_string(), since)
            .map_err(|_| unavailable())?;
        submit_cluster_heal_channel_command(self.app.clone(), route, command, &id, job.token.to_string()).await
    }
}

fn token_mismatch(response: &HealChannelResponse) -> bool {
    !response.success && response.data.is_none() && response.error.as_deref() == Some(INVALID_HEAL_CLIENT_TOKEN)
}

fn status_payload(response: &HealChannelResponse) -> S3Result<HealTaskStatusPayload> {
    if !response.success || response.data.is_none() {
        return Err(unavailable());
    }
    let payload = heal_channel_response_status(response).map_err(|_| unavailable())?;
    if payload.summary == "notFound" {
        return Err(s3_error!(NoSuchKey));
    }
    Ok(payload)
}

fn create_binding(input: &HealInitParams, require_new: bool) -> S3Result<[u8; 32]> {
    if require_new {
        digest(&("requireNew", input))
    } else {
        digest(input)
    }
}

#[async_trait::async_trait]
impl Operation for CreateHealJobV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let access = Access::authenticate(&req, CREATE).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let create = read_json_body_with_validated_query::<Create>(&mut req, MAX_BODY).await?;
        let require_new = create.require_new;
        let input = create.normalize()?;
        access
            .authorize(&req, AdminResourceScope::bucket_object(&input.bucket, &input.obj_prefix))
            .await?;
        let key = Key::new(&access, CREATE, request_id(query.request_id.as_deref())?);
        // Preserve existing request-id bindings. An exclusive start may not
        // replay a claim that allowed admission into an existing scan.
        let binding = create_binding(&input, require_new)?;
        let result = with_config_object_write_lock(access.store.clone(), key.lock(), move |guard| async move {
            access
                .recheck(&req, CREATE, &guard, AdminResourceScope::bucket_object(&input.bucket, &input.obj_prefix))
                .await?;
            if let Some((claim, _)) = key.read(&access.store).await? {
                claim.check(access.caller(), binding)?;
                let job = claim.job()?;
                access.authorize(&req, job.scope()).await?;
                if claim.state == Disposition::Pending {
                    // A lost admission response can only be reconciled by observing
                    // this exact token. Never issue a second force-start.
                    access.status(job, false).await.map_err(|_| unavailable())?;
                }
                return job.accepted();
            }

            let route = prepare_heal_control_route(&access.app)?;
            validate_heal_selector(&route.endpoints, input.hs.pool, input.hs.set).map_err(|_| s3_error!(InvalidArgument))?;
            require_cluster_heal_control_capability(&access.app, &route).await?;
            let job = Job::new(key, &input, route.coordinator_epoch);
            let mut start = build_heal_channel_request(&input);
            start.id = job.token.to_string();
            let id = start.id.clone();
            let mut claim = Claim::new(key, access.caller(), binding, Some(job));
            let revision = claim.save(&access.store, &guard, None).await?;
            access
                .recheck(&req, CREATE, &guard, AdminResourceScope::bucket_object(&input.bucket, &input.obj_prefix))
                .await?;
            let command = Envelope::start_with_admission(start, new_heal_control_metadata(&route)?, require_new)
                .map_err(|_| unavailable())?;
            let Outcome::Start { task_id, admission } =
                route_cluster_heal_control(&access.app, &route, command, &id, true).await?
            else {
                return Err(unavailable());
            };
            claim.admit(admission.into_heal_admission_result(), &task_id, require_new)?;
            claim.save(&access.store, &guard, Some(revision)).await?;
            claim.job()?.accepted()
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[async_trait::async_trait]
impl Operation for GetHealJobV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let access = Access::authenticate(&req, GET).await?;
        if !req.body_is_known_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        let page: Page = parse_query(req.uri().query())?;
        let id = job_id(params)?;
        if page.execution()? {
            let job = access.read_job(&req, id).await?;
            let payload = access.status_since(&job, page.after_sequence).await?;
            let mut view = execution::project(&access, &req, &job, &payload).await?;
            if let Some(after) = page.after_sequence {
                view["resultWindow"] = execution::result_window(&access, &req, &job, &payload, after).await?;
            }
            return owned_json_response(StatusCode::OK, &view);
        }
        if let Some((bucket, object, version)) = page.repair_target()? {
            let job = access.read_job(&req, id).await?;
            access
                .authorize(&req, AdminResourceScope::bucket_object(bucket, object))
                .await?;
            if !job.covers(bucket, object) {
                return Err(s3_error!(InvalidArgument));
            }
            let payload = access.status(&job, true).await?;
            return owned_json_response(StatusCode::OK, &repair::project(&job, &payload, bucket, object, version)?);
        }
        if let Some((bucket, object)) = page.automatic_target()? {
            access
                .authorize(&req, AdminResourceScope::bucket_object(bucket, object))
                .await?;
            let result = automatic::read(id, bucket, object).await?;
            return owned_json_response(StatusCode::OK, &result);
        }
        let job = access.read_job(&req, id).await?;
        let scope = PageScope::new(&req, GET, &job.etag()?)?;
        let window = page.open(&scope)?;
        let payload = access.status(&job, window.needs_items()).await?;
        let result = window.render(&job, &payload, &scope)?;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[async_trait::async_trait]
impl Operation for CancelHealJobV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let access = Access::authenticate(&req, CANCEL).await?;
        let id = job_id(params)?;
        let job = access.read_job(&req, id).await?;
        let body: Cancel = read_limited_json_body(&mut req, MAX_BODY).await?;
        if !valid_etag(&body.etag) {
            return Err(s3_error!(InvalidArgument));
        }
        let key = Key::new(&access, CANCEL, request_id(body.request_id.as_deref())?);
        let binding = digest(&(id, &body.etag))?;
        with_config_object_write_lock(access.store.clone(), key.lock(), move |guard| async move {
            access.recheck(&req, CANCEL, &guard, job.scope()).await?;
            let existing = key.read(&access.store).await?;
            if let Some((record, _)) = &existing {
                record.check(access.caller(), binding)?;
                if record.state == Disposition::Accepted {
                    return Ok(());
                }
            }
            job.verify(&body.etag)?;
            let mut state = State::from_report(&access.status(&job, false).await?)?;
            if !matches!(state, State::Running | State::Cancelled) {
                return Err(s3_error!(PreconditionFailed));
            }
            let (mut claim, revision) = match existing {
                Some(pair) if state == State::Cancelled => pair,
                Some(_) => return Err(unavailable()),
                None => {
                    let claim = Claim::new(key, access.caller(), binding, None);
                    let revision = claim.save(&access.store, &guard, None).await?;
                    (claim, revision)
                }
            };
            if state == State::Running {
                access.recheck(&req, CANCEL, &guard, job.scope()).await?;
                let route = job.route(&access.app)?;
                let id = Uuid::new_v4().to_string();
                let command = Envelope::cancel(id.clone(), new_heal_control_metadata(&route)?, job.path(), job.token.to_string())
                    .map_err(|_| unavailable())?;
                submit_cluster_heal_channel_command(access.app.clone(), route, command, &id, job.token.to_string()).await?;
                // The legacy coordinator also acknowledges cleanup of an already finished task.
                // Only the original job's terminal report can confirm that cancellation won.
                state = State::from_report(&access.status(&job, false).await?)?;
            }
            claim.confirm_cancellation(state)?;
            claim.save(&access.store, &guard, Some(revision)).await?;
            Ok(())
        })
        .await
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &json!({"accepted":true,"state":"CANCELLED"}))
    }
}
