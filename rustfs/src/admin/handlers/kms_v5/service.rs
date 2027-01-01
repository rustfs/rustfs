// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! KMS service controls. A service revision identifies a publication, not
//! its underlying configuration. No control returns configuration contents.

use super::{
    AdminRequest, AdminResourceScope, AdminResponse, KmsAdminAudit, KmsAdminOperation, KmsAdminSnapshot, KmsServiceStatus,
    Operation, app_context_from_envelope, authenticate_settings_request,
    authorize_authenticated_admin_envelope_with_context_and_scope, etag, keys::valid_id, metadata::revision, publication,
    write::reply,
};
use crate::admin::handlers::mutation_v5::present_request_id;
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body, single_node_deployment},
    bucket_settings_v5::present_value,
    kms_dynamic::{kms_config_is_unchanged, load_kms_config_from_store, reload_v5::Coordinator},
    mutation_receipt_v5::{Admission, Request},
    recovery_identity,
    upload_v5::canonical_id,
};
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::ECStore;
use matchit::Params;
use rustfs_kms::{KmsError, KmsServiceManager, service_manager::KmsAdminWriteGuard};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::admin::handlers) enum KmsServiceV5Handler {
    Start,
    Stop,
    Reload,
    ClearCache,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Input {
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    force: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    etag: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    key: Option<String>,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

impl Input {
    fn validate(&mut self, method: KmsServiceV5Handler) -> S3Result<()> {
        use KmsServiceV5Handler::*;
        let restart = self.force == Some(true);
        if self.force.is_some() && method != Start
            || restart && self.request_id.is_none()
            || (matches!(method, Stop | Reload) || restart) != self.etag.is_some()
            || self.key.as_deref().is_some_and(|id| method != ClearCache || !valid_id(id))
        {
            return Err(invalid());
        }
        if let Some(token) = &self.etag {
            revision(token)?;
        }
        if method == Reload && self.request_id.is_none() {
            self.request_id = Some(Uuid::new_v4().to_string());
        }
        Ok(())
    }

    fn request(&self, req: &AdminRequest, handler: KmsServiceV5Handler) -> S3Result<Request> {
        Request::new(req, handler.details().0, self.request_id.as_deref(), self)
    }

    fn reload_name(&self) -> S3Result<String> {
        let id = self.request_id.as_deref().ok_or_else(invalid)?;
        let token = self.etag.as_deref().ok_or_else(invalid)?;
        Ok(format!("operations/reload-kms-{id}-{}", token.trim_matches('"')))
    }

    // The opaque service revision lets GetOperation recover the original
    // request binding without enumerating receipts or exposing configuration.
    fn from_reload_name(raw: &str) -> S3Result<Self> {
        let (id, digest) = raw.rsplit_once('-').ok_or_else(invalid)?;
        if canonical_id(id).is_none() || digest.len() != 64 {
            return Err(invalid());
        }
        let mut input = Self {
            force: None,
            etag: Some(format!("\"{digest}\"")),
            key: None,
            request_id: Some(id.to_owned()),
        };
        input.validate(KmsServiceV5Handler::Reload)?;
        Ok(input)
    }
}

impl KmsServiceV5Handler {
    fn details(self) -> (&'static str, KmsAdminOperation) {
        match self {
            Self::Start => ("StartKms", KmsAdminOperation::Start),
            Self::Stop => ("StopKms", KmsAdminOperation::Stop),
            Self::Reload => ("ReloadKms", KmsAdminOperation::Reload),
            Self::ClearCache => ("ClearKmsCache", KmsAdminOperation::ClearCache),
        }
    }

    async fn authorize(self, req: &AdminRequest, key: Option<&str>) -> S3Result<KmsAdminAudit> {
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
        let (action, scope) = match self {
            Self::ClearCache => (
                KmsAction::ClearCacheAction,
                key.map_or_else(AdminResourceScope::all_kms_keys, AdminResourceScope::kms_key),
            ),
            _ => (KmsAction::ServiceControlAction, AdminResourceScope::bucket_object("", "")),
        };
        let access = authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            caller,
            info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
            vec![Action::KmsAction(action)],
            scope,
        )
        .await;
        audit.gate_admin(access, self.details().1, key)?;
        Ok(audit)
    }

    fn preflight(self, input: &Input, snapshot: &KmsAdminSnapshot) -> S3Result<()> {
        if input.etag.as_ref().is_some_and(|current| *current != etag(snapshot.revision)) {
            return Err(etag_mismatch());
        }
        let ready = match self {
            Self::Start if input.force == Some(true) => {
                snapshot.status == KmsServiceStatus::Running && snapshot.service.is_some()
            }
            Self::Start => snapshot.backend.is_some() && snapshot.service.is_none(),
            Self::Stop | Self::ClearCache => snapshot.status == KmsServiceStatus::Running && snapshot.service.is_some(),
            Self::Reload => true,
        };
        if !ready {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(())
    }

    async fn perform(self, req: AdminRequest, store: Arc<ECStore>, input: Input, request: Request) -> S3Result<Value> {
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        if !Arc::ptr_eq(&app.object_store(), &store) {
            return Err(unavailable());
        }
        // A completed receipt belongs to the original caller and input, even
        // when a retry reaches another member or the service has restarted.
        if self == Self::Reload
            && let Some(saved) = request.lookup(&store).await?
        {
            return Ok(saved);
        }
        let _topology = if self == Self::Reload {
            Some(store.try_pin_topology().ok_or_else(unavailable)?)
        } else {
            None
        };
        let coordinator = if self == Self::Reload && !single_node_deployment(&store) {
            Some(Coordinator::acquire(&store).await.ok_or_else(unavailable)?)
        } else {
            None
        };
        let service = app.kms().handle();
        let mut guard = service.admin_write().await;
        let audit = self.authorize(&req, input.key.as_deref()).await?;
        let (name, operation) = self.details();
        if !deployment_methods(&req, &store).await.contains(&name)
            || coordinator.as_ref().is_some_and(|owner| !owner.current(&store))
        {
            audit.finish_with_class(operation, Some("service_unavailable"));
            return Err(s3_error!(PreconditionFailed));
        }
        if let Some(saved) = request.lookup(&store).await? {
            return Ok(saved);
        }
        let snapshot = guard.admin_snapshot(false);
        self.preflight(&input, &snapshot)
            .inspect_err(|_| audit.finish_with_class(operation, Some("invalid_operation")))?;
        let permit = match request.begin(&store).await? {
            Admission::Replay(saved) => return Ok(saved),
            Admission::Fresh(permit) => permit,
        };
        let mut revision = None;
        let result = match self {
            Self::Start if input.force == Some(true) => guard.restart().await,
            Self::Start => guard.start().await,
            Self::Stop => guard.stop().await,
            Self::Reload => match &coordinator {
                Some(owner) => owner
                    .reload(&store, &mut guard, &service)
                    .await
                    .map(|applied| revision = applied),
                None => reload(&mut guard, &service, &snapshot, store.clone()).await,
            },
            Self::ClearCache => guard.clear_cache(input.key.as_deref()).await,
        };
        let published = guard.admin_snapshot(false);
        drop(guard);
        let confirmed = match (&coordinator, revision) {
            (Some(owner), Some(revision)) => owner.confirm(&app, &store, revision, published.revision).await,
            (Some(_), None) => false,
            (None, _) => true,
        };
        if result.is_ok() && !confirmed {
            audit.finish_with_class(operation, Some("publication_unconfirmed"));
        } else {
            audit.finish(operation, input.key.as_deref(), result.as_ref().err());
        }
        let value = match self {
            Self::Reload => reload_operation(&input, &published, result, confirmed)?,
            _ => match result {
                Ok(()) if self == Self::ClearCache => json!({"accepted":true,"state":"CLEARED"}),
                Ok(()) => publication(&published),
                Err(KmsError::InvalidOperation { .. } | KmsError::UnsupportedCapability { .. }) => {
                    json!({"rejection":"FAILED_PRECONDITION"})
                }
                Err(_) => json!({"rejection":"UNAVAILABLE"}),
            },
        };
        permit.finish(&value).await?;
        Ok(value)
    }
}

async fn reload(
    guard: &mut KmsAdminWriteGuard<'_>,
    manager: &KmsServiceManager,
    before: &KmsAdminSnapshot,
    store: Arc<ECStore>,
) -> Result<(), KmsError> {
    let config = load_kms_config_from_store(store)
        .await
        .map_err(|_| KmsError::backend_error("persisted KMS configuration unavailable"))?
        .ok_or_else(|| KmsError::invalid_operation("no persisted KMS configuration"))?;
    if manager
        .get_config()
        .await
        .is_some_and(|current| kms_config_is_unchanged(&current, &config))
    {
        return if before.status == KmsServiceStatus::Running {
            Ok(())
        } else {
            guard.start().await
        };
    }
    guard.reload(config).await
}

fn reload_operation(
    input: &Input,
    snapshot: &KmsAdminSnapshot,
    result: Result<(), KmsError>,
    confirmed: bool,
) -> S3Result<Value> {
    let state = match (&result, confirmed) {
        (Err(_), _) => "FAILED",
        (Ok(()), true) => "SUCCEEDED",
        (Ok(()), false) => "PARTIAL",
    };
    let mut value = json!({
        "name":input.reload_name()?,
        "done":true,
        "metadata":{"target":"kms","state":state,
          "resultsAvailable":false,"cancelable":false}
    });
    match result {
        Ok(()) => value["response"] = publication(snapshot),
        Err(error) => {
            let code = match error {
                KmsError::InvalidOperation { .. } | KmsError::ConfigurationError { .. } | KmsError::ValidationError { .. } => 9,
                _ => 14,
            };
            value["error"] = json!({"code":code,"message":"KMS reload was not applied","details":[]});
        }
    }
    Ok(value)
}

#[async_trait::async_trait]
impl Operation for KmsServiceV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        if req.uri().query().is_some_and(|v| !v.is_empty()) {
            return Err(invalid());
        }
        let mut input: Input = if req.body_is_known_empty() {
            Input::default()
        } else {
            read_limited_json_body(&mut req, 16 * 1024).await?
        };
        input.validate(*self)?;
        self.authorize(&req, input.key.as_deref()).await?;
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        let request = input.request(&req, *self)?;
        let result = spawn_detached_mutation_owner(self.perform(req, store, input, request))
            .await
            .map_err(|_| unavailable())??;
        reply(result)
    }
}

pub(in crate::admin::handlers) async fn get_reload(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    name: &str,
) -> S3Result<Option<Value>> {
    let Some(raw) = name.strip_prefix("reload-kms-") else { return Ok(None) };
    if !req.body_is_known_empty() {
        return Err(invalid());
    }
    let input = Input::from_reload_name(raw)?;
    let handler = KmsServiceV5Handler::Reload;
    handler.authorize(req, None).await?;
    let request = input.request(req, handler)?;
    match request.lookup(store).await {
        Ok(Some(value)) if value["name"] != input.reload_name()? => Err(unavailable()),
        Err(error) if error.code().as_str() == "RequestIdReused" => Ok(None),
        other => other,
    }
}

#[cfg(test)]
mod tests;
