// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Replace provider settings only under a checked service revision. Receipts
//! bind the original request before inheriting secrets and store only public state.

use super::{
    AdminRequest, AdminResourceScope, AdminResponse, KmsAdminAudit, KmsAdminOperation, Operation, app_context_from_envelope,
    authenticate_settings_request, authorize_authenticated_admin_envelope_with_context_and_scope, etag,
    metadata::revision,
    publication,
    write::{refusal, reply},
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body},
    kms_dynamic::{default_key::ConfigurationWrite, prepare_configuration},
    mutation_receipt_v5::{Admission, Request},
    recovery_identity,
    upload_v5::canonical_id,
};
use crate::storage::{helper::spawn_detached_mutation_owner, storage_api::ECStore};
use matchit::Params;
use rustfs_kms::{ConfigureKmsRequest, KmsError};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::admin::handlers) enum KmsConfigurationV5Handler {
    Configure,
    Reconfigure,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Input {
    configuration: ConfigureKmsRequest,
    etag: String,
    request_id: String,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

impl Input {
    fn validate(&self) -> S3Result<()> {
        revision(&self.etag)?;
        if canonical_id(&self.request_id).is_none() {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }
}

impl KmsConfigurationV5Handler {
    fn details(self) -> (&'static str, KmsAdminOperation) {
        match self {
            Self::Configure => ("ConfigureKms", KmsAdminOperation::Configure),
            Self::Reconfigure => ("ReconfigureKms", KmsAdminOperation::Reconfigure),
        }
    }

    async fn authorize(self, req: &AdminRequest) -> S3Result<KmsAdminAudit> {
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
        let access = authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            caller,
            info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
            vec![Action::KmsAction(KmsAction::ConfigureAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await;
        audit.gate_admin(access, self.details().1, None)?;
        Ok(audit)
    }

    async fn perform(self, req: AdminRequest, store: Arc<ECStore>, input: Input, request: Request) -> S3Result<Value> {
        let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        if !Arc::ptr_eq(&app.object_store(), &store) {
            return Err(unavailable());
        }
        let service = app.kms().handle();
        let mut guard = service.admin_write().await;
        let audit = self.authorize(&req).await?;
        let (name, operation) = self.details();
        if !deployment_methods(&req, &store).await.contains(&name) {
            audit.finish_with_class(operation, Some("service_unavailable"));
            return Err(s3_error!(PreconditionFailed));
        }
        if let Some(saved) = request.lookup(&store).await? {
            return Ok(saved);
        }
        let snapshot = guard.admin_snapshot(false);
        if input.etag != etag(snapshot.revision) {
            audit.finish_with_class(operation, Some("invalid_operation"));
            return Err(etag_mismatch());
        }
        if self == Self::Configure && snapshot.service.is_some() {
            audit.finish_with_class(operation, Some("invalid_operation"));
            return Err(s3_error!(PreconditionFailed));
        }
        let existing = service.get_config().await;
        let config = prepare_configuration(input.configuration, existing.as_ref())
            .inspect_err(|_| audit.finish_with_class(operation, Some("invalid_operation")))?;
        let write = ConfigurationWrite::prepare(store.clone(), existing.as_ref())
            .await
            .inspect_err(|_| audit.finish_with_class(operation, Some("invalid_operation")))?;
        let permit = match request.begin(&store).await? {
            Admission::Replay(saved) => return Ok(saved),
            Admission::Fresh(permit) => permit,
        };
        let result = guard
            .configure_with_persistence(config.clone(), self == Self::Reconfigure, || write.persist(config))
            .await;
        let published = guard.admin_snapshot(false);
        drop(guard);
        audit.finish(operation, None, result.as_ref().err());
        let value = match result {
            Ok(()) => publication(&published),
            Err(KmsError::ConfigurationError { .. }) => json!({"rejection":"FAILED_PRECONDITION"}),
            Err(err) => refusal(&err)?,
        };
        permit.finish(&value).await?;
        Ok(value)
    }
}

#[async_trait::async_trait]
impl Operation for KmsConfigurationV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        self.authorize(&req).await?;
        let input: Input = read_limited_json_body(&mut req, 64 * 1024).await?;
        input.validate()?;
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        let request = Request::new(&req, self.details().0, Some(&input.request_id), &input)?;
        let result = spawn_detached_mutation_owner(self.perform(req, store, input, request))
            .await
            .map_err(|_| unavailable())??;
        reply(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use uuid::Uuid;

    fn body(configuration: Value) -> Value {
        json!({"configuration":configuration,"requestId":Uuid::new_v4(),"etag":etag(Uuid::new_v4())})
    }

    #[test]
    fn accepts_only_typed_provider_settings_and_explicit_concurrency_fields() {
        for provider in ["VaultKV2", "VaultTransit"] {
            let mut value =
                body(json!({"backend_type":provider,"address":"https://vault.example","auth_method":{"Token":{"token":""}}}));
            let input: Input = serde_json::from_value(value.clone()).expect("valid Vault settings");
            input.validate().expect("canonical revision and request");
            assert!(
                prepare_configuration(input.configuration, None).is_err(),
                "blank token requires a matching existing configuration"
            );
            value["configuration"]["auth_method"]["Token"]["unknown"] = json!(true);
            assert!(serde_json::from_value::<Input>(value).is_err());
        }
        let mut value = body(json!({"backend_type":"Local","key_dir":"keys"}));
        for field in ["requestId", "etag", "configuration"] {
            let mut missing = value.clone();
            missing.as_object_mut().expect("object").remove(field);
            assert!(serde_json::from_value::<Input>(missing).is_err());
        }
        value["force"] = json!(true);
        assert!(serde_json::from_value::<Input>(value).is_err());
    }

    #[test]
    fn aws_configuration_uses_ambient_credentials_and_static_keys_are_rejected() {
        let aws: Input =
            serde_json::from_value(body(json!({"backend_type":"AWS","region":"us-east-1"}))).expect("valid AWS request");
        let cfg = prepare_configuration(aws.configuration, None).expect("AWS region");
        assert_eq!(cfg.backend, rustfs_kms::KmsBackend::Aws);
        let static_input: Input =
            serde_json::from_value(body(json!({"backend_type":"Static","key_id":"id","secret_key":"fixture"})))
                .expect("typed Static request");
        assert!(prepare_configuration(static_input.configuration, None).is_err());
    }

    #[tokio::test]
    async fn configuration_must_persist_before_publication_and_reject_stale_updates() {
        let manager = rustfs_kms::KmsServiceManager::new();
        let mut guard = manager.admin_write().await;
        let before = guard.admin_snapshot(false);
        let keys = tempfile::tempdir().expect("temporary Local key directory");
        let candidate = rustfs_kms::KmsConfig::local(keys.path().to_owned()).with_insecure_development_defaults();
        candidate.validate().expect("valid Local configuration");
        let failed = guard
            .configure_with_persistence(candidate.clone(), false, || async { Err(KmsError::backend_error("persistence failed")) })
            .await;
        assert!(matches!(failed, Err(KmsError::BackendError { .. })));
        assert_eq!(before.revision, guard.admin_snapshot(false).revision);
        guard
            .configure_with_persistence(candidate, false, || async { Ok(()) })
            .await
            .expect("persist configuration");
        let after = guard.admin_snapshot(false);
        assert_ne!(before.revision, after.revision);
        assert_eq!(publication(&after)["state"], "CONFIGURED");
        assert!(publication(&after).get("configuration").is_none());
    }

    proptest! {
        #[test]
        fn malformed_revision_or_request_id_cannot_authorize_a_write(raw in ".{0,80}") {
            let mut input:Input=serde_json::from_value(body(json!({"backend_type":"Local","key_dir":"keys"}))).expect("typed request");
            input.request_id=raw.clone();
            prop_assert_eq!(input.validate().is_ok(),canonical_id(&raw).is_some());
            input.request_id=Uuid::new_v4().to_string();
            input.etag=raw.clone();
            prop_assert_eq!(input.validate().is_ok(),revision(&raw).is_ok());
        }
    }
}
