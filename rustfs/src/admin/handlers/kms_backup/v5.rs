// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Local KMS recovery. The server keeps the KEK and target directory; media
//! routes only transport the original, sealed backup with purpose-scoped IAM.

use super::*;
use crate::admin::{
    auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope},
    handlers::{
        admin_v5::{deployment_methods, etag_mismatch, read_json_body_with_validated_query, read_limited_json_body},
        artifact_v5,
        bucket_settings_v5::{authenticate_settings_request, present_request_id, present_value},
        mutation_receipt_v5::{Admission, Request},
        operation_cancel_v5::managed_operation,
        operation_claims_v5::{MAX_RECORD_BYTES, TERMINAL_RETENTION, caller_digest, write_operation_record},
        pagination_v5::parse_query,
        recovery_identity,
        upload_v5::{
            canonical_id,
            metadata::{ArchiveUploads, parse_kms_name},
            request_id, request_id_reused,
        },
    },
    runtime_sources::{AppContext, app_context_from_envelope},
};
use crate::storage::{
    helper::spawn_detached_mutation_owner,
    storage_api::{ECStore, ecstore_object::WriteCommitGuard, with_config_object_write_lock},
};
use rustfs_kms::backup::local_restore::attempt;
use rustfs_s3_types::{S3Error, s3_error};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

mod archive;
mod local;
pub(in crate::admin::handlers) use local::local_status;
mod receipt;
mod restore;
pub(in crate::admin::handlers) use receipt::read_operation;
use restore::{Abort, Apply, Preview, Restore};

pub(in crate::admin::handlers) const MAX_ARCHIVE_BYTES: usize = 64 * 1024 * 1024;
const MAX_BODY: usize = 16 * 1024;

#[derive(Clone, Copy)]
pub(in crate::admin::handlers) enum KmsBackupV5Handler {
    Backup,
    Validate,
    Restore,
    Abort,
    LocalBackup,
    LocalValidate,
    LocalRestore,
    LocalAbort,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    request_id: Option<String>,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    #[serde(default, deserialize_with = "present_value")]
    backup_id: Option<String>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(in crate::admin::handlers) struct Backup {
    pub(in crate::admin::handlers) deployment: Uuid,
    deployment_identity: String,
    backup_id: String,
    generated: bool,
    snapshot_generation: u64,
    manifest_digest: String,
    artifact_count: usize,
}

impl Backup {
    pub(in crate::admin::handlers) fn valid(&self) -> bool {
        !self.deployment.is_nil()
            && !self.deployment_identity.is_empty()
            && validated_bundle_name(&self.backup_id).is_ok()
            && self.manifest_digest.len() == 64
            && self
                .manifest_digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && self.artifact_count > 0
    }

    pub(in crate::admin::handlers) fn matches(&self, requested: Option<&str>) -> bool {
        requested == (!self.generated).then_some(self.backup_id.as_str())
    }

    pub(in crate::admin::handlers) fn view(&self, artifact: Value) -> Value {
        json!({
            "name":format!("kmsBackups/{}",self.backup_id),
            "snapshotGeneration":self.snapshot_generation.to_string(),
            "deploymentIdentity":self.deployment_identity,
            "manifestDigest":self.manifest_digest,
            "artifactCount":self.artifact_count,
            "artifact":artifact,
        })
    }
}

pub(in crate::admin) fn dependency_disabled(method: &str, disabled: &[String]) -> bool {
    let required: &[&str] = match method {
        "CreateKmsLocalRestore" => &["ValidateKmsLocalRestore", "AbortKmsLocalRestore"],
        "CreateKmsBackup" => &["GetOperation", "GetArtifact", "DownloadArtifact"],
        "ValidateKmsRestore" => &["CreateUpload", "WriteUpload", "GetUpload"],
        "CreateKmsRestore" => &[
            "CreateUpload",
            "WriteUpload",
            "GetUpload",
            "GetOperation",
            "ValidateKmsRestore",
            "AbortKmsRestore",
        ],
        "AbortKmsRestore" => &["GetOperation"],
        _ => return false,
    };
    disabled.iter().any(|entry| required.contains(&entry.as_str()))
}

pub(in crate::admin) const METHODS: [&str; 8] = [
    "CreateKmsBackup",
    "ValidateKmsRestore",
    "CreateKmsRestore",
    "AbortKmsRestore",
    "CreateKmsLocalBackup",
    "ValidateKmsLocalRestore",
    "CreateKmsLocalRestore",
    "AbortKmsLocalRestore",
];

pub(in crate::admin::handlers) fn retain_methods(req: &AdminRequest, methods: &mut Vec<&'static str>) {
    let snapshot = app_context_from_envelope(req.envelope()).map(|app| app.kms().handle().admin_snapshot(false));
    if snapshot.as_ref().is_some_and(|s| s.backend == Some(KmsBackend::Local)) {
        return;
    }
    let startup_failed = snapshot.is_some_and(|s| s.backend.is_none() && matches!(s.status, KmsServiceStatus::Error(_)));
    methods.retain(|method| {
        !METHODS.contains(method) || (startup_failed && matches!(*method, "AbortKmsRestore" | "AbortKmsLocalRestore"))
    });
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn precondition() -> S3Error {
    s3_error!(PreconditionFailed)
}

fn digest(value: &impl Serialize) -> S3Result<[u8; 32]> {
    let bytes = serde_json::to_vec(value).map_err(|_| unavailable())?;
    Ok(Sha256::digest(bytes).into())
}

fn query_id(req: &AdminRequest) -> S3Result<Uuid> {
    let query: Query = parse_query(req.uri().query())?;
    Ok(request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4))
}

fn instance(req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<Arc<AppContext>> {
    let app = app_context_from_envelope(req.envelope())
        .filter(|app| !store.id.is_nil() && Arc::ptr_eq(&app.object_store(), store))
        .ok_or_else(unavailable)?;
    recovery_identity::require_active(req, &app)?;
    Ok(app)
}

async fn context(app: &AppContext) -> S3Result<BackupContext> {
    let service_manager = app.kms().handle();
    let config = service_manager.get_config().await.ok_or_else(precondition)?;
    let deployment_identity = app
        .deployment_id()
        .get()
        .filter(|value| !value.is_empty())
        .ok_or_else(precondition)?;
    let environment = BackupEnvironment::from_env(&config).map_err(|_| precondition())?;
    let context = BackupContext {
        service_manager,
        config,
        deployment_identity,
        environment,
    };
    context.local_config().map_err(|_| precondition())?;
    Ok(context)
}

impl KmsBackupV5Handler {
    fn details(self) -> (&'static str, KmsAdminOperation) {
        match self {
            Self::Backup => ("CreateKmsBackup", KmsAdminOperation::Backup),
            Self::Validate => ("ValidateKmsRestore", KmsAdminOperation::RestoreDryRun),
            Self::Restore => ("CreateKmsRestore", KmsAdminOperation::Restore),
            Self::Abort => ("AbortKmsRestore", KmsAdminOperation::RestoreAbort),
            Self::LocalBackup => ("CreateKmsLocalBackup", KmsAdminOperation::Backup),
            Self::LocalValidate => ("ValidateKmsLocalRestore", KmsAdminOperation::RestoreDryRun),
            Self::LocalRestore => ("CreateKmsLocalRestore", KmsAdminOperation::Restore),
            Self::LocalAbort => ("AbortKmsLocalRestore", KmsAdminOperation::RestoreAbort),
        }
    }

    async fn authorize(self, req: &AdminRequest) -> S3Result<KmsAdminAudit> {
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
        let actions = match self {
            Self::Backup | Self::LocalBackup => kms_backup_actions(),
            _ => kms_restore_actions(),
        };
        let access = authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            caller,
            info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
            actions,
            AdminResourceScope::bucket_object("", ""),
        )
        .await;
        audit.gate_admin(access, self.details().1, None)?;
        Ok(audit)
    }

    async fn recheck(self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        self.authorize(req).await?;
        if !deployment_methods(req, store).await.contains(&self.details().0) {
            return Err(precondition());
        }
        Ok(())
    }
}

async fn snapshot(app: Arc<AppContext>, requested: Option<String>) -> S3Result<(Backup, Vec<u8>)> {
    let mut context = context(&app).await?;
    let manager = context.service_manager.get_manager().await.ok_or_else(precondition)?;
    // No publicly visible directory side effect before the artifact CAS.
    let scratch = tempfile::tempdir().map_err(|_| unavailable())?;
    context.environment.root = scratch.path().to_owned();
    let generated = requested.is_none();
    let response = execute_backup(&manager, &context, &KmsBackupRequest { backup_id: requested })
        .await
        .map_err(|_| unavailable())?;
    let path = scratch.path().join(&response.backup_id);
    let body = tokio::task::spawn_blocking(move || {
        let _scratch = scratch;
        archive::encode(&path)
    })
    .await
    .map_err(|_| unavailable())??;
    Ok((
        Backup {
            deployment: app.object_store().id,
            deployment_identity: response.deployment_identity,
            backup_id: response.backup_id,
            generated,
            snapshot_generation: response.snapshot_generation,
            manifest_digest: response.manifest_digest,
            artifact_count: response.artifact_count,
        },
        body,
    ))
}

async fn backup(mut req: AdminRequest, store: Arc<ECStore>, id: Uuid, input: Create) -> S3Result<AdminResponse> {
    let app = instance(&req, &store)?;
    let service = app.kms().handle();
    let _guard = service.admin_write().await;
    KmsBackupV5Handler::Backup.recheck(&req, &store).await?;
    artifact_v5::export_kms_backup(&mut req, id, input.backup_id.as_deref(), snapshot(app, input.backup_id.clone())).await
}

// A disconnected HTTP waiter must not be able to drop the outcome audit
// while the storage mutation and its durable receipt are still completing.
async fn audited_write(
    write: impl Future<Output = S3Result<AdminResponse>> + Send + 'static,
    finish: impl FnOnce(Option<&'static str>) + Send + 'static,
) -> S3Result<AdminResponse> {
    spawn_detached_mutation_owner(async move {
        let result = write.await;
        finish(result.as_ref().err().map(|_| "operation_failed"));
        result
    })
    .await
    .map_err(|_| unavailable())?
}

async fn run_restore(
    mut req: AdminRequest,
    store: Arc<ECStore>,
    restore: Restore,
    finish: impl FnOnce(Option<&'static str>) + Send + 'static,
) -> S3Result<AdminResponse> {
    let uploads = ArchiveUploads::kms_restore(&mut req).await?;
    if !Arc::ptr_eq(&store, uploads.store()) {
        return Err(unavailable());
    }

    spawn_detached_mutation_owner(async move {
        let response = with_config_object_write_lock(store, uploads.lock(), move |guard| restore.run(req, uploads, guard))
            .await
            .unwrap_or_else(|_| Err(unavailable()));
        let failed = match &response {
            Err(_) => true,
            Ok(value) => value["metadata"]["state"].as_str().is_some_and(|state| state != "SUCCEEDED"),
        };
        finish(failed.then_some("operation_failed"));
        owned_json_response(StatusCode::OK, &response?)
    })
    .await
    .map_err(|_| unavailable())?
}

#[async_trait::async_trait]
impl Operation for KmsBackupV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let audit = self.authorize(&req).await?;
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        let operation = self.details().1;
        let finish = move |class| audit.finish_with_class(operation, class);
        match self {
            Self::LocalValidate => {
                let input = read_limited_json_body(&mut req, MAX_BODY).await?;
                let result = local::validate(req, store, input).await;
                finish(result.as_ref().err().map(|_| "operation_failed"));
                result
            }
            Self::LocalBackup => {
                let id = local::request_key(&req)?;
                let input = read_json_body_with_validated_query(&mut req, MAX_BODY).await?;
                audited_write(local::Edit::Backup(input).submit(req, store, id), finish).await
            }
            Self::LocalRestore => {
                let id = local::request_key(&req)?;
                let input = read_json_body_with_validated_query(&mut req, MAX_BODY).await?;
                audited_write(local::Edit::Restore(input).submit(req, store, id), finish).await
            }
            Self::LocalAbort => {
                let id = local::request_key(&req)?;
                let input = read_json_body_with_validated_query(&mut req, MAX_BODY).await?;
                audited_write(local::Edit::Abort(input).submit(req, store, id), finish).await
            }
            Self::Backup => {
                let id = query_id(&req)?;
                let input: Create = if req.body_is_known_empty() {
                    Create::default()
                } else {
                    read_json_body_with_validated_query(&mut req, MAX_BODY).await?
                };
                if let Some(name) = &input.backup_id {
                    validated_bundle_name(name).map_err(|_| invalid())?;
                }
                audited_write(backup(req, store, id, input), finish).await
            }
            Self::Validate => {
                let preview: Preview = read_limited_json_body(&mut req, MAX_BODY).await?;
                run_restore(req, store, Restore::Validate(preview), finish).await
            }
            Self::Restore => {
                let id = query_id(&req)?;
                let apply: Apply = read_json_body_with_validated_query(&mut req, MAX_BODY).await?;
                run_restore(req, store, Restore::Apply(id, apply), finish).await
            }
            Self::Abort => {
                let id = params.get("restore").and_then(canonical_id).ok_or_else(invalid)?;
                let input = read_limited_json_body::<Abort>(&mut req, MAX_BODY).await?;
                audited_write(input.run(req, store, id), finish).await
            }
        }
    }
}
