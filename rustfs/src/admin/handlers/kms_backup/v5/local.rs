// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Recovery from a named bundle already on this server. The upload and
//! artifact APIs use separate recovery identities and never own these files.

use super::*;

mod views;

#[cfg(test)]
mod tests;

pub(in crate::admin::handlers) async fn local_status(req: &AdminRequest, app: &Arc<AppContext>) -> S3Result<Value> {
    let store = app.object_store();
    recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
    recovery_identity::require_active(req, app)?;
    if !deployment_methods(req, &store).await.contains(&"GetKmsLocalBackupStatus") {
        return Err(precondition());
    }
    let manager = app.kms().handle();
    let _guard = manager.admin_write().await;
    recovery_identity::require_active(req, app)?;
    let status = backup_status_for(Some(manager.clone()), app.deployment_id().get()).await;
    Ok(views::status(status))
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Preview {
    bundle: String,
    #[serde(default, deserialize_with = "present_value")]
    observed_generation: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Apply {
    bundle: String,
    #[serde(default, deserialize_with = "present_value")]
    observed_generation: Option<String>,
    confirm_backup_id: String,
    confirm_conflict_policy: RestoreConflictPolicy,
    plan_id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Abort {
    confirm_target_key_dir: String,
}

impl Apply {
    fn validate(&self) -> S3Result<()> {
        validated_bundle_name(&self.confirm_backup_id).map_err(|_| invalid())?;
        if self.confirm_conflict_policy != RestoreConflictPolicy::RestoreIntoEmptyTarget
            || self.plan_id.len() != 64
            || !self.plan_id.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(invalid());
        }
        Ok(())
    }
}

impl Preview {
    fn request(&self) -> S3Result<KmsRestoreDryRunRequest> {
        validated_bundle_name(&self.bundle).map_err(|_| invalid())?;
        Ok(KmsRestoreDryRunRequest {
            bundle: self.bundle.clone(),
            observed_generation: self.observed_generation.as_deref().map(restore::generation).transpose()?,
        })
    }
}

struct Plan {
    id: String,
    manifest: String,
}

// A preview may run online followed by a deliberate stop. Bind to the
// deployment, caller, local target and verified contents, never to the
// transient running/stopped state or to a browser-supplied path.
async fn preview(
    req: &AdminRequest,
    context: &BackupContext,
    input: &KmsRestoreDryRunRequest,
) -> S3Result<(KmsRestoreDryRunResponse, Option<Plan>)> {
    let bundle = context.bundle_dir(&input.bundle).map_err(|_| invalid())?;
    let before = read_local_bundle_manifest(&bundle).await.ok();
    let value = execute_restore_dry_run(context, input).await.map_err(|_| unavailable())?;
    if !value.report.restore_permitted() {
        return Ok((value, None));
    }
    let manifest = read_local_bundle_manifest(&bundle).await.map_err(|_| precondition())?;
    if manifest.backup_id != value.report.backup_id
        || before.is_none_or(|first| first.manifest_digest != manifest.manifest_digest)
    {
        return Err(precondition());
    }
    let id = faster_hex::hex_string(&digest(&(
        "kms-local-restore.v1",
        &context.deployment_identity,
        caller_digest(req)?,
        &bundle,
        &manifest.manifest_digest.hex,
        &context.environment.kek_id,
        context.environment.kek_version,
        SanitizedKmsConfig::from_config(&context.config),
        input.observed_generation,
    ))?);
    Ok((
        value,
        Some(Plan {
            id,
            manifest: manifest.manifest_digest.hex,
        }),
    ))
}

#[derive(Serialize)]
pub(super) enum Edit {
    Backup(Create),
    Restore(Apply),
    Abort(Abort),
}

impl Edit {
    pub(super) async fn submit(self, req: AdminRequest, store: Arc<ECStore>, id: String) -> S3Result<AdminResponse> {
        let handler = match &self {
            Self::Backup(input) => {
                if let Some(name) = &input.backup_id {
                    validated_bundle_name(name).map_err(|_| invalid())?;
                }
                KmsBackupV5Handler::LocalBackup
            }
            Self::Restore(input) => {
                input.validate()?;
                KmsBackupV5Handler::LocalRestore
            }
            Self::Abort(input) => {
                if input.confirm_target_key_dir.is_empty() {
                    return Err(invalid());
                }
                KmsBackupV5Handler::LocalAbort
            }
        };
        let request = Request::new(&req, handler.details().0, Some(&id), &self)?;
        let saved = self.run(req, store, request, handler).await?;
        owned_json_response(StatusCode::OK, &saved)
    }

    async fn run(self, req: AdminRequest, store: Arc<ECStore>, request: Request, handler: KmsBackupV5Handler) -> S3Result<Value> {
        let app = instance(&req, &store)?;
        let service = app.kms().handle();
        let _guard = service.admin_write().await;
        handler.recheck(&req, &store).await?;
        recovery_identity::require_active(&req, &app)?;
        if let Some(saved) = request.lookup(&store).await? {
            return replay(saved);
        }
        match self {
            Self::Backup(input) => {
                let context = context(&app).await?;
                let manager = service.get_manager().await.ok_or_else(precondition)?;
                let export = KmsBackupRequest {
                    backup_id: input.backup_id,
                };
                commit(request, &store, async {
                    execute_backup(&manager, &context, &export)
                        .await
                        .map(views::backup)
                        .map_err(|_| precondition())
                })
                .await
            }
            Self::Restore(input) => {
                let target = restore::Target::current(&app).await?;
                let context = context(&app).await?;
                let read = Preview {
                    bundle: input.bundle,
                    observed_generation: input.observed_generation,
                }
                .request()?;
                let (value, plan) = preview(&req, &context, &read).await?;
                let plan = plan.ok_or_else(precondition)?;
                if plan.id != input.plan_id || value.report.backup_id != input.confirm_backup_id {
                    return Err(etag_mismatch());
                }
                let restore = restore_request_for(
                    &context,
                    context.bundle_dir(&read.bundle).map_err(|_| invalid())?,
                    read.observed_generation,
                    input.confirm_conflict_policy,
                )
                .map_err(|_| precondition())?;
                if target.directory != restore.target_key_dir {
                    return Err(precondition());
                }
                // The check above can read a large bundle. Confirm access again
                // before admitting the mutation and publishing any staged file.
                handler.recheck(&req, &store).await?;
                recovery_identity::require_active(&req, &app)?;
                commit(request, &store, async {
                    attempt::restore_local(&context.environment.kek, &restore, &plan.manifest)
                        .await
                        .map(views::restored)
                        .map_err(|_| precondition())
                })
                .await
            }
            Self::Abort(input) => {
                let target = restore::Target::current(&app).await?;
                if target.directory.to_str() != Some(input.confirm_target_key_dir.as_str()) {
                    return Err(precondition());
                }
                commit(request, &store, async {
                    attempt::abort_local(&target.directory).await.map_err(|_| precondition())?;
                    Ok(json!({"targetKeyDir":input.confirm_target_key_dir, "aborted":true}))
                })
                .await
            }
        }
    }
}

fn replay(value: Value) -> S3Result<Value> {
    if value.get("rejected").is_some() {
        Err(precondition())
    } else {
        Ok(value)
    }
}

async fn commit(request: Request, store: &Arc<ECStore>, write: impl Future<Output = S3Result<Value>>) -> S3Result<Value> {
    let permit = match request.begin(store).await? {
        Admission::Replay(value) => return replay(value),
        Admission::Fresh(permit) => permit,
    };
    let result = write.await;
    let value = result.unwrap_or_else(|_| json!({"rejected":true}));
    permit.finish(&value).await?;
    replay(value)
}

pub(super) fn request_key(req: &AdminRequest) -> S3Result<String> {
    let query: Query = parse_query(req.uri().query())?;
    let id = query.request_id.ok_or_else(invalid)?;
    request_id(Some(&id))?;
    Ok(id)
}

pub(super) async fn validate(req: AdminRequest, store: Arc<ECStore>, input: Preview) -> S3Result<AdminResponse> {
    let read = input.request()?;
    let app = instance(&req, &store)?;
    let service = app.kms().handle();
    let _guard = service.admin_write().await;
    KmsBackupV5Handler::LocalValidate.recheck(&req, &store).await?;
    recovery_identity::require_active(&req, &app)?;
    let context = context(&app).await?;
    let (value, plan) = preview(&req, &context, &read).await?;
    owned_json_response(StatusCode::OK, &views::preview(value, plan))
}
