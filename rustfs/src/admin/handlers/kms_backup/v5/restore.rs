// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::kms_dynamic::load_kms_config_from_store;
use crate::admin::handlers::mutation_v5::present_request_id;
use receipt::{Outcome, Receipt};
use rustfs_s3_types::s3_error;

const EMPTY: &str = "RESTORE_INTO_EMPTY_TARGET";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Preview {
    upload: String,
    #[serde(default, deserialize_with = "present_value")]
    observed_generation: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Apply {
    upload: String,
    plan_id: String,
    observed_generation: String,
    confirm_backup_id: String,
    confirm_conflict_policy: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Abort {
    confirm_target_key_dir: String,
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

pub(super) enum Restore {
    Validate(Preview),
    Apply(Uuid, Apply),
}

pub(super) struct Target {
    pub(super) directory: PathBuf,
    pub(super) identity: [u8; 32],
    pub(super) revision: Uuid,
}

impl Target {
    /// A restart during cutover may leave the manager in error before it
    /// publishes a configuration. The persisted target is authoritative for
    /// identifying an interrupted operation; no key material is needed here.
    pub(super) async fn current(app: &AppContext) -> S3Result<Self> {
        let manager = app.kms().handle();
        let snapshot = manager.admin_snapshot(false);
        if snapshot.service.is_some() || snapshot.status == KmsServiceStatus::Running || snapshot.revision.is_nil() {
            return Err(precondition());
        }
        let config = match manager.get_config().await {
            Some(config) => config,
            None if matches!(snapshot.status, KmsServiceStatus::Error(_)) => load_kms_config_from_store(app.object_store())
                .await
                .map_err(|_| unavailable())?
                .ok_or_else(precondition)?,
            _ => return Err(precondition()),
        };
        let BackendConfig::Local(local) = config.backend_config else {
            return Err(precondition());
        };
        let deployment = app
            .deployment_id()
            .get()
            .filter(|id| !id.is_empty())
            .ok_or_else(precondition)?;
        Ok(Self {
            identity: digest(&(deployment, &local.key_dir))?,
            directory: local.key_dir,
            revision: snapshot.revision,
        })
    }
}

pub(super) fn generation(value: &str) -> S3Result<u64> {
    value
        .parse::<u64>()
        .ok()
        .filter(|n| n.to_string() == value)
        .ok_or_else(invalid)
}

fn refused(restore: &Restore, reason: &str) -> S3Result<Value> {
    if matches!(restore, Restore::Apply(..)) {
        return Err(precondition());
    }
    Ok(json!({"valid":false,"issues":[{"field":"upload","reason":reason}]}))
}

impl Restore {
    pub(super) async fn run(self, mut req: AdminRequest, uploads: ArchiveUploads, guard: WriteCommitGuard) -> S3Result<Value> {
        let store = uploads.store();
        let app = instance(&req, store)?;
        let service = app.kms().handle();
        let _guard = service.admin_write().await;
        let owner = caller_digest(&req)?;
        let (name, observed) = match &self {
            Self::Validate(body) => {
                KmsBackupV5Handler::Validate.recheck(&req, store).await?;
                (&body.upload, body.observed_generation.as_deref().map(generation).transpose()?)
            }
            Self::Apply(id, body) => {
                KmsBackupV5Handler::Restore.recheck(&req, store).await?;
                // A replay must also work once the archive has been consumed.
                if let Some((saved, _)) = Receipt::load(store, owner, *id).await? {
                    saved.matches(digest(body)?)?;
                    return saved.operation(&app).await;
                }
                if body.confirm_conflict_policy != EMPTY {
                    return Err(invalid());
                }
                validated_bundle_name(&body.confirm_backup_id).map_err(|_| invalid())?;
                (&body.upload, Some(generation(&body.observed_generation)?))
            }
        };
        let id = parse_kms_name(name)?;
        let archive = uploads.read(&mut req, id).await?;
        let context = context(&app).await?;
        let body = archive.body;
        let bundle = match tokio::task::spawn_blocking(move || archive::decode(&body))
            .await
            .map_err(|_| unavailable())?
        {
            Ok(bundle) => bundle,
            Err(error) if error.code().as_str() == "InvalidArgument" => return refused(&self, "INVALID_KMS_BACKUP"),
            Err(error) => return Err(error),
        };
        let manifest = &bundle.manifest;
        let observed = observed.unwrap_or(manifest.snapshot_generation);
        let request = restore_request_for(
            &context,
            bundle.directory.path().to_owned(),
            Some(observed),
            RestoreConflictPolicy::RestoreIntoEmptyTarget,
        )
        .map_err(|_| precondition())?;
        let report = dry_run_local_restore(&context.environment.kek, &request)
            .await
            .map_err(|_| precondition())?;
        if !report.restore_permitted() {
            return refused(&self, "KMS_RESTORE_CONFLICT");
        }
        let target = match Target::current(&app).await {
            Ok(target) => target,
            Err(error) if error.code().as_str() == "PreconditionFailed" => return refused(&self, "KMS_RESTORE_NOT_READY"),
            Err(error) => return Err(error),
        };
        if target.directory != request.target_key_dir
            || !attempt::empty_target(&target.directory).await.map_err(|_| unavailable())?
        {
            return refused(&self, "KMS_RESTORE_TARGET_NOT_EMPTY");
        }
        // No durable plan or target write during preview. A fresh application
        // repeats every check and recomputes the binding under both guards.
        let plan = faster_hex::hex_string(&digest(&(
            "kms-restore.v1",
            store.id,
            owner,
            id,
            archive.revision,
            &archive.digest,
            &manifest.manifest_digest.hex,
            observed,
            target.identity,
            target.revision,
            EMPTY,
        ))?);
        if guard.is_lock_lost() || archive.expires <= OffsetDateTime::now_utc() {
            return Err(unavailable());
        }
        let Self::Apply(job, apply) = self else {
            return Ok(json!({
                "valid":true,"issues":[],"planId":plan,"expireTime":archive.expires.format(&Rfc3339).map_err(|_| unavailable())?,
                "changes":[
                    {"field":"confirmBackupId","reason":"BACKUP_ID","message":manifest.backup_id},
                    {"field":"observedGeneration","reason":"OBSERVED_GENERATION","message":observed.to_string()},
                    {"field":"confirmConflictPolicy","reason":"CONFLICT_POLICY","message":EMPTY}
                ]
            }));
        };
        if apply.confirm_backup_id != manifest.backup_id || apply.plan_id != plan {
            return Err(etag_mismatch());
        }
        recovery_identity::require_active(&req, &app)?;
        KmsBackupV5Handler::Restore.recheck(&req, store).await?;
        let mut receipt = Receipt::new(
            store.id,
            owner,
            job,
            digest(&apply)?,
            target.identity,
            manifest.manifest_digest.hex.clone(),
        );
        let revision = receipt.admit(store).await?;
        if let Err(error) = uploads.consume(&mut req, id, archive.revision).await {
            receipt.finish(store, revision, Outcome::Failed).await?;
            return Err(error);
        }
        if guard.is_lock_lost() {
            receipt.finish(store, revision, Outcome::Failed).await?;
            return Err(unavailable());
        }
        let outcome = match attempt::start(&context.environment.kek, &request, receipt.attempt).await {
            Ok(_) => Outcome::Completed,
            Err(_) if receipt.can_abort(&target).await? => Outcome::Incomplete,
            Err(_) => Outcome::Failed,
        };
        receipt.finish(store, revision, outcome).await?;
        receipt.operation(&app).await
    }
}

impl Abort {
    pub(super) async fn run(self, req: AdminRequest, store: Arc<ECStore>, id: Uuid) -> S3Result<AdminResponse> {
        let app = instance(&req, &store)?;
        let service = app.kms().handle();
        let _guard = service.admin_write().await;
        KmsBackupV5Handler::Abort.recheck(&req, &store).await?;
        let replay = Request::new(
            &req,
            "AbortKmsRestore",
            self.request_id.as_deref(),
            &(id, &self.confirm_target_key_dir, &self.etag),
        )?;
        if let Some(saved) = replay.lookup(&store).await? {
            return owned_json_response(StatusCode::OK, &saved);
        }
        let (mut receipt, revision) = Receipt::load(&store, caller_digest(&req)?, id)
            .await?
            .ok_or_else(|| s3_error!(NoSuchKey))?;
        let target = Target::current(&app).await?;
        if target.directory.to_str() != Some(self.confirm_target_key_dir.as_str()) {
            return Err(precondition());
        }
        receipt.authorize_abort(&target, &self.etag).await?;
        let permit = match replay.begin(&store).await? {
            Admission::Fresh(permit) => permit,
            Admission::Replay(saved) => return owned_json_response(StatusCode::OK, &saved),
        };
        attempt::abort(&target.directory, receipt.attempt, &receipt.manifest)
            .await
            .map_err(|_| precondition())?;
        receipt.finish(&store, revision, Outcome::Canceled).await?;
        let result = receipt.canceled()?;
        permit.finish(&result).await?;
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn kms_restore_requires_the_documented_confirmations_and_strict_body_fields() {
        for value in ["-1", "+0", "00", " 1", "1.0", "18446744073709551616"] {
            assert!(generation(value).is_err());
        }
        assert_eq!(generation("18446744073709551615").ok(), Some(u64::MAX));
        let upload = format!("uploads/kms-restore-{}", Uuid::new_v4());
        let body = json!({"upload":upload,"observedGeneration":"1","confirmBackupId":"drill","confirmConflictPolicy":EMPTY,"planId":"ab".repeat(32)});
        let valid: Apply = serde_json::from_value(body.clone()).expect("apply");
        assert_eq!(valid.observed_generation, "1");
        for key in [
            "upload",
            "observedGeneration",
            "confirmBackupId",
            "confirmConflictPolicy",
            "planId",
        ] {
            let mut changed = body.clone();
            changed.as_object_mut().expect("object").remove(key);
            assert!(serde_json::from_value::<Apply>(changed).is_err());
        }
        assert!(serde_json::from_value::<Preview>(json!({"upload":upload,"observedGeneration":null})).is_err());
        assert!(serde_json::from_value::<Preview>(json!({"upload":upload,"targetKeyDir":"/other"})).is_err());
        assert!(serde_json::from_value::<Create>(json!({"backupId":null})).is_err());
        assert!(serde_json::from_value::<Abort>(json!({"confirmTargetKeyDir":"target","etag":"etag","requestId":null})).is_err());
        assert!(parse_query::<Query>(Some("requestId=x&requestId=y")).is_err());
        assert!(parse_query::<Query>(Some("backupId=wrong")).is_err());
    }

    proptest! {
        #[test]
        fn kms_restore_only_accepts_canonical_uint64_generations(raw in ".{0,28}") {
            if let Ok(value)=generation(&raw) {
                prop_assert_eq!(value.to_string(),raw);
            }
        }
    }
}
