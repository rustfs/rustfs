// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! One recipient and up to sixteen exact, authorized object generations.

use super::*;
use crate::admin::handlers::{
    admin_v5::deployment_methods,
    bucket_settings_v5::named_fields,
    inspect_archive::{
        INSPECT_ARCHIVE_MAX_DURATION,
        v5::{self, Selection},
    },
    inspection_v5::revision,
    object_transfer_v5::ObjectRef,
    upload_v5::metadata::{ArchiveUploads, parse_inspection_name},
};
use crate::admin::storage_api::bucket::{metadata::BucketMetadata, metadata_sys::BucketSettingsSnapshot};
use crate::app::object::shared::local_replication_delete_code;
use crate::storage::{
    helper::spawn_detached_mutation_owner,
    storage_api::{
        ecstore_bucket::utils::has_bad_path_component, ecstore_object::WriteCommitGuard, is_err_version_not_found,
        with_config_object_write_lock,
    },
};
use rustfs_s3_types::s3_error;
use tokio::time::Instant;

pub(in crate::admin::handlers) struct CreateInspectionArchiveV5Handler;
const MAX_TARGETS: usize = 16;

#[derive(Deserialize)]
struct Target(#[serde(deserialize_with = "named_fields")] ObjectRef);

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Input {
    targets: Vec<Target>,
    encryption_key_ref: String,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Bound {
    target: ObjectRef,
    incarnation: Uuid,
    version: Option<Uuid>,
    revision: String,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Binding {
    deployment: Uuid,
    key_upload: Uuid,
    targets: Vec<Bound>,
}

fn validate(target: &ObjectRef) -> S3Result<()> {
    target.validate()?;
    if BucketMetadata::is_canonical_vector_storage_bucket_id(&target.bucket)
        || has_bad_path_component(&target.object)
        || target.object.contains('\\')
    {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(())
}

impl Input {
    fn validate(&self) -> S3Result<Uuid> {
        if !(1..=MAX_TARGETS).contains(&self.targets.len()) {
            return Err(s3_error!(InvalidArgument));
        }
        for (index, Target(target)) in self.targets.iter().enumerate() {
            validate(target)?;
            if self.targets[..index].iter().any(|entry| entry.0 == *target) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        parse_inspection_name(&self.encryption_key_ref)
    }

    async fn run(
        self,
        mut req: AdminRequest,
        uploads: ArchiveUploads,
        guard: WriteCommitGuard,
        id: Uuid,
        key: Uuid,
        deadline: Instant,
    ) -> S3Result<AdminResponse> {
        let caller = Caller::authenticate(&mut req, Purpose::Inspection).await?;
        if !Arc::ptr_eq(&caller.store, uploads.store()) {
            return Err(unavailable());
        }
        for Target(target) in &self.targets {
            caller.purpose.authorize_key(&req, &target.bucket, &target.object).await?;
        }
        if let Some(saved) = caller.read(id).await? {
            caller.reauthorize(&mut req, &saved.source).await?;
            let Source::Inspection { inspection } = &saved.source else { return Err(unavailable()) };
            if !inspection.matches(key, &self.targets) {
                return Err(request_id_reused());
            }
            return saved.operation(id);
        }
        let archive = uploads.read(&mut req, key).await?;
        let mut targets: Vec<Bound> = Vec::with_capacity(self.targets.len());
        let mut selections = Vec::with_capacity(self.targets.len());
        for Target(target) in self.targets {
            let (bound, selected) = resolve(&caller.store, target).await?;
            if targets.iter().any(|prior| {
                prior.incarnation == bound.incarnation
                    && prior.target.bucket == bound.target.bucket
                    && prior.target.object == bound.target.object
                    && prior.version == bound.version
            }) {
                return Err(s3_error!(InvalidArgument));
            }
            targets.push(bound);
            selections.push(selected);
        }
        let source = Source::Inspection {
            inspection: Binding {
                deployment: caller.store.id,
                key_upload: key,
                targets,
            },
        };
        let body = v5::build(&caller.store, selections, &archive.body, deadline).await?;
        caller.reauthorize(&mut req, &source).await?;
        if guard.is_lock_lost() || archive.expires <= OffsetDateTime::now_utc() {
            return Err(unavailable());
        }
        uploads.consume(&mut req, key, archive.revision).await?;
        publish(&caller, &mut req, id, source, body).await
    }
}

impl Binding {
    pub(super) fn deployment(&self) -> Uuid {
        self.deployment
    }

    pub(super) fn valid(&self) -> bool {
        !self.deployment.is_nil()
            && !self.key_upload.is_nil()
            && (1..=MAX_TARGETS).contains(&self.targets.len())
            && self.targets.iter().all(|item| {
                !item.incarnation.is_nil()
                    && validate(&item.target).is_ok()
                    && item.revision.len() == 64
                    && item.revision.bytes().all(|ch| ch.is_ascii_hexdigit())
            })
    }

    fn matches(&self, key: Uuid, targets: &[Target]) -> bool {
        self.key_upload == key
            && self
                .targets
                .iter()
                .map(|item| &item.target)
                .eq(targets.iter().map(|target| &target.0))
    }

    pub(super) async fn authorize(&self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        if store.id != self.deployment {
            return Err(not_found());
        }
        for bound in &self.targets {
            Purpose::Inspection
                .authorize_key(req, &bound.target.bucket, &bound.target.object)
                .await?;
            let mut exact = bound.target.clone();
            if let Some(version) = bound.version {
                exact.version_id = Some(version.to_string());
            }
            let (current, _) = resolve(store, exact).await?;
            if current.incarnation != bound.incarnation || current.revision != bound.revision || current.version != bound.version
            {
                return Err(not_found());
            }
        }
        Ok(())
    }
}

async fn resolve(store: &Arc<ECStore>, target: ObjectRef) -> S3Result<(Bound, Selection)> {
    let bucket = &target.bucket;
    let key = &target.object;
    crate::bucket_engine::dispatch::refuse_unrouted(bucket, "CreateInspectionArchive")?;
    let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket)
        .await
        .map_err(|_| unavailable())?;
    let row = snapshot.metadata().ok_or_else(not_found)?;
    if row.engine_config().is_some() || row.bucket_incarnation_id.is_nil() {
        return Err(s3_error!(AccessDenied));
    }
    let options = target.selector().read_options(bucket, &row.versioning_config_xml)?;
    let info = match store.get_object_info_for_delete(bucket, key, &options).await {
        Ok(info) if local_replication_delete_code(&info, target.version_id.is_some()).is_none() => info,
        Ok(_) => return Err(not_found()),
        Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => return Err(not_found()),
        Err(_) => return Err(unavailable()),
    };
    let version = info.version_id.filter(|id| !id.is_nil());
    if target
        .version_id
        .as_ref()
        .is_some_and(|id| *id != version.map_or_else(|| "null".into(), |id| id.to_string()))
    {
        return Err(unavailable());
    }
    let revision = revision(row.bucket_incarnation_id, key, &info)?;
    let selected = Selection {
        bucket: bucket.clone(),
        object: key.clone(),
        version,
        data_dir: info.data_dir.filter(|id| !id.is_nil()),
        modified: info.mod_time.ok_or_else(unavailable)?,
    };
    Ok((
        Bound {
            target,
            incarnation: row.bucket_incarnation_id,
            version,
            revision,
        },
        selected,
    ))
}

#[async_trait::async_trait]
impl Operation for CreateInspectionArchiveV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let deadline = Instant::now() + INSPECT_ARCHIVE_MAX_DURATION;
        tokio::time::timeout_at(deadline, async move {
            let uploads = ArchiveUploads::inspection(&mut req).await?;
            if !deployment_methods(&req, uploads.store())
                .await
                .contains(&"CreateInspectionArchive")
            {
                return Err(unavailable());
            }
            let query: CreateQuery = parse_query(req.uri().query())?;
            let input = read_json_body_with_validated_query::<Input>(&mut req, 32 * 1024).await?;
            let key = input.validate()?;
            let id = request_id(query.request_id.as_deref())?.unwrap_or(key);
            spawn_detached_mutation_owner(async move {
                with_config_object_write_lock(uploads.store().clone(), uploads.lock(), move |guard| async move {
                    tokio::time::timeout_at(deadline, input.run(req, uploads, guard, id, key, deadline))
                        .await
                        .map_err(|_| s3_error!(SlowDown))?
                })
                .await
                .map_err(|_| unavailable())?
            })
            .await
            .map_err(|_| unavailable())?
        })
        .await
        .map_err(|_| s3_error!(SlowDown))?
    }
}

#[cfg(test)]
mod tests;
