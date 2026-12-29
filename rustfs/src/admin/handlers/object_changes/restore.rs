// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::storage_api::sse::{SseKmsPrincipal, SseKmsPrincipalExt as _, authorize_sse_kms_object_read};
use crate::storage::access_owned::object_commit::authorize_copy_object_tags;
use crate::storage::authorization::apply_copy_source_bucket_generation_guard;
use crate::storage::sse::validate_ssec_for_read;
use rustfs_s3_types::s3_error;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Restore {
    pub(super) object: String,
    pub(super) version_id: String,
    pub(super) request_id: String,
    #[serde(default, deserialize_with = "present_value")]
    revision: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    head_revision: Option<String>,
}

impl Restore {
    pub(super) fn validate(&self) -> S3Result<()> {
        if [&self.revision, &self.head_revision]
            .into_iter()
            .flatten()
            .any(|value| !valid_condition(value))
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }

    pub(super) async fn prepare(&self, context: &Context, write: &mut RequestEnvelope) -> S3Result<()> {
        let source = &context.target;
        let mut src_options = StorageObjectOptions::default();
        apply_copy_source_bucket_generation_guard(write, &source.bucket, &mut src_options)?;
        if src_options.expected_bucket_incarnation_id != Some(context.incarnation) {
            return Err(precondition());
        }
        let target = ObjectRef {
            version_id: None,
            ..source.clone()
        };
        let opts = target.options(&context.store, context.incarnation).await?;
        let head = context
            .store
            .get_object_info_for_delete(&source.bucket, &self.object, &opts)
            .await
            .map_err(|error| {
                if crate::storage::storage_api::is_err_object_not_found(&error)
                    || crate::storage::storage_api::is_err_version_not_found(&error)
                {
                    precondition()
                } else {
                    unavailable()
                }
            })?;
        if let Some(expected) = &self.head_revision
            && *expected != version_revision(context.incarnation, &self.object, &head)?
        {
            return Err(precondition());
        }
        let info = source
            .observe(&context.store, context.incarnation)
            .await?
            .ok_or_else(|| s3_error!(NoSuchVersion))?;
        validate_ssec_for_read(&info.user_defined, None, None)?;
        let principal = SseKmsPrincipal::from_request(write).ok_or_else(|| s3_error!(AccessDenied))?;
        authorize_sse_kms_object_read(Some(&principal), &info.user_defined).await?;
        if !info.user_tags.is_empty() {
            authorize_copy_object_tags(write, source.source_facts(), true, &info.user_tags, &info.user_tags).await?;
        }
        if let Some(expected) = &self.revision
            && *expected != version_revision(context.incarnation, &self.object, &info)?
        {
            return Err(precondition());
        }
        write.transfer_source_revision = Some(info.deletion_revision(context.incarnation).ok_or_else(unavailable)?);
        write.transfer_destination_revision = Some(head.deletion_revision(context.incarnation).ok_or_else(unavailable)?);
        Ok(())
    }

    pub(super) async fn publish(&self, context: &Context, copy: RequestEnvelope) -> S3Result<StorageObjectInfo> {
        let attempt = copy.admin_publication_id.ok_or_else(unavailable)?;
        let input = CopyObjectWriteInput {
            bucket: context.target.bucket.clone(),
            key: self.object.clone(),
            copy_source: Some(context.target.copy_source()),
            ..Default::default()
        };
        // The self-copy path streams the exact version under one namespace
        // lock. It needs no temporary upload or authority to delete history.
        let (output, _) = DefaultObjectUsecase::with_context(app_context_from_envelope(context.req.envelope()))
            .execute_transfer_copy(copy, input)
            .await?;
        context.confirm(output.version_id, attempt, false).await
    }
}
