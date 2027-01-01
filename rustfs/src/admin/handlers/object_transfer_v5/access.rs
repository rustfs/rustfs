// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::storage_api::sse::{SseKmsPrincipal, SseKmsPrincipalExt as _, authorize_sse_kms_object_read};
use crate::storage::access_owned::{
    object_commit::{CopyObjectAuthorization, CopySourceObject, authorize_copy_object},
    object_misc::authorize_delete_object,
};
use crate::storage::authorization::{
    apply_bucket_generation_guard, apply_copy_source_bucket_generation_guard, authorize_missing_object_disclosure,
    authorize_object_request,
};
use crate::storage::authorization_actions::versioned_read_action;
use crate::storage::sse::{read_response_etag, validate_ssec_for_read};
use http::header::IF_NONE_MATCH;
use rustfs_s3_types::s3_error;

impl ObjectRef {
    pub(super) fn encoded_path(&self) -> String {
        let path = self.object.split('/').map(urlencoding::encode).collect::<Vec<_>>().join("/");
        let mut value = format!("/{}/{path}", self.bucket);
        if let Some(version) = &self.version_id {
            value.push_str("?versionId=");
            value.push_str(version);
        }
        value
    }

    pub(in crate::admin::handlers) fn request(
        &self,
        req: &AdminRequest,
        method: Method,
        suffix: &str,
        headers: HeaderMap,
    ) -> S3Result<RequestEnvelope> {
        let uri = format!("{}{suffix}", self.encoded_path())
            .parse()
            .map_err(|_| s3_error!(InvalidArgument))?;
        Ok(req.envelope().fork_for_object_operation(method, uri, headers))
    }

    pub(in crate::admin::handlers) fn source_facts(&self) -> CopySourceObject<'_> {
        CopySourceObject {
            bucket: &self.bucket,
            key: &self.object,
            version_id: self.version_id.as_deref(),
        }
    }

    pub(super) fn copy_headers(&self) -> S3Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-amz-copy-source",
            HeaderValue::try_from(self.encoded_path()).map_err(|_| s3_error!(InvalidArgument))?,
        );
        Ok(headers)
    }

    pub(in crate::admin::handlers) async fn options(
        &self,
        store: &Arc<ECStore>,
        expected: Uuid,
    ) -> S3Result<StorageObjectOptions> {
        let snapshot = BucketSettingsSnapshot::read(store.clone(), &self.bucket)
            .await
            .map_err(|_| unavailable())?;
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        if row.engine_config().is_some() {
            return Err(s3_error!(AccessDenied));
        }
        if row.bucket_incarnation_id != expected || expected.is_nil() {
            return Err(precondition());
        }
        let mut opts = self.selector().read_options(&self.bucket, &row.versioning_config_xml)?;
        opts.expected_bucket_incarnation_id = Some(expected);
        Ok(opts)
    }

    pub(in crate::admin::handlers) async fn observe(
        &self,
        store: &Arc<ECStore>,
        expected: Uuid,
    ) -> S3Result<Option<StorageObjectInfo>> {
        let opts = self.options(store, expected).await?;
        match store.get_object_info_for_delete(&self.bucket, &self.object, &opts).await {
            Ok(info) if local_replication_delete_code(&info, self.version_id.is_some()).is_none() => {
                if self
                    .version_id
                    .as_deref()
                    .is_some_and(|id| Some(id) != s3_response_version_id(info.version_id).as_deref())
                {
                    return Err(precondition());
                }
                Ok(Some(info))
            }
            Ok(_) => Ok(None),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => Ok(None),
            Err(_) => Err(unavailable()),
        }
    }
    pub(in crate::admin::handlers) fn copy_request(
        &self,
        req: &AdminRequest,
        destination: &ObjectRef,
        create_only: bool,
    ) -> S3Result<RequestEnvelope> {
        let mut headers = self.copy_headers()?;
        if create_only {
            headers.insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
        }
        destination.request(req, Method::PUT, "", headers)
    }

    pub(in crate::admin::handlers) async fn authorize_copy_envelope(
        &self,
        copy: &mut RequestEnvelope,
        destination: &ObjectRef,
    ) -> S3Result<()> {
        let server = copy.server_context().ok_or_else(unavailable)?.clone();
        authorize_copy_object(
            copy,
            &server,
            CopyObjectAuthorization {
                bucket: &destination.bucket,
                key: &destination.object,
                source: Some(self.source_facts()),
                query_version: None,
                tagging: None,
                tagging_directive: None,
                retain_until: None,
                legal_hold: false,
                retention: false,
            },
        )
        .await
    }

    pub(in crate::admin::handlers) async fn authorize_copy_to(
        &self,
        req: &AdminRequest,
        destination: &ObjectRef,
        create_only: bool,
    ) -> S3Result<RequestEnvelope> {
        let mut copy = self.copy_request(req, destination, create_only)?;
        self.authorize_copy_envelope(&mut copy, destination).await?;
        Ok(copy)
    }
}

impl Plan {
    pub(super) async fn authorize(&self, req: &AdminRequest) -> S3Result<RequestEnvelope> {
        for bucket in [&self.source.bucket, &self.destination.bucket] {
            crate::bucket_engine::dispatch::refuse_unrouted(bucket, "CreateObjectTransfer")?;
        }
        let copy = self.source.authorize_copy_to(req, &self.destination, true).await?;
        if self.mode == Mode::Move {
            self.delete_request(req).await?;
        }
        Ok(copy)
    }

    pub(super) async fn delete_request(&self, req: &AdminRequest) -> S3Result<RequestEnvelope> {
        let src = &self.source;
        let mut delete = src.request(req, Method::DELETE, "", HeaderMap::new())?;
        let null_selector = (src.version_id.as_deref() == Some("null")).then(|| Uuid::nil().to_string());
        let selector = null_selector.as_deref().or(src.version_id.as_deref());
        authorize_delete_object(
            req.envelope().server_context().ok_or_else(unavailable)?,
            &mut delete,
            &src.bucket,
            &src.object,
            selector,
        )
        .await?;
        Ok(delete)
    }

    pub(super) async fn source_info(
        &self,
        store: &Arc<ECStore>,
        expected: Uuid,
        copy: &RequestEnvelope,
    ) -> S3Result<StorageObjectInfo> {
        let src = &self.source;
        let Some(info) = src.observe(store, expected).await? else {
            if src.version_id.is_none() {
                let mut read = copy.fork_for_authorization();
                authorize_object_request(&mut read, &src.bucket, &src.object, None, versioned_read_action(None)).await?;
                authorize_missing_object_disclosure(&mut read).await?;
            }
            return Err(s3_error!(NoSuchKey));
        };
        validate_ssec_for_read(&info.user_defined, None, None)?;
        let principal = SseKmsPrincipal::from_request(copy).ok_or_else(|| s3_error!(AccessDenied))?;
        authorize_sse_kms_object_read(Some(&principal), &info.user_defined).await?;
        if let Some(revision) = &self.source_revision
            && *revision != super::super::inspection_v5::revision(expected, &src.object, &info)?
        {
            return Err(precondition());
        }
        if let Some(expected) = &self.expected_source_content_etag {
            let etag = read_response_etag(&src.bucket, &src.object, &info.user_defined, info.etag.as_deref()).await;
            if etag.as_ref() != Some(expected) {
                return Err(precondition());
            }
        }
        Ok(info)
    }

    fn generations(&self, copy: &RequestEnvelope) -> S3Result<(Uuid, Uuid)> {
        let mut src = StorageObjectOptions::default();
        let mut dst = StorageObjectOptions::default();
        apply_copy_source_bucket_generation_guard(copy, &self.source.bucket, &mut src)?;
        apply_bucket_generation_guard(copy, &self.destination.bucket, &mut dst)?;
        Ok((
            src.expected_bucket_incarnation_id.ok_or_else(unavailable)?,
            dst.expected_bucket_incarnation_id.ok_or_else(unavailable)?,
        ))
    }
}

impl Receipt {
    pub(super) async fn admit(
        key: Key,
        plan: Plan,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        copy: &RequestEnvelope,
    ) -> S3Result<Self> {
        let (source_bucket, destination_bucket) = plan.generations(copy)?;
        if let Some(etag) = &plan.destination_bucket_etag
            && *etag != super::super::bucket_summaries_v5::bucket_etag(store.id, &plan.destination.bucket, destination_bucket)
        {
            return Err(precondition());
        }
        let info = plan.source_info(store, source_bucket, copy).await?;
        let size = info
            .get_actual_size()
            .ok()
            .and_then(|n| n.try_into().ok())
            .ok_or_else(unavailable)?;
        if plan.destination.observe(store, destination_bucket).await?.is_some() {
            let mut error = S3Error::new(S3ErrorCode::Custom("ObjectAlreadyExists".into()));
            error.set_status_code(StatusCode::CONFLICT);
            return Err(error);
        }
        let row = Self {
            version: 1,
            key,
            plan,
            size,
            source_bucket,
            destination_bucket,
            source_revision: info.deletion_revision(source_bucket).ok_or_else(unavailable)?,
            destination_version: None,
            destination_body: None,
            upload_id: None,
            state: State::Pending,
            created: OffsetDateTime::now_utc(),
            finished: None,
        };
        if size > SINGLE_COPY_LIMIT {
            super::multipart::part_size(size)?;
            row.abort_request(req).await?;
        }
        Ok(row)
    }

    pub(super) fn check_generation(&self, copy: &RequestEnvelope) -> S3Result<()> {
        if self.plan.generations(copy)? != (self.source_bucket, self.destination_bucket) {
            return Err(precondition());
        }
        Ok(())
    }

    pub(super) fn check_destination_generation(&self, request: &RequestEnvelope) -> S3Result<()> {
        let mut opts = StorageObjectOptions::default();
        apply_bucket_generation_guard(request, &self.plan.destination.bucket, &mut opts)?;
        if opts.expected_bucket_incarnation_id != Some(self.destination_bucket) {
            return Err(precondition());
        }
        Ok(())
    }

    pub(super) async fn check_buckets(&self, store: &Arc<ECStore>) -> S3Result<()> {
        self.plan.source.options(store, self.source_bucket).await?;
        self.plan.destination.options(store, self.destination_bucket).await?;
        Ok(())
    }

    pub(super) async fn destination_present(&self, store: &Arc<ECStore>) -> bool {
        let Some(body) = self.destination_body else { return false };
        let mut dst = self.plan.destination.clone();
        dst.version_id.clone_from(&self.destination_version);
        matches!(dst.observe(store, self.destination_bucket).await, Ok(Some(info)) if info.logical_body_revision() == Some(body))
    }
}
