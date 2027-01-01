// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::receipt::{Installation, Part, Publication};
use super::*;
use crate::admin::handlers::object_transfer_v5::ObjectRef;
use crate::admin::storage_api::access::authorize_get_object;
use crate::app::dto_values::stored_etag;
use crate::app::multipart_usecase::{
    AbortMultipartUploadTarget, CreateMultipartUploadFields, DefaultMultipartUsecase, MultipartOrigin, UploadPartTarget,
    UploadPartWriteInput,
};
use crate::app::object::shared::s3_response_version_id;
use crate::app::object_usecase::{DefaultObjectUsecase, PutObjectWriteInput};
use crate::storage::access_owned::{
    listing_multipart::{CreateMultipartAuthorization, authorize_abort_multipart_upload, authorize_create_multipart_upload},
    object_commit::authorize_complete_multipart_upload,
    object_write::{PutObjectAuthorization, authorize_put_object, authorize_upload_part},
};
use crate::storage::authorization::apply_bucket_generation_guard;
use crate::storage::sse::read_response_etag;
use crate::storage::storage_api::contract::multipart::MultipartOperations as _;
use rustfs_gateway_stream::Body;
use rustfs_gateway_types::{BucketName, ObjectKey, UploadIdClaim, dto};
use rustfs_s3_types::s3_error;
use rustfs_utils::http::try_get_consistent_str;

fn native_checksum(digest: &str) -> S3Result<String> {
    let mut bytes = [0; 32];
    faster_hex::hex_decode(digest.as_bytes(), &mut bytes).map_err(|_| unavailable())?;
    Ok(base64_simd::STANDARD.encode_to_string(bytes))
}

impl Plan {
    fn target(&self) -> S3Result<(BucketName, ObjectKey)> {
        Ok((
            BucketName::new(self.bucket.as_str()).map_err(|_| s3_error!(InvalidBucketName))?,
            ObjectKey::new(self.file.object.as_str()).map_err(|_| invalid())?,
        ))
    }

    fn object(&self, version_id: Option<String>) -> ObjectRef {
        ObjectRef {
            bucket: self.bucket.clone(),
            object: self.file.object.clone(),
            version_id,
        }
    }

    fn request(&self, req: &AdminRequest, method: Method, suffix: &str, headers: HeaderMap) -> S3Result<RequestEnvelope> {
        self.object(None).request(req, method, suffix, headers)
    }

    fn condition(&self) -> Option<String> {
        (self.file.write_policy == WritePolicy::CreateOnly).then(|| "*".to_owned())
    }

    fn creation_headers(&self) -> S3Result<HeaderMap> {
        let mut headers = HeaderMap::new();
        let file = &self.file;
        for (name, value) in [
            ("content-type", file.content_type.clone()),
            ("x-amz-tagging", file.tagging()),
            ("x-amz-object-lock-legal-hold", file.legal_hold()),
            ("x-amz-object-lock-mode", file.retention.as_ref().map(|r| r.mode.clone())),
            (
                "x-amz-object-lock-retain-until-date",
                file.retention.as_ref().map(|r| r.retain_until_time.clone()),
            ),
            ("x-amz-server-side-encryption", file.server_side_encryption.clone()),
            ("x-amz-server-side-encryption-aws-kms-key-id", file.ssekms_key_id.clone()),
        ] {
            if let Some(value) = value {
                headers.insert(name, HeaderValue::try_from(value).map_err(|_| invalid())?);
            }
        }
        for (name, value) in &file.metadata {
            let name = http::HeaderName::try_from(format!("x-amz-meta-{name}")).map_err(|_| invalid())?;
            headers.insert(name, HeaderValue::try_from(value.as_str()).map_err(|_| invalid())?);
        }
        if !self.multipart() {
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(self.size));
            if self.condition().is_some() {
                headers.insert(header::IF_NONE_MATCH, HeaderValue::from_static("*"));
            }
        }
        Ok(headers)
    }

    pub(super) async fn authorize_create(&self, req: &AdminRequest) -> S3Result<RequestEnvelope> {
        crate::bucket_engine::dispatch::refuse_unrouted(&self.bucket, "CreateObjectUpload")?;
        let server = req.envelope().server_context().ok_or_else(unavailable)?;
        let headers = self.creation_headers()?;
        let file = &self.file;
        if self.multipart() {
            self.target()?;
            let mut envelope = self.request(req, Method::POST, "?uploads", headers)?;
            let facts = CreateMultipartAuthorization {
                bucket: &self.bucket,
                key: &file.object,
                query_version: None,
                retain_until: file.retain_until()?,
                legal_hold_present: file.legal_hold_enabled.is_some(),
                retention_present: file.retention.is_some(),
            };
            authorize_create_multipart_upload(server, &mut envelope, facts).await?;
            Ok(envelope)
        } else {
            let mut envelope = self.request(req, Method::PUT, "", headers)?;
            let facts = PutObjectAuthorization {
                bucket: &self.bucket,
                key: &file.object,
                version_id: None,
                retain_until: file.retain_until()?,
                specific_etag: false,
                legal_hold: file.legal_hold_enabled.is_some(),
                retention: file.retention.is_some(),
                post: false,
            };
            authorize_put_object(&mut envelope, server, facts, |_| Ok(())).await?;
            Ok(envelope)
        }
    }

    pub(super) fn generation(&self, envelope: &RequestEnvelope) -> S3Result<Uuid> {
        let mut opts = StorageObjectOptions::default();
        apply_bucket_generation_guard(envelope, &self.bucket, &mut opts)?;
        opts.expected_bucket_incarnation_id
            .filter(|id| !id.is_nil())
            .ok_or_else(unavailable)
    }

    pub(super) async fn check_bucket(&self, store: &Arc<ECStore>, expected: Uuid) -> S3Result<()> {
        self.object(None).options(store, expected).await?;
        if self.bucket_etag.as_ref().is_some_and(|etag| {
            *etag != crate::admin::handlers::bucket_summaries_v5::bucket_etag(store.id, &self.bucket, expected)
        }) {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(())
    }

    fn create_fields(&self) -> S3Result<CreateMultipartUploadFields> {
        let file = &self.file;
        Ok(CreateMultipartUploadFields {
            bucket: self.bucket.clone(),
            key: file.object.clone(),
            metadata: Some(file.metadata.clone().into_iter().collect()),
            tagging: file.tagging(),
            storage_class: None,
            server_side_encryption: file.server_side_encryption.clone(),
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            ssekms_key_id: file.ssekms_key_id.clone(),
            bucket_key_enabled: None,
            object_lock_legal_hold_status: file.legal_hold(),
            object_lock_mode: file.retention.as_ref().map(|r| r.mode.clone()),
            object_lock_retain_until_date: file.retain_until()?,
        })
    }

    fn put_fields(&self, body: Body) -> S3Result<PutObjectWriteInput> {
        let fields = self.create_fields()?;
        Ok(PutObjectWriteInput {
            bucket: fields.bucket,
            key: fields.key,
            body: Some(body),
            content_length: Some(self.size as i64),
            metadata: fields.metadata,
            tagging: fields.tagging,
            content_type: self.file.content_type.clone(),
            server_side_encryption: fields.server_side_encryption,
            ssekms_key_id: fields.ssekms_key_id,
            object_lock_legal_hold_status: fields.object_lock_legal_hold_status,
            object_lock_mode: fields.object_lock_mode,
            object_lock_retain_until_date: fields.object_lock_retain_until_date,
            ..Default::default()
        })
    }
}

impl Session {
    fn allocation_options(&self) -> StorageObjectOptions {
        StorageObjectOptions {
            expected_bucket_incarnation_id: Some(self.incarnation),
            admin_multipart_allocation: Some(self.allocation),
            mod_time: Some(self.created),
            ..Default::default()
        }
    }

    pub(super) fn native_id(&self) -> S3Result<&str> {
        self.installation
            .as_ref()
            .map(|proof| proof.upload_id.as_str())
            .ok_or_else(unavailable)
    }

    fn check_generation(&self, envelope: &RequestEnvelope) -> S3Result<()> {
        if self.plan.generation(envelope)? != self.incarnation {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(())
    }

    pub(super) async fn authorize_write(&self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        let create = self.plan.authorize_create(req).await?;
        self.check_generation(&create)?;
        self.plan.check_bucket(store, self.incarnation).await
    }

    pub(super) async fn authorize_part(
        &self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        number: u32,
        digest: &str,
    ) -> S3Result<RequestEnvelope> {
        if !self.plan.multipart() {
            let envelope = self.plan.authorize_create(req).await?;
            self.check_generation(&envelope)?;
            self.plan.check_bucket(store, self.incarnation).await?;
            return Ok(envelope);
        }
        let suffix = format!("?partNumber={number}&uploadId={}", urlencoding::encode(self.native_id()?));
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from(self.plan.bytes(number)?));
        headers.insert(
            "x-amz-checksum-sha256",
            HeaderValue::try_from(native_checksum(digest)?).map_err(|_| invalid())?,
        );
        let mut part = self.plan.request(req, Method::PUT, &suffix, headers)?;
        authorize_upload_part(
            &mut part,
            req.envelope().server_context().ok_or_else(unavailable)?,
            &self.plan.bucket,
            &self.plan.file.object,
        )
        .await?;
        self.check_generation(&part)?;
        self.plan.check_bucket(store, self.incarnation).await?;
        Ok(part)
    }

    pub(super) async fn native_part_for(
        req: &AdminRequest,
        bucket: &str,
        object: &str,
        id: &str,
        envelope: RequestEnvelope,
        part: &Part,
        body: Body,
    ) -> S3Result<String> {
        let bucket = BucketName::new(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let key = ObjectKey::new(object).map_err(|_| invalid())?;
        let input = UploadPartWriteInput {
            target: UploadPartTarget::Gateway {
                bucket,
                key,
                upload_id: UploadIdClaim::from_wire(id),
            },
            part_number: part.number as i32,
            content_length: Some(part.size as i64),
            body: Some(body),
            trailing_headers: None,
            frame_trailers: None,
            content_md5: None,
            checksum_algorithm: None,
            checksum_crc32: None,
            checksum_crc32c: None,
            checksum_crc64nvme: None,
            checksum_sha1: None,
            checksum_sha256: Some(native_checksum(&part.sha256)?),
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
        };
        let result = DefaultMultipartUsecase::with_context(app_context_from_envelope(req.envelope()))
            .execute_upload_part_with_audit(envelope, input)
            .await?;
        if result.size != part.size as i64 || result.part_number != part.number as i32 || result.upload_id != id {
            return Err(unavailable());
        }
        result.e_tag.filter(|etag| !etag.is_empty()).ok_or_else(unavailable)
    }

    // An interrupted native call may already have committed this exact part.
    // Inspect only the authenticated attempt and never return its native listing.
    pub(super) async fn confirm_part_for(
        store: &Arc<ECStore>,
        bucket: &str,
        object: &str,
        incarnation: Uuid,
        id: &str,
        part: &Part,
    ) -> S3Result<String> {
        let opts = StorageObjectOptions {
            expected_bucket_incarnation_id: Some(incarnation),
            ..Default::default()
        };
        let page = store
            .list_object_parts(bucket, object, id, Some(part.number as usize - 1), 1, &opts)
            .await
            .map_err(|_| unavailable())?;
        let owner = page.recorded_owner.ok_or_else(unavailable)?;
        if page.upload_id != id || owner.bucket != bucket || owner.object != object {
            return Err(unavailable());
        }
        let entry = page.parts.into_iter().next().ok_or_else(unavailable)?;
        if entry.part_num != part.number as usize
            || entry.actual_size != part.size as i64
            || entry.checksums.as_ref().and_then(|sums| sums.get("SHA256")) != Some(&native_checksum(&part.sha256)?)
        {
            return Err(unavailable());
        }
        entry.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)
    }

    pub(super) async fn authorize_abort(&self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<RequestEnvelope> {
        let suffix = self
            .installation
            .as_ref()
            .map(|proof| proof.upload_id.as_str())
            .map(|id| format!("?uploadId={}", urlencoding::encode(id)))
            .unwrap_or_default();
        let mut envelope = self.plan.request(req, Method::DELETE, &suffix, HeaderMap::new())?;
        authorize_abort_multipart_upload(
            req.envelope().server_context().ok_or_else(unavailable)?,
            &mut envelope,
            &self.plan.bucket,
            &self.plan.file.object,
        )
        .await?;
        self.check_generation(&envelope)?;
        self.plan.check_bucket(store, self.incarnation).await?;
        Ok(envelope)
    }

    async fn native_abort(&self, req: &AdminRequest, envelope: RequestEnvelope) -> S3Result<()> {
        let Some(proof) = &self.installation else { return Ok(()) };
        let id = &proof.upload_id;
        let (bucket, key) = self.plan.target()?;
        let target = AbortMultipartUploadTarget::Gateway {
            bucket,
            key,
            upload_id: UploadIdClaim::from_wire(id),
        };
        DefaultMultipartUsecase::with_context(app_context_from_envelope(req.envelope()))
            .execute_abort_multipart_upload(envelope, Ok(target))
            .await
    }

    async fn authorize_publication(&self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<RequestEnvelope> {
        let creation = self.plan.authorize_create(req).await?;
        self.check_generation(&creation)?;
        self.plan.check_bucket(store, self.incarnation).await?;
        if !self.plan.multipart() {
            return Ok(creation);
        }
        let suffix = format!("?uploadId={}", urlencoding::encode(self.native_id()?));
        let mut headers = HeaderMap::new();
        if self.plan.condition().is_some() {
            headers.insert(header::IF_NONE_MATCH, HeaderValue::from_static("*"));
        }
        let mut complete = self.plan.request(req, Method::POST, &suffix, headers)?;
        authorize_complete_multipart_upload(
            &mut complete,
            req.envelope().server_context().ok_or_else(unavailable)?,
            &self.plan.bucket,
            &self.plan.file.object,
            false,
        )
        .await?;
        self.check_generation(&complete)?;
        Ok(complete)
    }

    async fn publish(&self, req: &AdminRequest, mut envelope: RequestEnvelope, store: &Arc<ECStore>) -> S3Result<Value> {
        let plan = &self.plan;
        envelope.admin_publication_id = Some(self.publication.as_ref().ok_or_else(unavailable)?.id);
        envelope.admin_upload_settlement = true;
        let app = app_context_from_envelope(req.envelope());
        if !plan.multipart() {
            let body = match self.parts.get(&1) {
                Some(part) => self.staged_body(req, store, part)?,
                None if plan.size == 0 => Body::from_bytes(bytes::Bytes::new()),
                None => return Err(unavailable()),
            };
            let output = DefaultObjectUsecase::with_context(app)
                .execute_put_object(envelope, plan.put_fields(body)?)
                .await?;
            return self.observe(store, output.version_id).await;
        }
        let (bucket, key) = plan.target()?;
        let input = dto::CompleteMultipartUploadInput {
            bucket,
            key,
            upload_id: UploadIdClaim::from_wire(self.native_id()?),
            if_none_match: plan.condition(),
            ..Default::default()
        };
        let parts = self
            .parts
            .values()
            .map(|part| {
                Ok(dto::CompletedPart {
                    part_number: part.number as i32,
                    e_tag: Some(stored_etag(part.native_etag.as_deref().ok_or_else(unavailable)?)),
                    ..Default::default()
                })
            })
            .collect::<S3Result<Vec<_>>>()?;
        let (output, _) = DefaultMultipartUsecase::with_context(app)
            .complete_multipart_with_origin(
                envelope,
                input,
                Some(dto::CompletedMultipartUpload { parts }),
                MultipartOrigin::Request,
            )
            .await?;
        self.observe(store, output.version_id).await
    }

    fn has_publication(&self, info: &StorageObjectInfo) -> S3Result<bool> {
        let expected = self.publication.as_ref().ok_or_else(unavailable)?.id;
        let id = try_get_consistent_str(&info.user_defined, "admin-publication-id").map_err(|_| unavailable())?;
        Ok(id.and_then(canonical_id) == Some(expected)
            && !info.delete_marker
            && info.get_actual_size().ok().and_then(|size| u64::try_from(size).ok()) == Some(self.plan.size))
    }

    async fn observe(&self, store: &Arc<ECStore>, version_id: Option<String>) -> S3Result<Value> {
        let id = self.publication.as_ref().ok_or_else(unavailable)?.id;
        let info = store
            .read_admin_publication(&self.plan.bucket, &self.plan.file.object, self.incarnation, id)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        if version_id.is_some() && version_id != s3_response_version_id(info.version_id) || !self.has_publication(&info)? {
            return Err(unavailable());
        }
        self.proof(&info).await
    }

    pub(super) async fn project_result(&self, req: &AdminRequest, proof: &Value) -> S3Result<Value> {
        let object = self
            .plan
            .object(proof.get("versionId").and_then(Value::as_str).map(str::to_owned));
        let mut result = json!({
            "object":self.plan.file.object,
            "sizeBytes":self.plan.size.to_string(),
            "revision":proof["revision"].as_str().ok_or_else(unavailable)?,
        });
        // A receipt confirms the write independently of the caller's current
        // read permission. Re-evaluate the exact version for optional fields.
        let mut read = object.request(req, Method::GET, "", HeaderMap::new())?;
        if let Some(info) = read.req_info_mut() {
            info.suppress_denial_log = true;
            info.suppress_denial_audit = true;
        }
        let server = req.envelope().server_context().ok_or_else(unavailable)?;
        let null_selector = (object.version_id.as_deref() == Some("null")).then(|| Uuid::nil().to_string());
        let selector = null_selector.as_deref().or(object.version_id.as_deref());
        if authorize_get_object(server, &mut read, &object.bucket, &object.object, selector)
            .await
            .is_ok()
        {
            for field in ["versionId", "contentEtag", "lastModified"] {
                if let Some(value) = proof.get(field).and_then(Value::as_str) {
                    result[field] = json!(value);
                }
            }
        }
        Ok(result)
    }

    async fn proof(&self, info: &StorageObjectInfo) -> S3Result<Value> {
        let file = &self.plan.file;
        let etag = read_response_etag(&self.plan.bucket, &file.object, &info.user_defined, info.etag.as_deref()).await;
        let mut value = json!({
            "object":file.object, "sizeBytes":self.plan.size.to_string(),
            "revision":crate::admin::handlers::inspection_v5::revision(self.incarnation, &file.object, info)?,
            "lastModified":info.mod_time.ok_or_else(unavailable)?.format(&Rfc3339).map_err(|_| unavailable())?,
        });
        if let Some(tag) = etag {
            value["contentEtag"] = json!(format!("\"{}\"", tag.trim_matches('"')));
        }
        if let Some(id) = s3_response_version_id(info.version_id) {
            value["versionId"] = json!(id);
        }
        Ok(value)
    }
}

impl Claim {
    pub(super) async fn open(&mut self, req: &mut AdminRequest) -> S3Result<Value> {
        if self.session()?.expired() {
            self.settle().await?;
            return self.session()?.render();
        }
        if self.session()?.state == State::Reserved {
            let row = self.session()?;
            if row.plan.multipart() {
                row.key.reauthorize(req, &self.store).await?;
                let start = row.plan.authorize_create(req).await?;
                row.check_generation(&start)?;
                self.held()?;
                let initial = DefaultMultipartUsecase::with_context(app_context_from_envelope(req.envelope()))
                    .prepare_admin_multipart_upload(start, row.plan.create_fields()?, row.allocation, row.created)
                    .await?;
                let digest = Sha256::digest(initial.as_bytes()).into();
                self.session_mut()?.prepared = Some((initial, digest));
            }
            self.session_mut()?.state = State::Prepared;
            self.save().await?;
        }
        if self.session()?.state == State::Prepared {
            let row = self.session()?;
            if let Some((initial, _)) = &row.prepared {
                #[cfg(test)]
                tests::disconnect(row.key.id, tests::Cut::BeforeDescriptor)?;
                row.key.reauthorize(req, &self.store).await?;
                row.authorize_write(req, &self.store).await?;
                self.held()?;
                self.store
                    .reserve_admin_multipart_descriptors(
                        &row.plan.bucket,
                        &row.plan.file.object,
                        initial,
                        &row.allocation_options(),
                    )
                    .await
                    .map_err(|_| unavailable())?;
                self.session_mut()?.state = State::Installing;
            } else {
                self.session_mut()?.state = State::Open;
            }
            self.save().await?;
        }
        if self.session()?.state == State::Installing {
            let row = self.session()?;
            #[cfg(test)]
            tests::disconnect(row.key.id, tests::Cut::BeforeInstall)?;
            row.key.reauthorize(req, &self.store).await?;
            row.authorize_write(req, &self.store).await?;
            self.held()?;
            let initial = row.prepared.as_ref().ok_or_else(unavailable)?.0.as_str();
            let proof = self
                .store
                .confirm_admin_multipart_installation(
                    &row.plan.bucket,
                    &row.plan.file.object,
                    row.incarnation,
                    row.allocation,
                    row.created,
                    Some(initial),
                )
                .await;
            if let Ok(proof) = proof {
                let row = self.session_mut()?;
                row.prepared = None;
                row.installation = Some(Installation {
                    upload_id: proof.upload_id,
                    pool: proof.pool,
                    set: proof.set,
                    write_quorum: proof.write_quorum,
                    data_dir: proof.data_dir,
                    version_id: proof.version_id,
                    source_digest: proof.source_digest,
                    disks: proof.disks,
                    eligible: proof.eligible,
                    installed: proof.installed,
                });
                row.state = State::Open;
                self.save().await?;
            }
        }
        let row = self.session()?;
        row.key.reauthorize(req, &self.store).await?;
        row.authorize_write(req, &self.store).await?;
        row.render()
    }

    pub(super) async fn complete(&mut self, req: &mut AdminRequest, input: Complete) -> S3Result<Value> {
        if self.session()?.settlement_pending() {
            self.settle().await?;
        }
        let row = self.session()?;
        row.authorize_publication(req, &self.store).await?;
        if let Some(rejected) = &row.rejected {
            return Err(if rejected == &input {
                s3_error!(PreconditionFailed)
            } else if rejected.request_id == input.request_id {
                request_id_reused()
            } else {
                conflict()
            });
        }
        if let Some(existing) = &row.publication {
            if existing.request != input {
                return Err(if existing.request.request_id == input.request_id {
                    request_id_reused()
                } else {
                    conflict()
                });
            }
            if let Some(result) = &existing.result {
                return row.project_result(req, result).await;
            }
            if row.state == State::Reconciling {
                // A lost PUT admission has no reversible source. Only native
                // MPU recovery can prove that a frozen publication may resume.
                let installation = row.installation.as_ref().ok_or_else(unavailable)?;
                let mut options = row.allocation_options();
                options.admin_publication_id = Some(existing.id);
                self.held()?;
                self.store
                    .recover_admin_multipart_publication(
                        &row.plan.bucket,
                        &row.plan.file.object,
                        &installation.upload_id,
                        installation.source_digest,
                        &options,
                    )
                    .await
                    .map_err(|_| unavailable())?;
            }
        } else {
            row.active()?;
            if input.etag != row.etag() {
                return Err(s3_error!(PreconditionFailed));
            }
            if !row.pending.is_empty() || row.parts.len() != row.plan.part_count as usize {
                return Err(s3_error!(InvalidPart));
            }
            row.verify_manifest(req, &self.store, &input).await?;
            let proof = Publication {
                request: input,
                id: Uuid::new_v4(),
                parts_revision: row.parts_revision,
                manifest_digest: row.manifest_digest()?,
                result: None,
                staging_released: false,
                effects: Default::default(),
            };
            let row = self.session_mut()?;
            row.publication = Some(proof);
            row.state = State::Finalizing;
            self.save().await?;
        }

        // Authorization must still hold when taking ownership of the only
        // native call. A denied preflight leaves FINALIZING resumable.
        let row = self.session()?;
        row.key.reauthorize(req, &self.store).await?;
        let mut envelope = row.authorize_publication(req, &self.store).await?;
        let multipart = row.plan.multipart();
        let resuming = row.state == State::Reconciling;
        let key = row.key;
        let id = row.publication.as_ref().ok_or_else(unavailable)?.id;
        if !multipart {
            self.arm_put(&mut envelope)?;
        } else if row.state == State::Finalizing {
            self.session_mut()?.state = State::Reconciling;
            self.save().await?;
        }
        self.held()?;
        #[cfg(test)]
        tests::disconnect(key.id, tests::Cut::BeforePublication)?;
        let outcome = self.session()?.publish(req, envelope, &self.store).await;
        if !multipart {
            // The native commit owner, not its HTTP waiter, made the CAS.
            *self = Self::acquire(self.store.clone(), self.guard.clone(), key).await?;
            let current = self.session()?;
            if current.publication.as_ref().is_none_or(|proof| proof.id != id)
                || (outcome.is_ok() && current.state != State::Reconciling)
            {
                return Err(unavailable());
            }
        }
        #[cfg(test)]
        let outcome = if outcome.is_ok() && tests::disconnect(key.id, tests::Cut::LatePrecondition).is_err() {
            Err(s3_error!(PreconditionFailed))
        } else {
            outcome
        };
        let result = match outcome {
            Ok(result) => result,
            Err(error) if error.code() == &S3ErrorCode::PreconditionFailed && self.session()?.plan.condition().is_some() => {
                if resuming || (!multipart && self.session()?.state == State::Reconciling) {
                    // A previous owner could have completed between source
                    // observation and this conditional attempt. Its immutable
                    // proof outranks our 412; absence is not a negative vote.
                    self.settle().await?;
                    let row = self.session()?;
                    row.key.reauthorize(req, &self.store).await?;
                    row.authorize_publication(req, &self.store).await?;
                    let result = row
                        .publication
                        .as_ref()
                        .and_then(|proof| proof.result.as_ref())
                        .ok_or_else(unavailable)?;
                    return row.project_result(req, result).await;
                }
                // If-None-Match was rejected under the native destination lock.
                // Never let the same command recreate a subsequently deleted key.
                let row = self.session_mut()?;
                row.rejected = Some(row.publication.take().ok_or_else(unavailable)?.request);
                row.state = State::Open;
                self.save().await?;
                return Err(error);
            }
            Err(error) => return Err(error),
        };
        #[cfg(test)]
        tests::disconnect(self.session()?.key.id, tests::Cut::AfterPublication)?;
        self.record_committed(result.clone(), false).await?;
        #[cfg(test)]
        tests::disconnect(self.session()?.key.id, tests::Cut::BeforeCleanup)?;
        self.settle().await?;
        let row = self.session()?;
        row.key.reauthorize(req, &self.store).await?;
        row.authorize_publication(req, &self.store).await?;
        row.project_result(req, &result).await
    }

    async fn record_committed(&mut self, result: Value, from_recovery: bool) -> S3Result<()> {
        let row = self.session_mut()?;
        let proof = row.publication.as_mut().ok_or_else(unavailable)?;
        proof.result = Some(result);
        if !from_recovery {
            proof.effects = super::settlement::Effects::Notify;
        }
        row.state = State::Completed;
        self.save().await
    }

    // Only reconcile a recorded attempt and release the service's private
    // staging chunks. No user object write or Abort is authorized by this path.
    pub(super) async fn settle(&mut self) -> S3Result<()> {
        if self.session()?.state == State::Reconciling {
            let Ok(result) = self.session()?.observe(&self.store, None).await else {
                return Ok(());
            };
            self.record_committed(result, true).await?;
        }
        if !self.session()?.settlement_pending() {
            if !self.session()?.needs_active_marker() {
                self.remove_active_marker().await;
            }
            return Ok(());
        }
        if self.session()?.state == State::Completed && !self.settle_effects().await? {
            return Ok(());
        }
        if self.session()?.expiration_due() && !self.session()?.retired {
            self.session_mut()?.retired = true;
            self.save().await?;
        }
        self.held()?;
        let (next, done) = self.session()?.cleanup_batch(&self.store).await;
        let row = self.session_mut()?;
        if done {
            row.cleanup_cursor = 0;
            if row.state == State::Completed {
                row.publication.as_mut().ok_or_else(unavailable)?.staging_released = true;
            } else {
                row.parts.clear();
                row.pending.clear();
                row.parts_revision = Uuid::new_v4();
                if row.state == State::CleanupPending {
                    row.state = State::Aborted;
                }
            }
        } else if next > row.cleanup_cursor {
            row.cleanup_cursor = next;
        } else {
            return Ok(());
        }
        self.save().await?;
        Ok(())
    }

    pub(super) async fn cancel(&mut self, req: &mut AdminRequest, input: Cancel, minimal: bool) -> S3Result<Value> {
        let row = self.session()?;
        row.authorize_abort(req, &self.store).await?;
        if !minimal {
            row.authorize_write(req, &self.store).await?;
        }
        if let Some(existing) = &row.cancellation {
            if *existing != input {
                return Err(if existing.request_id == input.request_id {
                    request_id_reused()
                } else {
                    conflict()
                });
            }
        } else {
            row.cancel_condition()?;
            if input.etag != row.etag() {
                return Err(s3_error!(PreconditionFailed));
            }
            let row = self.session_mut()?;
            row.cancellation = Some(input.clone());
            row.state = State::Aborting;
            self.save().await?;
        }
        if self.session()?.state == State::Aborting {
            let row = self.session()?;
            row.key.reauthorize(req, &self.store).await?;
            let abort = row.authorize_abort(req, &self.store).await?;
            self.held()?;
            let confirmed = if row.installation.is_some() {
                self.store
                    .admin_multipart_abort_confirmed(
                        &row.plan.bucket,
                        &row.plan.file.object,
                        row.incarnation,
                        row.allocation,
                        row.created,
                    )
                    .await
                    .map_err(|_| unavailable())?
            } else {
                false
            };
            let outcome = if confirmed {
                Ok(())
            } else {
                row.native_abort(req, abort).await
            };
            match outcome {
                Ok(()) => {
                    #[cfg(test)]
                    tests::disconnect(self.session()?.key.id, tests::Cut::AfterAbort)?;
                    self.session_mut()?.state = State::CleanupPending;
                    self.save().await?;
                }
                Err(error) if error.code() == &S3ErrorCode::AccessDenied => return Err(error),
                Err(_) => {}
            }
        }
        if self.session()?.state == State::CleanupPending {
            #[cfg(test)]
            tests::disconnect(self.session()?.key.id, tests::Cut::DuringCleanup)?;
            self.settle().await?;
        }
        let row = self.session()?;
        row.key.reauthorize(req, &self.store).await?;
        row.authorize_abort(req, &self.store).await?;
        if minimal {
            row.cancel_result(Some(&input.request_id))
        } else {
            row.authorize_write(req, &self.store).await?;
            row.render()
        }
    }
}
