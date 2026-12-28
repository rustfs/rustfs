// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use rustfs_s3_types::s3_error;
use zeroize::Zeroizing;

pub(in crate::admin::handlers) struct ArchiveUploads(Caller);

pub(in crate::admin::handlers) struct Archive {
    pub revision: Uuid,
    pub expires: OffsetDateTime,
    pub digest: String,
    pub body: Zeroizing<Vec<u8>>,
}

pub(in crate::admin::handlers) fn parse_name(name: &str) -> S3Result<Uuid> {
    name.strip_prefix("uploads/")
        .and_then(|value| value.strip_prefix(BUCKET_UPLOAD_PREFIX))
        .and_then(canonical_id)
        .ok_or_else(|| s3_error!(InvalidArgument, "expected a bucket metadata upload"))
}

pub(in crate::admin::handlers) fn parse_kms_name(name: &str) -> S3Result<Uuid> {
    name.strip_prefix("uploads/")
        .and_then(|value| value.strip_prefix(KMS_UPLOAD_PREFIX))
        .and_then(canonical_id)
        .ok_or_else(|| s3_error!(InvalidArgument, "expected a KMS restore upload"))
}

pub(in crate::admin::handlers) fn parse_tls_name(name: &str) -> S3Result<Uuid> {
    name.strip_prefix("uploads/")
        .and_then(|value| value.strip_prefix(TLS_UPLOAD_PREFIX))
        .and_then(canonical_id)
        .ok_or_else(|| s3_error!(InvalidArgument, "expected a TLS certificate upload"))
}

pub(in crate::admin::handlers) fn parse_inspection_name(name: &str) -> S3Result<Uuid> {
    name.strip_prefix("uploads/")
        .and_then(|value| value.strip_prefix(INSPECTION_UPLOAD_PREFIX))
        .and_then(canonical_id)
        .ok_or_else(|| s3_error!(InvalidArgument, "expected an inspection public key upload"))
}

fn validate_archive_read(
    sealed: &[u8],
    expires: OffsetDateTime,
    now: OffsetDateTime,
    expected_etag: &str,
    actual_etag: Option<&str>,
) -> S3Result<()> {
    // Retirement between the metadata and payload reads also changes the storage ETag.
    if sealed.len() <= 1 || expires <= now {
        return Err(not_found());
    }
    if actual_etag != Some(expected_etag) {
        return Err(conflict());
    }
    Ok(())
}

impl ArchiveUploads {
    pub(in crate::admin::handlers) async fn inspection(req: &mut AdminRequest) -> S3Result<Self> {
        Caller::authenticate(req, Purpose::InspectionPublicKey).await.map(Self)
    }

    pub(in crate::admin::handlers) async fn tls_publish(req: &mut AdminRequest) -> S3Result<Self> {
        Caller::authenticate(req, Purpose::TlsCertificatePublish).await.map(Self)
    }

    pub(in crate::admin::handlers) async fn authorize_tls_operation(req: &AdminRequest, store: Arc<ECStore>) -> S3Result<Self> {
        Caller::authorize(req, store, Purpose::TlsCertificatePublish, None)
            .await
            .map(Self)
    }

    pub(in crate::admin::handlers) async fn kms_restore(req: &mut AdminRequest) -> S3Result<Self> {
        Caller::authenticate(req, Purpose::KmsRestore).await.map(Self)
    }

    pub(in crate::admin::handlers) async fn bucket_metadata(req: &AdminRequest, store: Arc<ECStore>, id: Uuid) -> S3Result<Self> {
        Caller::authorize_upload(req, store, Purpose::BucketMetadataImport, id)
            .await
            .map(Self)
    }

    pub(in crate::admin::handlers) fn bucket(&self) -> Option<&str> {
        self.0.bucket.as_deref()
    }

    pub(in crate::admin::handlers) async fn authenticate_iam(req: &mut AdminRequest) -> S3Result<Self> {
        Caller::authenticate(req, Purpose::IamImport).await.map(Self)
    }

    pub(in crate::admin::handlers) async fn reauthorize(&self, req: &mut AdminRequest) -> S3Result<()> {
        self.0.reauthorize(req).await
    }

    pub(in crate::admin::handlers) fn store(&self) -> &Arc<ECStore> {
        &self.0.store
    }

    pub(in crate::admin::handlers) fn lock(&self) -> String {
        self.0.lock()
    }

    pub(in crate::admin::handlers) async fn read(&self, req: &mut AdminRequest, id: Uuid) -> S3Result<Archive> {
        self.0.reauthorize(req).await?;
        let StoredUpload { upload, storage_etag } = self.0.active_upload(id).await?;
        if upload.state != State::Ready {
            return Err(conflict());
        }
        let (sealed, info) = com::read_config_limited_preserve_empty_with_metadata_opts(
            self.store().clone(),
            &self.0.record(id),
            &StorageObjectOptions::default(),
            self.0.purpose.limit() + 128 * 1024,
        )
        .await
        .map_err(|_| unavailable())?;
        validate_archive_read(&sealed, upload.expires, OffsetDateTime::now_utc(), &storage_etag, info.etag.as_deref())?;
        let app = app_context_from_envelope(req.envelope())
            .filter(|app| Arc::ptr_eq(&app.object_store(), self.store()))
            .ok_or_else(unavailable)?;
        let root = app
            .action_credentials_ref()
            .get_shared()
            .map(|credential| credential.secret_key.as_bytes().to_vec())
            .filter(|key| !key.is_empty());
        let keys: Vec<_> = rustfs_iam::keyring::decrypt_keys()
            .into_iter()
            .chain(root)
            .map(Zeroizing::new)
            .collect();
        tokio::task::spawn_blocking(move || {
            let body = keys
                .iter()
                .find_map(|key| rustfs_crypto::decrypt_stream_io(key, &sealed).ok())
                .map(Zeroizing::new)
                .ok_or_else(unavailable)?;
            if !upload.binding.matches(&body, upload.binding.size()?) {
                return Err(unavailable());
            }
            Ok(Archive {
                revision: upload.revision,
                expires: upload.expires,
                digest: upload.binding.sha256,
                body,
            })
        })
        .await
        .map_err(|_| unavailable())?
    }

    // The caller serializes apply with upload writes/deletion and makes the
    // request claim durable before consuming the encrypted archive.
    pub(in crate::admin::handlers) async fn consume(&self, req: &mut AdminRequest, id: Uuid, revision: Uuid) -> S3Result<()> {
        self.0.reauthorize(req).await?;
        let StoredUpload {
            mut upload,
            storage_etag,
        } = self.0.active_upload(id).await?;
        if upload.state != State::Ready || upload.revision != revision {
            return Err(conflict());
        }
        upload.change_state(State::Consumed);
        self.0.save_upload(id, &upload, Some(storage_etag), None).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archive_read_distinguishes_retirement_from_a_live_revision_conflict() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let expires = now + UPLOAD_LIFETIME;
        for (payload, deadline) in [(&[0][..], expires), (&b"sealed"[..], now)] {
            let error = validate_archive_read(payload, deadline, now, "ready", Some("changed")).unwrap_err();
            assert_eq!(error.status_code(), Some(StatusCode::NOT_FOUND));
        }
        let conflict = validate_archive_read(b"sealed", expires, now, "ready", Some("changed")).unwrap_err();
        assert_eq!(conflict.status_code(), Some(StatusCode::CONFLICT));
        assert_eq!(conflict.code().as_str(), UPLOAD_STATE_CHANGED);
        validate_archive_read(b"sealed", expires, now, "ready", Some("ready")).unwrap();
    }

    #[test]
    fn metadata_import_never_accepts_an_iam_upload_name_or_url() {
        let id = Uuid::new_v4();
        let name = Purpose::BucketMetadataImport.name(id);
        assert_eq!(parse_name(&name).unwrap(), id);
        for invalid in [
            Purpose::IamImport.name(id),
            format!("https://example.invalid/{name}"),
            format!("{name}/"),
            format!("{name}?version=2"),
        ] {
            assert!(parse_name(&invalid).is_err());
        }
    }
}
