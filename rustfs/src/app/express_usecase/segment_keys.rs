// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use rustfs_kms::types::ObjectEncryptionContext;
use rustfs_s3express::encryption::{DirectoryEncryptionEngine, DirectoryObjectEncryptionMeta, WrappedSegmentKey};
use rustfs_sse::{LocalSseDekProvider, SseDekProvider};

fn context(id: &DirectoryEncryptionIdentity) -> ObjectEncryptionContext {
    // A public key can be renamed. Bind the key envelope to the immutable storage identity.
    ObjectEncryptionContext::new(
        id.bucket_instance_id.to_string(),
        format!("{}/{}/{}", id.object_id, id.segment_id, id.attempt_id),
    )
}

fn unavailable() -> ExpressError {
    ExpressError::ServiceUnavailable("Express data key provider unavailable".into())
}

fn local_provider() -> Result<LocalSseDekProvider, ExpressError> {
    LocalSseDekProvider::new_from_env().map_err(|_| {
        ExpressError::ServiceUnavailable(
            "Express AES256 writes require a configured SSE-S3 master key or a default KMS key".into(),
        )
    })
}

async fn generate_dek(
    id: &DirectoryEncryptionIdentity,
    algorithm: DirectorySseAlgorithm,
    kms_key_id: Option<&str>,
) -> Result<([u8; 32], WrappedSegmentKey), ExpressError> {
    let ctx = context(id);
    let kms = rustfs_kms::get_global_encryption_service().await;
    if algorithm == DirectorySseAlgorithm::AwsKms || kms.as_ref().is_some_and(|k| k.get_default_key_id().is_some()) {
        if algorithm == DirectorySseAlgorithm::AwsKms && kms_key_id.is_none() {
            return Err(ExpressError::InvalidRequest("Missing directory KMS key ID".into()));
        }
        let (key, wrapped) = kms
            .ok_or_else(unavailable)?
            .create_data_key(&kms_key_id.map(str::to_owned), &ctx)
            .await
            .map_err(|_| unavailable())?;
        Ok((key.plaintext_key, WrappedSegmentKey::Kms(wrapped)))
    } else {
        let (key, wrapped) = local_provider()?
            .generate_sse_dek(&ctx, "")
            .await
            .map_err(|_| unavailable())?;
        Ok((key.plaintext_key, WrappedSegmentKey::Local(wrapped)))
    }
}

pub(super) async fn seal(
    id: &DirectoryEncryptionIdentity,
    algorithm: DirectorySseAlgorithm,
    kms_key_id: Option<&str>,
    bucket_key_enabled: bool,
    plaintext: Vec<u8>,
) -> Result<(Vec<u8>, DirectoryObjectEncryptionMeta), ExpressError> {
    let (plaintext_key, wrapped) = generate_dek(id, algorithm, kms_key_id).await?;
    let (encrypted, mut meta) = DirectoryEncryptionEngine::new(plaintext_key).seal_segment_owned(
        id,
        algorithm,
        kms_key_id,
        bucket_key_enabled,
        plaintext,
    )?;
    meta.wrapped_key = Some(wrapped);
    Ok((encrypted, meta))
}

pub(super) async fn seal_borrowed(
    id: &DirectoryEncryptionIdentity,
    algorithm: DirectorySseAlgorithm,
    kms_key_id: Option<&str>,
    bucket_key_enabled: bool,
    plaintext: &[u8],
) -> Result<(Vec<u8>, DirectoryObjectEncryptionMeta), ExpressError> {
    let (plaintext_key, wrapped) = generate_dek(id, algorithm, kms_key_id).await?;
    let (encrypted, mut meta) =
        DirectoryEncryptionEngine::new(plaintext_key).seal_segment(id, algorithm, kms_key_id, bucket_key_enabled, plaintext)?;
    meta.wrapped_key = Some(wrapped);
    Ok((encrypted, meta))
}

pub(super) async fn open(
    legacy: &DirectoryEncryptionEngine,
    id: &DirectoryEncryptionIdentity,
    meta: &DirectoryObjectEncryptionMeta,
    principal: &str,
    epoch: u64,
    data: Vec<u8>,
) -> Result<Vec<u8>, ExpressError> {
    let ctx = context(id);
    let provider = match (meta.format_version, &meta.wrapped_key) {
        (DirectoryEncryptionIdentity::FORMAT_V1, None) => {
            return legacy.open_segment_owned(id, meta, principal, epoch, now_unix_secs(), data);
        }
        (DirectoryEncryptionIdentity::FORMAT_WRAPPED, Some(WrappedSegmentKey::Local(wrapped)))
            if meta.algorithm == DirectorySseAlgorithm::Aes256 =>
        {
            DirectoryEncryptionEngine::new(
                local_provider()?
                    .decrypt_sse_dek(wrapped, "", &ctx)
                    .await
                    .map_err(|_| unavailable())?,
            )
        }
        (DirectoryEncryptionIdentity::FORMAT_WRAPPED, Some(WrappedSegmentKey::Kms(wrapped))) => {
            let key = rustfs_kms::get_global_encryption_service()
                .await
                .ok_or_else(unavailable)?
                .decrypt_data_key(wrapped, &ctx)
                .await
                .map_err(|_| unavailable())?;
            DirectoryEncryptionEngine::new(key.plaintext_key)
        }
        _ => return Err(ExpressError::InternalError("Invalid Express segment key envelope".into())),
    };
    provider.open_segment_owned(id, meta, principal, epoch, now_unix_secs(), data)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn legacy_segment_is_readable_but_missing_wrapping_metadata_is_not_legacy() {
        let e = DirectoryEncryptionEngine::new([42; 32]);
        let id = DirectoryEncryptionIdentity {
            bucket_instance_id: Uuid::new_v4(),
            object_id: Uuid::new_v4(),
            attempt_id: Uuid::new_v4(),
            segment_id: 0,
            format_version: 1,
        };
        let (bytes, mut meta) = e
            .seal_segment(&id, DirectorySseAlgorithm::Aes256, None, false, b"original")
            .expect("seal v1");
        assert_eq!(open(&e, &id, &meta, "reader", 1, bytes.clone()).await.expect("legacy read"), b"original");
        meta.format_version = DirectoryEncryptionIdentity::FORMAT_WRAPPED;
        assert!(open(&e, &id, &meta, "reader", 1, bytes).await.is_err());
    }
}
