// Copyright 2024 RustFS Team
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

//! Vault-wrapped bucket key plus a separately sealed, object-specific DEK.

use crate::error::{SseError, kms_operation_error};
use crate::kms::kms_backed::kms_unwrap_error;
use aes_gcm::aead::{AeadInOut, KeyInit};
use aes_gcm::{Aes256Gcm, Key, Nonce, Tag};
use rustfs_kms::DataKey;
use rustfs_kms::service::ObjectEncryptionService;
use rustfs_kms::types::ObjectEncryptionContext;
use rustfs_s3_types::S3ErrorCode;
use std::collections::{BTreeMap, HashMap};

const MAGIC: &[u8] = b"RUSTFS-BUCKET-KEY\0";
const VERSION: u8 = 1;
const MAX_WRAPPED_KEY: usize = 16 * 1024;

/// Layout after the discriminator: version, nonce, sealed DEK, tag, Vault envelope.
/// The underlying KMS envelope can be rewrapped without touching the sealed DEK.
pub(crate) struct BucketEnvelope<'a> {
    nonce: &'a [u8; 12],
    sealed: &'a [u8; 32],
    tag: &'a [u8; 16],
    pub(crate) wrapped_bucket_key: &'a [u8],
}

impl<'a> BucketEnvelope<'a> {
    pub(crate) fn parse(input: &'a [u8]) -> Result<Option<Self>, SseError> {
        let Some(body) = input.strip_prefix(MAGIC) else {
            return Ok(None);
        };
        let invalid = || SseError::internal("Invalid or unsupported SSE-KMS bucket key envelope");
        let Some((&VERSION, body)) = body.split_first() else {
            return Err(invalid());
        };
        let (nonce, body) = body.split_first_chunk().ok_or_else(invalid)?;
        let (sealed, body) = body.split_first_chunk().ok_or_else(invalid)?;
        let (tag, wrapped_bucket_key) = body.split_first_chunk().ok_or_else(invalid)?;
        if wrapped_bucket_key.is_empty() || wrapped_bucket_key.len() > MAX_WRAPPED_KEY {
            return Err(invalid());
        }
        Ok(Some(Self {
            nonce,
            sealed,
            tag,
            wrapped_bucket_key,
        }))
    }

    pub(crate) fn with_wrapped_key(&self, wrapped: &[u8]) -> Result<Vec<u8>, SseError> {
        if wrapped.is_empty() || wrapped.len() > MAX_WRAPPED_KEY {
            return Err(SseError::internal("Invalid SSE-KMS wrapped bucket key length"));
        }
        Ok([MAGIC, &[VERSION], self.nonce, self.sealed, self.tag, wrapped].concat())
    }
}

pub(crate) fn bucket_context(
    bucket: &str,
    provided: Option<&HashMap<String, String>>,
) -> Result<ObjectEncryptionContext, SseError> {
    let mut context = ObjectEncryptionContext::new(bucket.to_owned(), String::new());
    context.encryption_context = provided.cloned().unwrap_or_default();
    let arn = format!("arn:aws:s3:::{bucket}");
    if context
        .encryption_context
        .get("aws:s3:arn")
        .is_some_and(|value| value != &arn)
    {
        return Err(SseError {
            code: S3ErrorCode::InvalidArgument,
            message: "The aws:s3:arn encryption context must name the bucket when using an S3 Bucket Key".to_owned(),
            source: None,
        });
    }
    context.encryption_context.insert("aws:s3:arn".to_owned(), arn);
    Ok(context)
}

fn object_aad(context: &ObjectEncryptionContext, object: &str, key_id: &str) -> Result<Vec<u8>, SseError> {
    let canonical: BTreeMap<_, _> = context.encryption_context.iter().collect();
    serde_json::to_vec(&("rustfs-sse-bucket-key-v1", &context.bucket, object, key_id, canonical)).map_err(SseError::internal)
}

pub(crate) async fn wrap_object_dek(
    service: &ObjectEncryptionService,
    bucket: &str,
    object: &str,
    key_id: &str,
    requester: Option<&str>,
    provided: Option<&HashMap<String, String>>,
) -> Result<(DataKey, Vec<u8>), SseError> {
    let context = bucket_context(bucket, provided)?;
    let aad = object_aad(&context, object, key_id)?;
    let (bucket_key, wrapped_bucket_key, nonce) = service
        .bucket_key_for_write(key_id, requester, &context)
        .await
        .map_err(kms_operation_error)?;
    let dek = DataKey {
        plaintext_key: rand::random(),
        nonce: rand::random(),
    };
    let mut sealed = dek.clone();
    let tag = Aes256Gcm::new(&Key::<Aes256Gcm>::from(bucket_key.plaintext_key))
        .encrypt_inout_detached(&Nonce::from(nonce), &aad, sealed.plaintext_key.as_mut_slice().into())
        .map_err(|_| SseError::internal("Failed to seal the SSE-KMS object key"))?;
    let tag: [u8; 16] = tag.into();
    let envelope = BucketEnvelope {
        nonce: &nonce,
        sealed: &sealed.plaintext_key,
        tag: &tag,
        wrapped_bucket_key: &wrapped_bucket_key,
    };
    Ok((dek, envelope.with_wrapped_key(&wrapped_bucket_key)?))
}

pub(crate) async fn unwrap_object_dek(
    service: &ObjectEncryptionService,
    bucket: &str,
    object: &str,
    key_id: &str,
    requester: Option<&str>,
    provided: Option<&HashMap<String, String>>,
    envelope: &BucketEnvelope<'_>,
) -> Result<[u8; 32], SseError> {
    let context = bucket_context(bucket, provided)?;
    let aad = object_aad(&context, object, key_id)?;
    let bucket_key = service
        .bucket_key_for_read(key_id, requester, envelope.wrapped_bucket_key, &context)
        .await
        .map_err(kms_unwrap_error)?;
    let mut dek = DataKey {
        plaintext_key: *envelope.sealed,
        nonce: [0; 12],
    };
    Aes256Gcm::new(&Key::<Aes256Gcm>::from(bucket_key.plaintext_key))
        .decrypt_inout_detached(
            &Nonce::from(*envelope.nonce),
            &aad,
            dek.plaintext_key.as_mut_slice().into(),
            &Tag::from(*envelope.tag),
        )
        .map_err(|_| SseError::internal("Failed to open the SSE-KMS object key"))?;
    Ok(dek.plaintext_key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn bucket_envelope_parser_only_accepts_bounded_current_records(body in prop::collection::vec(any::<u8>(), 0..18000)) {
            let bytes = [MAGIC, body.as_slice()].concat();
            let supported = body.first() == Some(&VERSION) && (62..=61 + MAX_WRAPPED_KEY).contains(&body.len());
            let result = BucketEnvelope::parse(&bytes);
            prop_assert_eq!(result.is_ok(), supported);
            if let Ok(Some(record)) = result {
                prop_assert_eq!(record.with_wrapped_key(record.wrapped_bucket_key).expect("bounded envelope"), bytes);
            }
        }
    }

    struct Host {
        service: std::sync::Arc<ObjectEncryptionService>,
        writes_enabled: bool,
        bucket_config_unavailable: bool,
    }

    #[async_trait::async_trait]
    impl crate::SseHost for Host {
        async fn encryption_service(&self) -> Option<std::sync::Arc<ObjectEncryptionService>> {
            Some(self.service.clone())
        }
        fn kms_service_manager(&self) -> Option<std::sync::Arc<rustfs_kms::KmsServiceManager>> {
            None
        }
        fn bucket_key_writes_enabled(&self) -> bool {
            self.writes_enabled
        }
        async fn bucket_encryption(&self, _: &str) -> Result<Option<crate::BucketEncryption>, SseError> {
            if self.bucket_config_unavailable {
                return Err(SseError::internal("test bucket encryption lookup failed"));
            }
            Ok(Some(crate::BucketEncryption {
                bucket_key_enabled: true,
                default_rule: Some(crate::BucketDefaultEncryption {
                    sse_algorithm: "aws:kms".to_owned(),
                    kms_master_key_id: Some("fixture-key".to_owned()),
                }),
            }))
        }
        fn kms_key_authorizer(&self) -> &dyn crate::KmsKeyAuthorizer {
            panic!("this test supplies its per-request authorizer")
        }
    }

    fn write<'a>(object: &'a str, principal: &'a crate::SseKmsPrincipal) -> crate::EncryptionRequest<'a> {
        crate::EncryptionRequest {
            bucket: "fixture-bucket",
            key: object,
            server_side_encryption: None,
            ssekms_key_id: None,
            ssekms_context: None,
            sse_customer_algorithm: None,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            content_size: 12,
            principal: Some(principal),
        }
    }

    fn read<'a>(
        bucket: &'a str,
        object: &'a str,
        metadata: &'a HashMap<String, String>,
        principal: &'a crate::SseKmsPrincipal,
    ) -> crate::DecryptionRequest<'a> {
        crate::DecryptionRequest {
            bucket,
            key: object,
            metadata,
            sse_customer_key: None,
            sse_customer_key_md5: None,
            principal: Some(principal),
        }
    }

    fn wrapped_root(material: &crate::EncryptionMaterial) -> &[u8] {
        BucketEnvelope::parse(material.encrypted_data_key.as_deref().expect("encrypted DEK"))
            .expect("valid envelope")
            .expect("Bucket Key")
            .wrapped_bucket_key
    }

    async fn fixture_host(backend_kind: rustfs_kms::config::KmsBackend, writes_enabled: bool) -> Host {
        use base64_simd::STANDARD as BASE64;
        use rustfs_kms::backends::static_kms::StaticKmsBackend;
        use rustfs_kms::config::KmsConfig;
        use std::sync::Arc;

        // Use a local encryption implementation as the KMS test double.
        let mut config = KmsConfig::static_kms("fixture-key".into(), BASE64.encode_to_string([0x86; 32]));
        let backend = Arc::new(StaticKmsBackend::new(config.clone()).await.expect("static fixture backend"));
        config.backend = backend_kind;
        Host {
            service: Arc::new(ObjectEncryptionService::new(rustfs_kms::KmsManager::new(backend, config))),
            writes_enabled,
            bucket_config_unavailable: false,
        }
    }

    #[tokio::test]
    async fn bucket_key_writes_require_server_opt_in_and_a_supported_backend() {
        use rustfs_kms::config::KmsBackend;

        let _guard = crate::tests::lock_sse_test_state().await;
        let authorizer = crate::testing::RecordingKmsKeyAuthorizer::new(true);
        let alice = crate::SseKmsPrincipal::for_test("alice", true, authorizer);
        let mut transit = fixture_host(KmsBackend::VaultTransit, false).await;
        let static_host = fixture_host(KmsBackend::Static, true).await;
        for host in [&transit, &static_host] {
            let material = crate::sse_encryption_with_bucket_key(host, write("legacy-format", &alice), None)
                .await
                .expect("bucket setting cannot force new-format writes")
                .expect("ordinary SSE-KMS");
            assert_eq!(material.kms_key_id.as_deref(), Some("fixture-key"));
            let metadata = crate::encryption_material_to_metadata(&material).expect("ordinary metadata");
            assert_eq!(crate::stored_bucket_key_enabled(&metadata), None);
            let opened = crate::sse_decryption(host, read("fixture-bucket", "legacy-format", &metadata, &alice))
                .await
                .expect("ordinary SSE-KMS stays readable")
                .expect("encrypted object");
            assert_eq!(opened.key_bytes, material.key_bytes);

            let mut explicit = write("explicit-bucket-key", &alice);
            explicit.server_side_encryption = Some("aws:kms".into());
            explicit.ssekms_key_id = Some("fixture-key".into());
            let error = crate::sse_encryption_with_bucket_key(host, explicit, Some(true))
                .await
                .expect_err("an explicit Bucket Key request must fail closed when writes are unavailable");
            assert_eq!(error.code, S3ErrorCode::InvalidRequest);

            let error = crate::sse_encryption_with_bucket_key(host, write("missing-algorithm", &alice), Some(true))
                .await
                .expect_err("bucket-key override requires an explicit aws:kms request");
            assert_eq!(error.code, S3ErrorCode::InvalidArgument);
        }

        transit.writes_enabled = true;
        let written = crate::sse_encryption(&transit, write("new-format", &alice))
            .await
            .expect("opt-in enables Bucket Key writes")
            .expect("encrypted object");
        let metadata = crate::encryption_material_to_metadata(&written).expect("Bucket Key metadata");
        assert_eq!(crate::stored_bucket_key_enabled(&metadata), Some(true));

        let mut explicit = write("explicit-supported-bucket-key", &alice);
        explicit.server_side_encryption = Some("aws:kms".into());
        explicit.ssekms_key_id = Some("fixture-key".into());
        let explicit_material = crate::sse_encryption_with_bucket_key(&transit, explicit, Some(true))
            .await
            .expect("opt-in and supported backend honor an explicit Bucket Key request")
            .expect("encrypted object");
        let explicit_metadata = crate::encryption_material_to_metadata(&explicit_material).expect("Bucket Key metadata");
        assert_eq!(crate::stored_bucket_key_enabled(&explicit_metadata), Some(true));
        transit.writes_enabled = false;
        let opened = crate::sse_decryption(&transit, read("fixture-bucket", "new-format", &metadata, &alice))
            .await
            .expect("disabling new-format writes does not disable reads")
            .expect("encrypted object");
        assert_eq!(opened.key_bytes, written.key_bytes);
    }

    #[tokio::test]
    async fn explicit_kms_key_inherits_the_bucket_preference_without_requiring_it() {
        use crate::core::s3::scheme::prepare_sse_configuration;

        let mut host = fixture_host(rustfs_kms::config::KmsBackend::VaultTransit, true).await;
        for (unavailable, server_enabled, requested, expected) in [
            (false, true, None, true),
            (false, true, Some(false), false),
            (true, true, None, false),
            (true, true, Some(true), true),
            (true, true, Some(false), false),
            (true, false, None, false),
        ] {
            host.bucket_config_unavailable = unavailable;
            host.writes_enabled = server_enabled;
            let config = prepare_sse_configuration(
                &host,
                "fixture-bucket",
                Some("aws:kms".into()),
                Some("explicit-key".into()),
                requested,
            )
            .await
            .expect("explicit key does not require bucket defaults")
            .expect("explicit SSE-KMS");
            assert_eq!(config.effective_kms_key_id.as_deref(), Some("explicit-key"));
            assert_eq!(config.bucket_key_enabled, expected);
        }

        let error = prepare_sse_configuration(&host, "fixture-bucket", Some("aws:kms".into()), None, Some(false))
            .await
            .expect_err("bucket settings are required to resolve the default key");
        assert_eq!(error.code, S3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn bucket_key_reuse_does_not_share_object_deks_or_bypass_authorization() {
        let _guard = crate::tests::lock_sse_test_state().await;
        let host = fixture_host(rustfs_kms::config::KmsBackend::VaultTransit, true).await;
        let allowed = crate::testing::RecordingKmsKeyAuthorizer::new(true);
        let alice = crate::SseKmsPrincipal::for_test("alice", true, allowed.clone());
        let bob = crate::SseKmsPrincipal::for_test("bob", true, allowed);
        let denied = crate::SseKmsPrincipal::for_test("alice", true, crate::testing::RecordingKmsKeyAuthorizer::new(false));

        let first = crate::sse_encryption(&host, write("first", &alice))
            .await
            .expect("first write")
            .expect("SSE-KMS");
        let second = crate::sse_encryption(&host, write("second", &alice))
            .await
            .expect("second write")
            .expect("SSE-KMS");
        let third = crate::sse_encryption(&host, write("third", &bob))
            .await
            .expect("other requester's write")
            .expect("SSE-KMS");
        assert_eq!(wrapped_root(&first), wrapped_root(&second));
        assert_ne!(first.key_bytes, second.key_bytes);
        assert_ne!(wrapped_root(&first), wrapped_root(&third));

        let mut opt_out_request = write("old", &alice);
        opt_out_request.server_side_encryption = Some("aws:kms".to_owned());
        let ordinary = crate::sse_encryption_with_bucket_key(&host, opt_out_request, Some(false))
            .await
            .expect("per-object opt out")
            .expect("ordinary SSE-KMS");
        assert!(
            BucketEnvelope::parse(ordinary.encrypted_data_key.as_deref().expect("ordinary envelope"))
                .expect("valid envelope")
                .is_none()
        );

        for bucket_key in [true, false] {
            let mut sse_s3_request = write("aes", &alice);
            sse_s3_request.server_side_encryption = Some("AES256".to_owned());
            let error = crate::sse_encryption_with_bucket_key(&host, sse_s3_request, Some(bucket_key))
                .await
                .expect_err("bucket-key header requires aws:kms");
            assert_eq!(error.code, S3ErrorCode::InvalidArgument, "bucket_key={bucket_key}");
        }

        for (object, material) in [("first", &first), ("second", &second), ("old", &ordinary)] {
            let metadata = crate::encryption_material_to_metadata(material).expect("write metadata");
            assert_eq!(crate::stored_bucket_key_enabled(&metadata), (object != "old").then_some(true));
            let opened = crate::sse_decryption(&host, read("fixture-bucket", object, &metadata, &alice))
                .await
                .expect("read after writing")
                .expect("encrypted object");
            assert_eq!(opened.key_bytes, material.key_bytes);
        }
        let metadata = crate::encryption_material_to_metadata(&first).expect("write metadata");
        let request_id = "bucket-key-audit-success";
        let audit = crate::KmsRequestAuditScope::register(request_id);
        let reader = alice.clone().with_request_id(request_id);
        crate::authorize_sse_kms_object_read(&host, Some(&reader), &metadata)
            .await
            .expect("authorize before unwrap");
        assert!(audit.audit_tags().is_empty(), "a successful precheck does not record an unwrap");
        crate::sse_decryption(&host, read("fixture-bucket", "first", &metadata, &reader))
            .await
            .expect("warm Bucket Key read")
            .expect("encrypted object");
        let after_unwrap = audit.audit_tags();
        assert!(
            after_unwrap
                .iter()
                .any(|(tag, value)| *tag == "kmsOutcome" && value == "success")
        );
        assert!(
            after_unwrap
                .iter()
                .any(|(tag, value)| *tag == "kmsKeyId" && value == "fixture-key")
        );
        crate::classify_sse_read_response(&host, read("fixture-bucket", "first", &metadata, &reader))
            .await
            .expect("response SSE headers")
            .expect("encrypted object");
        assert_eq!(audit.audit_tags(), after_unwrap, "classification must not duplicate the KMS audit tags");

        let request_id = "bucket-key-audit-denial";
        let audit = crate::KmsRequestAuditScope::register(request_id);
        let denied = denied.with_request_id(request_id);
        let err = crate::sse_decryption(&host, read("fixture-bucket", "first", &metadata, &denied))
            .await
            .expect_err("authorization before a warm cache lookup");
        assert_eq!(err.code, S3ErrorCode::AccessDenied);
        assert!(
            audit
                .audit_tags()
                .iter()
                .any(|(tag, value)| *tag == "kmsOutcome" && value == "failure")
        );
        for (bucket, object) in [("fixture-bucket", "second"), ("another-bucket", "first")] {
            assert!(
                crate::sse_decryption(&host, read(bucket, object, &metadata, &alice))
                    .await
                    .is_err()
            );
        }

        host.service.clear_cache().await.expect("invalidate cached bucket keys");
        let after_clear = crate::sse_encryption(&host, write("fourth", &alice))
            .await
            .expect("write after invalidation")
            .expect("SSE-KMS");
        assert_ne!(wrapped_root(&first), wrapped_root(&after_clear));
    }

    #[test]
    fn bucket_context_and_object_binding_are_distinct() {
        let context = bucket_context("demo", None).expect("bucket context");
        assert_eq!(context.encryption_context["aws:s3:arn"], "arn:aws:s3:::demo");
        let aad = object_aad(&context, "one", "cmk").expect("object AAD");
        assert_ne!(aad, object_aad(&context, "two", "cmk").expect("distinct object AAD"));
        assert_ne!(aad, object_aad(&context, "one", "other").expect("distinct KMS key AAD"));
        assert!(bucket_context("demo", Some(&HashMap::from([("aws:s3:arn".into(), "arn:aws:s3:::other".into())]))).is_err());
    }
}
