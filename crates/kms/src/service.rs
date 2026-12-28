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

//! Object encryption service for S3-compatible encryption

use crate::api_types::{
    TagKeyRequest, TagKeyResponse, UntagKeyRequest, UntagKeyResponse, UpdateKeyDescriptionRequest, UpdateKeyDescriptionResponse,
};
use crate::cache::KmsCacheStats;
use crate::encryption::ciphers::{create_cipher, generate_iv};
use crate::encryption::context_aad;
use crate::error::{KmsError, Result};
use crate::manager::KmsManager;
use crate::types::*;
use jiff::ZonedDateTime;
use md5::{Digest as Md5Digest, Md5};
use rand::random;
use rustfs_utils::http::object_encryption_keys::{
    INTERNAL_ENCRYPTION_ALGORITHM_HEADER, INTERNAL_ENCRYPTION_CONTEXT_HEADER, INTERNAL_ENCRYPTION_IV_HEADER,
    INTERNAL_ENCRYPTION_KEY_HEADER, INTERNAL_ENCRYPTION_KEY_ID_HEADER, INTERNAL_ENCRYPTION_TAG_HEADER,
};
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Cursor;
use tokio::io::{AsyncRead, AsyncReadExt};
use tracing::debug;
use zeroize::Zeroize;

fn md5_hex(input: impl AsRef<[u8]>) -> String {
    let mut hasher = Md5::new();
    hasher.update(input.as_ref());
    hex_simd::encode_to_string(hasher.finalize(), hex_simd::AsciiCase::Lower)
}

/// Data key for object encryption
/// SECURITY: This struct automatically zeros sensitive key material when dropped
#[derive(Debug, Clone)]
pub struct DataKey {
    /// 256-bit encryption key - automatically zeroed on drop
    pub plaintext_key: [u8; 32],
    /// 96-bit nonce for GCM mode - not secret so no need to zero
    pub nonce: [u8; 12],
}

// SECURITY: Implement Drop to automatically zero sensitive key material
impl Drop for DataKey {
    fn drop(&mut self) {
        self.plaintext_key.zeroize();
    }
}

/// Service for encrypting and decrypting S3 objects with KMS integration
pub struct ObjectEncryptionService {
    pub(crate) kms_manager: KmsManager,
}

fn canonical_bucket_path(bucket: &str, object_key: &str) -> String {
    let bucket = bucket.trim_matches('/');
    let object_key = object_key.trim_matches('/');
    if object_key.is_empty() {
        bucket.to_string()
    } else if bucket.is_empty() {
        object_key.to_string()
    } else {
        format!("{bucket}/{object_key}")
    }
}

pub(crate) fn request_encryption_context(context: &ObjectEncryptionContext) -> HashMap<String, String> {
    if context.encryption_context.is_empty() {
        let mut enc_context = HashMap::with_capacity(1);
        enc_context.insert(context.bucket.clone(), canonical_bucket_path(&context.bucket, &context.object_key));
        return enc_context;
    }
    let mut enc_context = context.encryption_context.clone();
    if !enc_context.contains_key(context.bucket.as_str()) {
        enc_context.insert(context.bucket.clone(), canonical_bucket_path(&context.bucket, &context.object_key));
    }
    enc_context
}

/// Result of object encryption
#[derive(Debug, Clone)]
pub struct EncryptionResult {
    /// Encrypted data
    pub ciphertext: Vec<u8>,
    /// Encryption metadata to be stored with the object
    pub metadata: EncryptionMetadata,
}

impl ObjectEncryptionService {
    /// Create a new object encryption service
    ///
    /// # Arguments
    /// * `kms_manager` - KMS manager to use for key operations
    ///
    /// # Returns
    /// New ObjectEncryptionService instance
    ///
    pub fn new(kms_manager: KmsManager) -> Self {
        Self { kms_manager }
    }

    /// Create a new master key (delegates to KMS manager)
    ///
    /// # Arguments
    /// * `request` - CreateKeyRequest with key parameters
    ///
    /// # Returns
    /// CreateKeyResponse with created key details
    ///
    pub async fn create_key(&self, request: CreateKeyRequest) -> Result<CreateKeyResponse> {
        self.kms_manager.create_key(request).await
    }

    /// Create a new master key on behalf of `context`'s principal
    ///
    /// # Arguments
    /// * `request` - CreateKeyRequest with key parameters
    /// * `context` - Identity and correlation data recorded in the audit trail
    ///
    /// # Returns
    /// CreateKeyResponse with created key details
    ///
    pub async fn create_key_with_context(
        &self,
        request: CreateKeyRequest,
        context: &OperationContext,
    ) -> Result<CreateKeyResponse> {
        self.kms_manager.create_key_with_context(request, context).await
    }

    /// Describe a master key (delegates to KMS manager)
    ///
    /// # Arguments
    /// * `request` - DescribeKeyRequest with key ID
    ///
    /// # Returns
    /// DescribeKeyResponse with key metadata
    ///
    pub async fn describe_key(&self, request: DescribeKeyRequest) -> Result<DescribeKeyResponse> {
        self.kms_manager.describe_key(request).await
    }

    /// Describe a master key on behalf of `context`'s principal
    ///
    /// # Arguments
    /// * `request` - DescribeKeyRequest with key ID
    /// * `context` - Identity and correlation data recorded in the audit trail
    ///
    /// # Returns
    /// DescribeKeyResponse with key metadata
    ///
    pub async fn describe_key_with_context(
        &self,
        request: DescribeKeyRequest,
        context: &OperationContext,
    ) -> Result<DescribeKeyResponse> {
        self.kms_manager.describe_key_with_context(request, context).await
    }

    /// List master keys (delegates to KMS manager)
    ///
    /// # Arguments
    /// * `request` - ListKeysRequest with listing parameters
    ///
    /// # Returns
    /// ListKeysResponse with list of keys
    ///
    pub async fn list_keys(&self, request: ListKeysRequest) -> Result<ListKeysResponse> {
        self.kms_manager.list_keys(request).await
    }

    /// List master keys on behalf of `context`'s principal
    ///
    /// # Arguments
    /// * `request` - ListKeysRequest with listing parameters
    /// * `context` - Identity and correlation data recorded in the audit trail
    ///
    /// # Returns
    /// ListKeysResponse with list of keys
    ///
    pub async fn list_keys_with_context(&self, request: ListKeysRequest, context: &OperationContext) -> Result<ListKeysResponse> {
        self.kms_manager.list_keys_with_context(request, context).await
    }

    /// List only the keys the requesting principal can see.
    pub async fn list_keys_with_access(
        &self,
        request: ListKeysRequest,
        context: &OperationContext,
        access: &dyn crate::backends::KeyListAccess,
    ) -> Result<ListKeysResponse> {
        self.kms_manager.list_keys_with_access(request, context, Some(access)).await
    }

    /// Replace a master key's description (delegates to KMS manager)
    ///
    /// # Arguments
    /// * `request` - UpdateKeyDescriptionRequest with key ID and the new
    ///   description; an empty description clears the stored value
    ///
    /// # Returns
    /// UpdateKeyDescriptionResponse acknowledging the update
    ///
    pub async fn update_key_description(&self, request: UpdateKeyDescriptionRequest) -> Result<UpdateKeyDescriptionResponse> {
        let description = (!request.description.is_empty()).then_some(request.description.as_str());
        self.kms_manager.update_key_description(&request.key_id, description).await?;

        Ok(UpdateKeyDescriptionResponse {
            success: true,
            message: "key description updated".to_string(),
            key_id: request.key_id,
        })
    }

    /// Add or overwrite master key tags (delegates to KMS manager)
    ///
    /// # Arguments
    /// * `request` - TagKeyRequest with key ID and the tags to set; tags
    ///   outside the request are left untouched
    ///
    /// # Returns
    /// TagKeyResponse acknowledging the update
    ///
    pub async fn tag_key(&self, request: TagKeyRequest) -> Result<TagKeyResponse> {
        self.kms_manager.tag_key(&request.key_id, &request.tags).await?;

        Ok(TagKeyResponse {
            success: true,
            message: "key tags updated".to_string(),
            key_id: request.key_id,
        })
    }

    /// Remove master key tags (delegates to KMS manager)
    ///
    /// # Arguments
    /// * `request` - UntagKeyRequest with key ID and the tag keys to remove;
    ///   tag keys that are not set are ignored, so the call is idempotent
    ///
    /// # Returns
    /// UntagKeyResponse acknowledging the removal
    ///
    pub async fn untag_key(&self, request: UntagKeyRequest) -> Result<UntagKeyResponse> {
        self.kms_manager.untag_key(&request.key_id, &request.tag_keys).await?;

        Ok(UntagKeyResponse {
            success: true,
            message: "key tags removed".to_string(),
            key_id: request.key_id,
        })
    }

    /// Generate a data encryption key (delegates to KMS manager)
    ///
    /// # Arguments
    /// * `request` - GenerateDataKeyRequest with key parameters
    ///
    /// # Returns
    /// GenerateDataKeyResponse with generated key details
    ///
    pub async fn generate_data_key(&self, request: GenerateDataKeyRequest) -> Result<GenerateDataKeyResponse> {
        self.kms_manager.generate_data_key(request).await
    }

    /// Whether this running instance can enforce the irreversible deletion gates.
    pub fn supports_conditional_destruction(&self) -> bool {
        self.kms_manager.supports_conditional_destruction()
    }

    /// Get the default key ID
    ///
    /// # Returns
    /// Option with default key ID if configured
    ///
    pub fn get_default_key_id(&self) -> Option<&String> {
        self.kms_manager.get_default_key_id()
    }

    /// Get cache statistics
    ///
    /// # Returns
    /// A [`KmsCacheStats`] snapshot if caching is enabled, `None` otherwise
    ///
    pub async fn cache_stats(&self) -> Option<KmsCacheStats> {
        self.kms_manager.cache_stats().await
    }

    /// Clear the cache
    ///
    /// # Returns
    /// Result indicating success or failure
    ///
    pub async fn clear_cache(&self) -> Result<()> {
        self.kms_manager.clear_cache().await
    }

    /// Get backend health status
    ///
    /// # Returns
    /// Result indicating if backend is healthy
    ///
    pub async fn health_check(&self) -> Result<bool> {
        self.kms_manager.health_check().await
    }

    /// Report the capabilities of the configured backend
    ///
    /// # Returns
    /// The capability matrix advertised by the active KMS backend
    ///
    pub fn backend_capabilities(&self) -> crate::backends::BackendCapabilities {
        self.kms_manager.backend_capabilities()
    }

    /// Whether a stored data key that is not a RustFS envelope may still belong
    /// to the active backend, and so must be offered to
    /// [`Self::decrypt_data_key`] instead of being treated as foreign.
    ///
    /// See [`crate::backends::KmsBackend::reads_bare_data_key_ciphertext`].
    pub fn reads_bare_data_key_ciphertext(&self) -> bool {
        self.kms_manager.reads_bare_data_key_ciphertext()
    }

    /// Re-wrap an object's encrypted data key onto its master key's current
    /// version, without the plaintext data key ever reaching the caller.
    ///
    /// Pure passthrough: the backend owns the format and the no-op decision
    /// ([`RewrapDataKeyResponse::rewrapped`] false means nothing to persist).
    /// The context must be the object's own — the backend refuses an envelope
    /// whose recorded context the caller cannot reproduce.
    pub async fn rewrap_data_key(
        &self,
        encrypted_key: &[u8],
        context: &ObjectEncryptionContext,
    ) -> Result<crate::types::RewrapDataKeyResponse> {
        self.kms_manager
            .rewrap_data_key(crate::types::RewrapDataKeyRequest {
                ciphertext: encrypted_key.to_vec(),
                encryption_context: request_encryption_context(context),
            })
            .await
    }

    /// Report which master key version wraps an object's encrypted data key,
    /// and whether a rewrap would change anything.
    pub async fn describe_data_key_wrapping(
        &self,
        encrypted_key: &[u8],
        context: &ObjectEncryptionContext,
    ) -> Result<crate::types::DescribeDataKeyWrappingResponse> {
        self.kms_manager
            .describe_data_key_wrapping(crate::types::DescribeDataKeyWrappingRequest {
                ciphertext: encrypted_key.to_vec(),
                encryption_context: request_encryption_context(context),
            })
            .await
    }

    /// Create a data encryption key for object encryption
    ///
    /// # Arguments
    /// * `kms_key_id` - Optional KMS key ID to use (uses default if None)
    /// * `context` - ObjectEncryptionContext with bucket and object key
    ///
    /// # Returns
    /// Tuple with DataKey and encrypted key blob
    ///
    pub async fn create_data_key(
        &self,
        kms_key_id: &Option<String>,
        context: &ObjectEncryptionContext,
    ) -> Result<(DataKey, Vec<u8>)> {
        // Determine the KMS key ID to use
        let actual_key_id = kms_key_id
            .as_ref()
            .map(|s| s.as_str())
            .or_else(|| self.kms_manager.get_default_key_id().map(|s| s.as_str()))
            .ok_or_else(|| KmsError::configuration_error("No KMS key ID specified and no default configured"))?;

        let request = GenerateDataKeyRequest {
            key_id: actual_key_id.to_string(),
            key_spec: KeySpec::Aes256,
            encryption_context: request_encryption_context(context),
        };

        let data_key_response = self.kms_manager.generate_data_key(request).await?;

        // Generate a unique random nonce for this data key
        // This ensures each object/part gets a unique base nonce for streaming encryption
        let nonce: [u8; 12] = random();
        tracing::debug!("Generated random nonce for data key");

        let data_key = DataKey {
            plaintext_key: data_key_response
                .plaintext_key
                .try_into()
                .map_err(|_| KmsError::internal_error("Invalid key length"))?,
            nonce,
        };

        Ok((data_key, data_key_response.ciphertext_blob))
    }

    /// Decrypt a data encryption key
    ///
    /// # Arguments
    /// * `encrypted_key` - Encrypted data key blob
    /// * `context` - ObjectEncryptionContext with bucket and object key
    ///
    /// # Returns
    /// DataKey with decrypted key
    ///
    pub async fn decrypt_data_key(&self, encrypted_key: &[u8], context: &ObjectEncryptionContext) -> Result<DataKey> {
        self.decrypt_data_key_with_context(encrypted_key, request_encryption_context(context))
            .await
    }

    #[cfg(feature = "vault")]
    pub(crate) async fn reopen_bucket_key(&self, encrypted_key: &[u8], context: &ObjectEncryptionContext) -> Result<DataKey> {
        let request = Self::data_key_decrypt_request(encrypted_key, request_encryption_context(context));
        let plaintext = self.kms_manager.backend().reopen_bucket_key(request).await?;
        Self::decrypted_data_key(plaintext)
    }

    /// Decrypt a data key written by legacy RustFS versions that reused KMS data
    /// keys across objects with different encryption contexts.
    ///
    /// Callers must restrict this to positively identified legacy object metadata.
    pub async fn decrypt_legacy_data_key(&self, encrypted_key: &[u8]) -> Result<DataKey> {
        self.decrypt_data_key_with_context(encrypted_key, HashMap::new()).await
    }

    async fn decrypt_data_key_with_context(
        &self,
        encrypted_key: &[u8],
        encryption_context: HashMap<String, String>,
    ) -> Result<DataKey> {
        let request = Self::data_key_decrypt_request(encrypted_key, encryption_context);
        let response = self.kms_manager.decrypt(request).await?;
        Self::decrypted_data_key(response.plaintext)
    }

    fn data_key_decrypt_request(encrypted_key: &[u8], encryption_context: HashMap<String, String>) -> DecryptRequest {
        DecryptRequest {
            ciphertext: encrypted_key.to_vec(),
            encryption_context,
            grant_tokens: Vec::new(),
        }
    }

    fn decrypted_data_key(plaintext: Vec<u8>) -> Result<DataKey> {
        Ok(DataKey {
            plaintext_key: plaintext
                .try_into()
                .map_err(|_| KmsError::internal_error("Invalid key length"))?,
            nonce: [0u8; 12], // This will be replaced by stored nonce during GET
        })
    }

    /// Encrypt object data using server-side encryption
    ///
    /// # Arguments
    /// * `bucket` - S3 bucket name
    /// * `object_key` - S3 object key
    /// * `reader` - Data reader
    /// * `algorithm` - Encryption algorithm to use
    /// * `kms_key_id` - Optional KMS key ID (uses default if None)
    /// * `encryption_context` - Additional encryption context
    ///
    /// # Returns
    /// EncryptionResult containing encrypted data and metadata
    pub async fn encrypt_object<R>(
        &self,
        bucket: &str,
        object_key: &str,
        mut reader: R,
        algorithm: &EncryptionAlgorithm,
        kms_key_id: Option<&str>,
        encryption_context: Option<&HashMap<String, String>>,
    ) -> Result<EncryptionResult>
    where
        R: AsyncRead + Unpin,
    {
        debug!("Encrypting object {}/{} with algorithm {:?}", bucket, object_key, algorithm);

        // Read all data (for simplicity - in production, use streaming)
        let mut data = Vec::new();
        reader.read_to_end(&mut data).await?;

        let original_size = data.len() as u64;

        // Determine the KMS key ID to use
        let actual_key_id = kms_key_id
            .or_else(|| self.kms_manager.get_default_key_id().map(|s| s.as_str()))
            .ok_or_else(|| KmsError::configuration_error("No KMS key ID specified and no default configured"))?;

        // Build encryption context
        let mut context = encryption_context.cloned().unwrap_or_default();
        context.insert("bucket".to_string(), bucket.to_string());
        context.insert("object_key".to_string(), object_key.to_string());
        // Backward compatibility: also include legacy "object" context key
        context.insert("object".to_string(), object_key.to_string());
        context.insert("algorithm".to_string(), algorithm.as_str().to_string());

        // Auto-create key for SSE-S3 if it doesn't exist
        if algorithm == &EncryptionAlgorithm::Aes256 {
            let describe_req = DescribeKeyRequest {
                key_id: actual_key_id.to_string(),
            };
            if let Err(KmsError::KeyNotFound { .. }) = self.kms_manager.describe_key(describe_req).await {
                debug!(key_id = %actual_key_id, "Auto-creating SSE-S3 key");
                let create_req = CreateKeyRequest {
                    key_name: Some(actual_key_id.to_string()),
                    key_usage: KeyUsage::EncryptDecrypt,
                    description: Some("Auto-created SSE-S3 key".to_string()),
                    policy: None,
                    tags: HashMap::new(),
                    origin: None,
                };
                self.kms_manager
                    .create_key(create_req)
                    .await
                    .map_err(|e| KmsError::backend_error(format!("Failed to auto-create SSE-S3 key {actual_key_id}: {e}")))?;
            }
        } else {
            // For SSE-KMS, key must exist
            let describe_req = DescribeKeyRequest {
                key_id: actual_key_id.to_string(),
            };
            self.kms_manager.describe_key(describe_req).await.map_err(|_| {
                KmsError::invalid_operation(format!("SSE-KMS key '{actual_key_id}' not found. Please create it first."))
            })?;
        }

        // Generate data encryption key
        let request = GenerateDataKeyRequest {
            key_id: actual_key_id.to_string(),
            key_spec: KeySpec::Aes256,
            encryption_context: context.clone(),
        };

        let data_key = self.kms_manager.generate_data_key(request).await?;

        let plaintext_key = data_key.plaintext_key;

        // Create cipher and generate IV
        let cipher = create_cipher(algorithm, &plaintext_key)?;
        let iv = generate_iv(algorithm);

        // Build AAD from encryption context
        let aad = context_aad(&context)?;

        // Encrypt the data
        let (ciphertext, tag) = cipher.encrypt(&data, &iv, &aad)?;

        // Create encryption metadata
        let metadata = EncryptionMetadata {
            algorithm: algorithm.as_str().to_string(),
            key_id: actual_key_id.to_string(),
            key_version: 1, // Default to version 1 for now
            iv,
            tag: Some(tag),
            encryption_context: context,
            encrypted_at: ZonedDateTime::now(),
            // Pinned to the bytes actually fed to the AEAD, so the projection
            // below can store them verbatim instead of re-deriving them.
            context_aad: Some(aad),
            original_size,
            encrypted_data_key: data_key.ciphertext_blob,
        };

        debug!(
            bucket,
            object = object_key,
            original_size,
            algorithm = %algorithm.as_str(),
            "Object encrypted"
        );

        Ok(EncryptionResult { ciphertext, metadata })
    }

    /// Decrypt object data
    ///
    /// # Arguments
    /// * `bucket` - S3 bucket name
    /// * `object_key` - S3 object key
    /// * `ciphertext` - Encrypted data
    /// * `metadata` - Encryption metadata
    /// * `expected_context` - Expected encryption context for validation
    ///
    /// # Returns
    /// Decrypted data as a reader
    pub async fn decrypt_object(
        &self,
        bucket: &str,
        object_key: &str,
        ciphertext: Vec<u8>,
        metadata: &EncryptionMetadata,
        expected_context: Option<&HashMap<String, String>>,
    ) -> Result<Box<dyn AsyncRead + Send + Sync + Unpin>> {
        debug!("Decrypting object {}/{} with algorithm {}", bucket, object_key, metadata.algorithm);

        // Validate encryption context if provided
        if let Some(expected) = expected_context {
            self.validate_encryption_context(&metadata.encryption_context, expected)?;
        }

        // Parse algorithm
        let algorithm = metadata
            .algorithm
            .parse::<EncryptionAlgorithm>()
            .map_err(|_| KmsError::unsupported_algorithm(&metadata.algorithm))?;

        // Decrypt the data key
        let decrypt_request = DecryptRequest {
            ciphertext: metadata.encrypted_data_key.clone(),
            encryption_context: metadata.encryption_context.clone(),
            grant_tokens: Vec::new(),
        };

        let decrypt_response = self.kms_manager.decrypt(decrypt_request).await?;

        // Create cipher
        let cipher = create_cipher(&algorithm, &decrypt_response.plaintext)?;

        // Build AAD from encryption context
        // Prefer the bytes the object was sealed under. Deriving them from the
        // parsed map would re-order a pre-canonicalization context and fail the
        // AEAD on an object that is otherwise perfectly readable.
        let aad = match metadata.context_aad.as_ref() {
            Some(stored) => stored.clone(),
            None => context_aad(&metadata.encryption_context)?,
        };

        // Get tag from metadata
        let tag = metadata
            .tag
            .as_ref()
            .ok_or_else(|| KmsError::invalid_operation("Missing authentication tag"))?;

        // Decrypt the data
        let plaintext = cipher.decrypt(&ciphertext, &metadata.iv, tag, &aad)?;

        debug!(
            bucket,
            object = object_key,
            plaintext_len = plaintext.len(),
            algorithm = %metadata.algorithm,
            "Object decrypted"
        );

        Ok(Box::new(Cursor::new(plaintext)))
    }

    /// Encrypt object with customer-provided key (SSE-C)
    ///
    /// # Arguments
    /// * `bucket` - S3 bucket name
    /// * `object_key` - S3 object key
    /// * `reader` - Data reader
    /// * `customer_key` - Customer-provided 256-bit key
    /// * `customer_key_md5` - Optional MD5 hash of the customer key for validation
    ///
    /// # Returns
    /// EncryptionResult with SSE-C metadata
    pub async fn encrypt_object_with_customer_key<R>(
        &self,
        bucket: &str,
        object_key: &str,
        mut reader: R,
        customer_key: &[u8],
        customer_key_md5: Option<&str>,
    ) -> Result<EncryptionResult>
    where
        R: AsyncRead + Unpin,
    {
        debug!("Encrypting object {}/{} with customer-provided key (SSE-C)", bucket, object_key);

        // Validate key size
        if customer_key.len() != 32 {
            return Err(KmsError::invalid_key_size(32, customer_key.len()));
        }

        // Validate key MD5 if provided
        if let Some(expected_md5) = customer_key_md5 {
            let actual_md5_hex = md5_hex(customer_key);
            if actual_md5_hex != expected_md5.to_lowercase() {
                return Err(KmsError::validation_error("Customer key MD5 mismatch"));
            }
        }

        // Read all data
        let mut data = Vec::new();
        reader.read_to_end(&mut data).await?;
        let original_size = data.len() as u64;

        // Create cipher and generate IV
        let algorithm = EncryptionAlgorithm::Aes256;
        let cipher = create_cipher(&algorithm, customer_key)?;
        let iv = generate_iv(&algorithm);

        // Build minimal encryption context for SSE-C
        let context = HashMap::from([
            ("bucket".to_string(), bucket.to_string()),
            ("object".to_string(), object_key.to_string()),
            ("sse_type".to_string(), "customer".to_string()),
        ]);

        let aad = context_aad(&context)?;

        // Encrypt the data
        let (ciphertext, tag) = cipher.encrypt(&data, &iv, &aad)?;

        // Create metadata (no encrypted data key for SSE-C)
        let metadata = EncryptionMetadata {
            algorithm: algorithm.as_str().to_string(),
            key_id: "sse-c".to_string(), // Special marker for SSE-C
            key_version: 1,
            iv,
            tag: Some(tag),
            encryption_context: context,
            encrypted_at: ZonedDateTime::now(),
            // Pinned to the bytes actually fed to the AEAD, so the projection
            // below can store them verbatim instead of re-deriving them.
            context_aad: Some(aad),
            original_size,
            encrypted_data_key: Vec::new(), // Empty for SSE-C
        };

        debug!(
            "Successfully encrypted object {}/{} with SSE-C ({} bytes)",
            bucket, object_key, original_size
        );

        Ok(EncryptionResult { ciphertext, metadata })
    }

    /// Decrypt object with customer-provided key (SSE-C)
    ///
    /// # Arguments
    /// * `bucket` - S3 bucket name
    /// * `object_key` - S3 object key
    /// * `ciphertext` - Encrypted data
    /// * `metadata` - Encryption metadata
    /// * `customer_key` - Customer-provided 256-bit key
    ///
    /// # Returns
    /// Decrypted data as a reader
    ///
    pub async fn decrypt_object_with_customer_key(
        &self,
        bucket: &str,
        object_key: &str,
        ciphertext: Vec<u8>,
        metadata: &EncryptionMetadata,
        customer_key: &[u8],
    ) -> Result<Box<dyn AsyncRead + Send + Sync + Unpin>> {
        debug!("Decrypting object {}/{} with customer-provided key (SSE-C)", bucket, object_key);

        // Validate key size
        if customer_key.len() != 32 {
            return Err(KmsError::invalid_key_size(32, customer_key.len()));
        }

        // Validate that this is SSE-C
        if metadata.key_id != "sse-c" {
            return Err(KmsError::invalid_operation("This object was not encrypted with SSE-C"));
        }

        // Parse algorithm
        let algorithm = metadata
            .algorithm
            .parse::<EncryptionAlgorithm>()
            .map_err(|_| KmsError::unsupported_algorithm(&metadata.algorithm))?;

        // Create cipher
        let cipher = create_cipher(&algorithm, customer_key)?;

        // Build AAD from encryption context
        // Prefer the bytes the object was sealed under. Deriving them from the
        // parsed map would re-order a pre-canonicalization context and fail the
        // AEAD on an object that is otherwise perfectly readable.
        let aad = match metadata.context_aad.as_ref() {
            Some(stored) => stored.clone(),
            None => context_aad(&metadata.encryption_context)?,
        };

        // Get tag from metadata
        let tag = metadata
            .tag
            .as_ref()
            .ok_or_else(|| KmsError::invalid_operation("Missing authentication tag"))?;

        // Decrypt the data
        let plaintext = cipher.decrypt(&ciphertext, &metadata.iv, tag, &aad)?;

        debug!(
            "Successfully decrypted SSE-C object {}/{} ({} bytes)",
            bucket,
            object_key,
            plaintext.len()
        );

        Ok(Box::new(Cursor::new(plaintext)))
    }

    /// Validate encryption context
    ///
    /// # Arguments
    /// * `actual` - Actual encryption context from metadata
    /// * `expected` - Expected encryption context to validate against
    ///
    /// # Returns
    /// Result indicating success or context mismatch
    ///
    fn validate_encryption_context(&self, actual: &HashMap<String, String>, expected: &HashMap<String, String>) -> Result<()> {
        for (key, expected_value) in expected {
            match actual.get(key) {
                Some(actual_value) if actual_value == expected_value => continue,
                Some(actual_value) => {
                    return Err(KmsError::context_mismatch(format!(
                        "Context mismatch for '{key}': expected '{expected_value}', got '{actual_value}'"
                    )));
                }
                None => {
                    return Err(KmsError::context_mismatch(format!("Missing context key '{key}'")));
                }
            }
        }
        Ok(())
    }

    /// Convert encryption metadata to HTTP headers for S3 compatibility
    ///
    /// # Arguments
    /// * `metadata` - EncryptionMetadata to convert
    ///
    /// # Returns
    /// HashMap of HTTP headers
    ///
    pub fn metadata_to_headers(&self, metadata: &EncryptionMetadata) -> HashMap<String, String> {
        let mut headers = HashMap::new();

        // Standard S3 encryption headers
        if metadata.key_id == "sse-c" {
            headers.insert("x-amz-server-side-encryption".to_string(), "AES256".to_string());
            headers.insert("x-amz-server-side-encryption-customer-algorithm".to_string(), "AES256".to_string());
        } else if metadata.algorithm == "AES256" {
            headers.insert("x-amz-server-side-encryption".to_string(), "AES256".to_string());
        } else {
            headers.insert("x-amz-server-side-encryption".to_string(), "aws:kms".to_string());
            headers.insert("x-amz-server-side-encryption-aws-kms-key-id".to_string(), metadata.key_id.clone());
        }
        if metadata.key_id != "sse-c" {
            headers.insert(INTERNAL_ENCRYPTION_KEY_ID_HEADER.to_string(), metadata.key_id.clone());
        }

        // Record the cipher separately from the SSE mode advertised above.
        headers.insert(INTERNAL_ENCRYPTION_ALGORITHM_HEADER.to_string(), metadata.algorithm.clone());

        // Internal headers for decryption
        headers.insert(
            INTERNAL_ENCRYPTION_IV_HEADER.to_string(),
            base64_simd::STANDARD.encode_to_string(&metadata.iv),
        );

        if let Some(ref tag) = metadata.tag {
            headers.insert(INTERNAL_ENCRYPTION_TAG_HEADER.to_string(), base64_simd::STANDARD.encode_to_string(tag));
        }

        headers.insert(
            INTERNAL_ENCRYPTION_KEY_HEADER.to_string(),
            base64_simd::STANDARD.encode_to_string(&metadata.encrypted_data_key),
        );

        // Whatever the object was sealed under is what gets stored: for a
        // pre-canonicalization object that is its original ordering, which must
        // survive a re-projection rather than being rewritten into sorted form.
        let context_bytes = match metadata.context_aad.as_ref() {
            Some(stored) => stored.clone(),
            None => context_aad(&metadata.encryption_context).unwrap_or_default(),
        };
        headers.insert(
            INTERNAL_ENCRYPTION_CONTEXT_HEADER.to_string(),
            String::from_utf8_lossy(&context_bytes).into_owned(),
        );

        headers
    }

    /// Parse encryption metadata from HTTP headers
    ///
    /// # Arguments
    /// * `headers` - HashMap of HTTP headers
    ///
    /// # Returns
    /// EncryptionMetadata parsed from headers
    ///
    pub fn headers_to_metadata(&self, headers: &HashMap<String, String>) -> Result<EncryptionMetadata> {
        self.parse_encryption_headers(|key| headers.get(key).map(|value| Cow::Borrowed(value.as_str())))
    }

    /// Parse stored encryption headers from a lookup that may resolve compatible aliases.
    ///
    /// # Errors
    ///
    /// Returns a validation error when required headers are absent or an encoded field is invalid.
    pub fn parse_encryption_headers<'a>(&self, get: impl Fn(&str) -> Option<Cow<'a, str>>) -> Result<EncryptionMetadata> {
        let sse_mode = get("x-amz-server-side-encryption")
            .ok_or_else(|| KmsError::validation_error("Missing encryption algorithm header"))?;
        let sse_mode = sse_mode.as_ref();

        // Older objects recorded only the SSE mode and used AES-256-GCM.
        let algorithm = match get(INTERNAL_ENCRYPTION_ALGORITHM_HEADER) {
            Some(algorithm) => algorithm.into_owned(),
            None if sse_mode == "aws:kms" => EncryptionAlgorithm::Aes256.as_str().to_owned(),
            None => sse_mode.to_owned(),
        };

        let key_id = if sse_mode == "AES256" && get("x-amz-server-side-encryption-customer-algorithm").is_some() {
            "sse-c".to_owned()
        } else if let Some(key_id) =
            get(INTERNAL_ENCRYPTION_KEY_ID_HEADER).or_else(|| get("x-amz-server-side-encryption-aws-kms-key-id"))
        {
            key_id.into_owned()
        } else if sse_mode == "AES256" {
            self.get_default_key_id()
                .cloned()
                .ok_or_else(|| KmsError::validation_error("Missing key ID"))?
        } else {
            return Err(KmsError::validation_error("Missing key ID"));
        };

        let iv = get(INTERNAL_ENCRYPTION_IV_HEADER).ok_or_else(|| KmsError::validation_error("Missing IV header"))?;
        let iv = base64_simd::STANDARD
            .decode_to_vec(iv.as_ref())
            .map_err(|e| KmsError::validation_error(format!("Invalid IV: {e}")))?;

        let tag = if let Some(tag_str) = get(INTERNAL_ENCRYPTION_TAG_HEADER) {
            Some(
                base64_simd::STANDARD
                    .decode_to_vec(tag_str.as_ref())
                    .map_err(|e| KmsError::validation_error(format!("Invalid tag: {e}")))?,
            )
        } else {
            None
        };

        let encrypted_data_key = if let Some(key_str) = get(INTERNAL_ENCRYPTION_KEY_HEADER) {
            base64_simd::STANDARD
                .decode_to_vec(key_str.as_ref())
                .map_err(|e| KmsError::validation_error(format!("Invalid encrypted key: {e}")))?
        } else {
            Vec::new() // Empty for SSE-C
        };

        // Carry the stored AAD bytes verbatim. Re-serializing a map can change
        // the order and prevent older objects from decrypting.
        let (encryption_context, context_aad) = match get(INTERNAL_ENCRYPTION_CONTEXT_HEADER) {
            Some(context_str) => (
                serde_json::from_str(context_str.as_ref())
                    .map_err(|e| KmsError::validation_error(format!("Invalid encryption context: {e}")))?,
                Some(context_str.into_owned().into_bytes()),
            ),
            None => (HashMap::new(), None),
        };

        Ok(EncryptionMetadata {
            algorithm,
            key_id,
            key_version: 1, // Default for parsing
            iv,
            tag,
            encryption_context,
            encrypted_at: ZonedDateTime::now(),
            original_size: 0, // Not available from headers
            encrypted_data_key,
            context_aad,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::KmsConfig;
    use std::sync::Arc;
    use tempfile::TempDir;

    async fn create_test_service() -> (ObjectEncryptionService, TempDir) {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let config = KmsConfig::local(temp_dir.path().to_path_buf())
            .with_insecure_development_defaults()
            .with_default_key("test-key".to_string());
        let backend = Arc::new(
            crate::backends::local::LocalKmsBackend::new(config.clone())
                .await
                .expect("local backend should initialize"),
        );
        let kms_manager = KmsManager::new(backend, config);
        let service = ObjectEncryptionService::new(kms_manager);
        (service, temp_dir)
    }

    #[tokio::test]
    async fn test_sse_s3_encryption() {
        let (service, _temp_dir) = create_test_service().await;

        let bucket = "test-bucket";
        let object_key = "test-object";
        let data = b"Hello, SSE-S3!";
        let reader = Cursor::new(data.to_vec());

        // Encrypt with SSE-S3 (auto-create key)
        let result = service
            .encrypt_object(
                bucket,
                object_key,
                reader,
                &EncryptionAlgorithm::Aes256,
                None, // Use default key
                None,
            )
            .await
            .expect("Encryption failed");

        assert!(!result.ciphertext.is_empty());
        assert_eq!(result.metadata.algorithm, "AES256");
        assert_eq!(result.metadata.original_size, data.len() as u64);

        // Decrypt
        let decrypted_reader = service
            .decrypt_object(bucket, object_key, result.ciphertext, &result.metadata, None)
            .await
            .expect("Decryption failed");

        let mut decrypted_data = Vec::new();
        let mut reader = decrypted_reader;
        reader
            .read_to_end(&mut decrypted_data)
            .await
            .expect("Failed to read decrypted data");
        assert_eq!(decrypted_data, data);
    }

    #[tokio::test]
    async fn test_sse_c_encryption() {
        let (service, _temp_dir) = create_test_service().await;

        let bucket = "test-bucket";
        let object_key = "test-object";
        let data = b"Hello, SSE-C!";
        let reader = Cursor::new(data.to_vec());
        let customer_key = [0u8; 32]; // 256-bit key

        // Encrypt with SSE-C
        let result = service
            .encrypt_object_with_customer_key(bucket, object_key, reader, &customer_key, None)
            .await
            .expect("SSE-C encryption failed");

        assert!(!result.ciphertext.is_empty());
        assert_eq!(result.metadata.key_id, "sse-c");
        assert_eq!(result.metadata.original_size, data.len() as u64);

        // Decrypt with same customer key
        let decrypted_reader = service
            .decrypt_object_with_customer_key(bucket, object_key, result.ciphertext, &result.metadata, &customer_key)
            .await
            .expect("SSE-C decryption failed");

        let mut decrypted_data = Vec::new();
        let mut reader = decrypted_reader;
        reader
            .read_to_end(&mut decrypted_data)
            .await
            .expect("Failed to read decrypted data");
        assert_eq!(decrypted_data, data);
    }

    #[tokio::test]
    async fn test_metadata_headers_conversion() {
        let (service, _temp_dir) = create_test_service().await;

        let metadata = EncryptionMetadata {
            algorithm: "AES256".to_string(),
            key_id: "test-key".to_string(),
            key_version: 1,
            iv: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
            tag: Some(vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]),
            encryption_context: HashMap::from([("bucket".to_string(), "test-bucket".to_string())]),
            encrypted_at: ZonedDateTime::now(),
            original_size: 100,
            encrypted_data_key: vec![1, 2, 3, 4],
            // A hand-built record with no sealed bytes to defer to.
            context_aad: None,
        };

        // Convert to headers
        let headers = service.metadata_to_headers(&metadata);
        assert!(headers.contains_key("x-amz-server-side-encryption"));
        assert!(headers.contains_key("x-rustfs-encryption-iv"));
        assert!(headers.contains_key(INTERNAL_ENCRYPTION_KEY_ID_HEADER));
        assert!(!headers.contains_key("x-amz-server-side-encryption-aws-kms-key-id"));

        // Convert back to metadata
        let parsed_metadata = service.headers_to_metadata(&headers).expect("Failed to parse headers");
        assert_eq!(parsed_metadata.algorithm, metadata.algorithm);
        assert_eq!(parsed_metadata.key_id, metadata.key_id);
        assert_eq!(parsed_metadata.iv, metadata.iv);
        assert_eq!(parsed_metadata.tag, metadata.tag);
    }

    #[tokio::test]
    async fn test_encryption_context_validation() {
        let (service, _temp_dir) = create_test_service().await;

        let actual_context = HashMap::from([
            ("bucket".to_string(), "test-bucket".to_string()),
            ("object".to_string(), "test-object".to_string()),
        ]);

        let valid_expected = HashMap::from([("bucket".to_string(), "test-bucket".to_string())]);

        let invalid_expected = HashMap::from([("bucket".to_string(), "wrong-bucket".to_string())]);

        // Valid context should pass
        assert!(service.validate_encryption_context(&actual_context, &valid_expected).is_ok());

        // Invalid context should fail
        assert!(
            service
                .validate_encryption_context(&actual_context, &invalid_expected)
                .is_err()
        );
    }

    async fn describe(service: &ObjectEncryptionService, key_id: &str) -> KeyMetadata {
        service
            .describe_key(DescribeKeyRequest {
                key_id: key_id.to_string(),
            })
            .await
            .expect("describe should succeed")
            .key_metadata
    }

    async fn create_metadata_test_key(service: &ObjectEncryptionService, key_id: &str) {
        service
            .create_key(CreateKeyRequest {
                key_name: Some(key_id.to_string()),
                key_usage: KeyUsage::EncryptDecrypt,
                description: Some("original".to_string()),
                policy: None,
                tags: HashMap::from([
                    ("name".to_string(), key_id.to_string()),
                    ("team".to_string(), "storage".to_string()),
                ]),
                origin: None,
            })
            .await
            .expect("test key should be created");
    }

    #[tokio::test]
    async fn key_metadata_updates_are_visible_to_describe() {
        let (service, _temp_dir) = create_test_service().await;
        create_metadata_test_key(&service, "metadata-key").await;

        service
            .update_key_description(UpdateKeyDescriptionRequest {
                key_id: "metadata-key".to_string(),
                description: "updated".to_string(),
            })
            .await
            .expect("description update should succeed");
        service
            .tag_key(TagKeyRequest {
                key_id: "metadata-key".to_string(),
                tags: HashMap::from([
                    ("team".to_string(), "platform".to_string()),
                    ("env".to_string(), "prod".to_string()),
                ]),
            })
            .await
            .expect("tagging should succeed");

        // Reading through the manager's metadata cache must observe the
        // updates, not the snapshot cached when the key was created.
        let metadata = describe(&service, "metadata-key").await;
        assert_eq!(metadata.description.as_deref(), Some("updated"));
        assert_eq!(metadata.tags.get("team").map(String::as_str), Some("platform"));
        assert_eq!(metadata.tags.get("env").map(String::as_str), Some("prod"));
        assert_eq!(
            metadata.tags.get("name").map(String::as_str),
            Some("metadata-key"),
            "tags set at creation must survive a later tag update"
        );

        // Untagging is idempotent: removing an absent tag is a no-op, not an
        // error, so a retried request stays safe.
        for attempt in 1..=2 {
            service
                .untag_key(UntagKeyRequest {
                    key_id: "metadata-key".to_string(),
                    tag_keys: vec!["env".to_string()],
                })
                .await
                .unwrap_or_else(|error| panic!("untag attempt {attempt} should succeed: {error:?}"));
        }
        let metadata = describe(&service, "metadata-key").await;
        assert!(!metadata.tags.contains_key("env"), "untagged tag must be gone: {:?}", metadata.tags);
        assert_eq!(
            metadata.tags.get("team").map(String::as_str),
            Some("platform"),
            "untagging must not touch other tags"
        );

        // An empty description clears the stored value.
        service
            .update_key_description(UpdateKeyDescriptionRequest {
                key_id: "metadata-key".to_string(),
                description: String::new(),
            })
            .await
            .expect("clearing the description should succeed");
        assert_eq!(describe(&service, "metadata-key").await.description, None);
    }

    #[tokio::test]
    async fn identity_tag_is_not_writable_through_metadata_updates() {
        let (service, _temp_dir) = create_test_service().await;
        create_metadata_test_key(&service, "identity-key").await;

        let rewrite = service
            .tag_key(TagKeyRequest {
                key_id: "identity-key".to_string(),
                tags: HashMap::from([("name".to_string(), "other-key".to_string())]),
            })
            .await
            .expect_err("rewriting the identity tag must be rejected");
        assert!(matches!(rewrite, KmsError::InvalidOperation { .. }), "got {rewrite:?}");

        let removal = service
            .untag_key(UntagKeyRequest {
                key_id: "identity-key".to_string(),
                tag_keys: vec!["team".to_string(), "name".to_string()],
            })
            .await
            .expect_err("removing the identity tag must be rejected");
        assert!(matches!(removal, KmsError::InvalidOperation { .. }), "got {removal:?}");

        // Both rejections are pre-write: the record is untouched, including
        // the ordinary tag that shared the rejected untag request.
        let metadata = describe(&service, "identity-key").await;
        assert_eq!(metadata.tags.get("name").map(String::as_str), Some("identity-key"));
        assert_eq!(metadata.tags.get("team").map(String::as_str), Some("storage"));
    }

    #[tokio::test]
    async fn test_decrypt_data_key_uses_object_encryption_context() {
        let (service, _temp_dir) = create_test_service().await;
        service
            .create_key(CreateKeyRequest {
                key_name: Some("test-key".to_string()),
                key_usage: KeyUsage::EncryptDecrypt,
                description: None,
                policy: None,
                tags: HashMap::new(),
                origin: None,
            })
            .await
            .expect("test key should be created");
        let create_context = ObjectEncryptionContext::new("bucket".to_string(), "dir/object".to_string())
            .with_encryption_context("tenant".to_string(), "alpha".to_string());
        let kms_key = Some("test-key".to_string());
        let (_data_key, encrypted_key) = service
            .create_data_key(&kms_key, &create_context)
            .await
            .expect("create data key should succeed");

        let wrong_context = ObjectEncryptionContext::new("bucket".to_string(), "dir/object".to_string())
            .with_encryption_context("tenant".to_string(), "beta".to_string());
        assert!(
            service.decrypt_data_key(&encrypted_key, &wrong_context).await.is_err(),
            "decrypt should reject mismatched KMS context"
        );

        let decrypted = service
            .decrypt_data_key(&encrypted_key, &create_context)
            .await
            .expect("decrypt should accept matching KMS context");
        assert_ne!(decrypted.plaintext_key, [0u8; 32]);

        let legacy_decrypted = service
            .decrypt_legacy_data_key(&encrypted_key)
            .await
            .expect("legacy decrypt should use the backend compatibility path");
        assert_eq!(legacy_decrypted.plaintext_key, decrypted.plaintext_key);
    }
}
