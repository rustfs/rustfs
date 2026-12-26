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

//! The provider that wraps SSE-S3 data keys with a locally configured master key.

use crate::error::SseError;
#[cfg(feature = "m-compatible")]
use crate::kms::minio::{decrypt_minio_kms_data_key, minio_kms_associated_data};
use crate::kms::provider::SseDekProvider;
use aes_gcm::aead::{AeadInOut, KeyInit};
use aes_gcm::{Aes256Gcm, Key, Nonce, Tag};
use async_trait::async_trait;
use base64_simd::{AsOut, STANDARD as BASE64_STANDARD};
use rand::Rng;
use rustfs_kms::DataKey;
use rustfs_kms::types::ObjectEncryptionContext;
use rustfs_s3_types::S3ErrorCode;
use rustfs_utils::get_env_opt_str;
use serde::ser::SerializeMap;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

/// Local SSE-S3 DEK provider.
///
/// Uses `RUSTFS_SSE_S3_MASTER_KEY` (base64-encoded 32-byte key) to wrap
/// data-encryption keys with AES-256-GCM.  This is the production fallback
/// when no running KMS service supplies a configured wrapping key.
///
/// # Environment Variable
///
/// ```text
/// RUSTFS_SSE_S3_MASTER_KEY=<base64_encoded_32_byte_key>
/// ```
pub struct LocalSseDekProvider {
    // The provider is already shared for the lifetime of the configured key.
    // aes-gcm's zeroize feature clears the expanded cipher state on drop.
    cipher: Aes256Gcm,
    #[cfg(feature = "m-compatible")]
    master_key: [u8; 32],
}

pub(crate) const LOCAL_SSE_DEK_FORMAT_VERSION: u8 = 1;
pub(crate) const LOCAL_SSE_DEK_CONTEXT_BOUND_FORMAT_VERSION: u8 = 2;
const NONCE_LEN: usize = 12;
const DEK_LEN: usize = 32;
const WRAPPED_DEK_LEN: usize = DEK_LEN + 16;

/// Environment variable that carries the local SSE-S3 master key.
pub(crate) const ENV_SSE_S3_MASTER_KEY: &str = "RUSTFS_SSE_S3_MASTER_KEY";

/// The configured local master key, still encoded; `None` when unset or blank.
fn local_master_key_env_value() -> Option<String> {
    get_env_opt_str(ENV_SSE_S3_MASTER_KEY).filter(|value| !value.trim().is_empty())
}

/// Whether the operator configured a local SSE-S3 master key at all.
///
/// Says nothing about whether the value is usable; loading it decides that.
pub(crate) fn local_master_key_configured() -> bool {
    local_master_key_env_value().is_some()
}

/// Recognize the local provider's JSON envelope before trying MinIO unwrapping.
#[cfg(feature = "m-compatible")]
pub(crate) fn is_local_sse_dek_envelope(encrypted_dek: &[u8]) -> bool {
    std::str::from_utf8(encrypted_dek)
        .ok()
        .is_some_and(|text| serde_json::from_str::<LocalSseDekEnvelope<'_>>(text).is_ok())
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LocalSseDekEnvelope<'a> {
    pub(crate) version: u8,
    pub(crate) nonce: &'a str,
    ciphertext: &'a str,
}

/// Whether [`LocalSseDekProvider`] could have written these bytes.
///
/// Covers both shapes [`LocalSseDekProvider::decrypt_dek`] accepts — anything
/// presented as a JSON object, so a damaged local envelope keeps its own
/// diagnosis, and the deprecated `nonce:ciphertext` base64 pair. Everything
/// else is bytes the local provider can only reject.
pub(crate) fn is_local_sse_dek(encrypted_dek: &[u8]) -> bool {
    let Ok(text) = std::str::from_utf8(encrypted_dek) else {
        return false;
    };
    if text.trim_start().starts_with('{') {
        return true;
    }
    let is_base64 = |part: &str| BASE64_STANDARD.decode_to_vec(part).is_ok();
    text.split_once(':')
        .is_some_and(|(nonce, ciphertext)| is_base64(nonce) && is_base64(ciphertext))
}

/// Test-only alias so existing test code that references `TestSseDekProvider`
/// continues to compile without changes.
#[cfg(any(test, feature = "test-util"))]
#[allow(non_camel_case_types)]
pub type TestSseDekProvider = LocalSseDekProvider;

/// Parse the base64-encoded 32-byte master key from `__RUSTFS_SSE_SIMPLE_CMK`.
///
/// Returns an error (never crashes) for a missing, non-base64, wrong-length, or
/// all-zero key so callers on the request path can fail the request instead of
/// taking the whole server down (backlog#806).
#[cfg(any(test, feature = "test-util"))]
pub(crate) fn parse_simple_sse_cmk(cmk_value: &str) -> Result<[u8; 32], SseError> {
    let trimmed = cmk_value.trim();
    if trimmed.is_empty() {
        return Err(SseError::internal(
            "SSE simple mode requires __RUSTFS_SSE_SIMPLE_CMK to be set to a base64-encoded 32-byte key",
        ));
    }
    let decoded = BASE64_STANDARD
        .decode_to_vec(trimmed)
        .map_err(|e| SseError::internal(format!("__RUSTFS_SSE_SIMPLE_CMK must be valid base64: {e}")))?;
    let master_key: [u8; 32] = decoded.try_into().map_err(|v: Vec<u8>| {
        SseError::internal(format!("__RUSTFS_SSE_SIMPLE_CMK must decode to exactly 32 bytes, got {} bytes", v.len()))
    })?;
    if master_key == [0u8; 32] {
        return Err(SseError::internal("__RUSTFS_SSE_SIMPLE_CMK must not be an all-zero key"));
    }
    Ok(master_key)
}

impl LocalSseDekProvider {
    fn from_master_key(master_key: [u8; 32]) -> Self {
        Self {
            cipher: Aes256Gcm::new(&Key::<Aes256Gcm>::from(master_key)),
            #[cfg(feature = "m-compatible")]
            master_key,
        }
    }

    /// Create a LocalSseDekProvider with a predefined key (for testing)
    #[cfg(any(test, feature = "test-util"))]
    pub fn new_with_key(master_key: [u8; 32]) -> Self {
        Self::from_master_key(master_key)
    }

    /// Create a TestSseDekProvider from `__RUSTFS_SSE_SIMPLE_CMK` (test-only).
    #[cfg(any(test, feature = "test-util"))]
    pub fn new() -> Result<Self, SseError> {
        let cmk_value = std::env::var("__RUSTFS_SSE_SIMPLE_CMK").unwrap_or_default();
        // A missing/invalid key must surface as a request error, never crash the
        // whole server: `LocalSseDekProvider::new` is reached from the SSE request
        // path, so `process::exit(1)` here turned a bad
        // `__RUSTFS_SSE_SIMPLE_CMK` into a process crash-loop DoS (backlog#806).
        let master_key = parse_simple_sse_cmk(&cmk_value)?;
        tracing::info!("Successfully loaded SSE master key (32 bytes) from __RUSTFS_SSE_SIMPLE_CMK");
        Ok(Self::from_master_key(master_key))
    }

    /// Create a local SSE DEK provider for SSE-S3.
    /// Requires RUSTFS_SSE_S3_MASTER_KEY to be a valid base64-encoded 32-byte key.
    ///
    /// The failures here are server configuration problems, not internal
    /// faults: surface them as `InvalidRequest` (HTTP 400) so a managed-SSE
    /// request against an unconfigured server does not report 500 (rustfs#4844).
    pub fn new_from_env() -> Result<Self, SseError> {
        Self::load_master_key().map(Self::from_master_key)
    }

    /// Validate local SSE-S3 master key configuration without initializing a cipher.
    pub fn validate_config() -> Result<(), SseError> {
        Self::load_master_key().map(|_| ())
    }

    pub(crate) fn load_master_key() -> Result<[u8; 32], SseError> {
        fn sse_not_configured(message: impl Into<String>) -> SseError {
            SseError {
                code: S3ErrorCode::InvalidRequest,
                message: message.into(),
                source: None,
            }
        }

        let Some(raw_value) = local_master_key_env_value() else {
            return Err(sse_not_configured(
                "SSE-S3 requires RUSTFS_SSE_S3_MASTER_KEY to contain a base64-encoded 32-byte key when no KMS wrapping key is available",
            ));
        };

        let decoded = BASE64_STANDARD
            .decode_to_vec(raw_value.trim())
            .map_err(|err| sse_not_configured(format!("RUSTFS_SSE_S3_MASTER_KEY must be valid base64 for SSE-S3: {err}")))?;
        let master_key: [u8; 32] = decoded
            .try_into()
            .map_err(|_| sse_not_configured("RUSTFS_SSE_S3_MASTER_KEY must decode to exactly 32 bytes for SSE-S3"))?;
        if master_key == [0u8; 32] {
            return Err(sse_not_configured("RUSTFS_SSE_S3_MASTER_KEY must not be an all-zero key for SSE-S3"));
        }
        Ok(master_key)
    }

    /// Wrap a DEK with the provided local master key.
    ///
    /// Stateless helper kept for legacy/envelope-format tests; it writes the
    /// unbound version 1 JSON envelope. Production writes use
    /// `generate_sse_dek` with the object encryption context as AAD.
    pub fn encrypt_dek(dek: [u8; 32], cmk_value: [u8; 32]) -> Result<String, SseError> {
        Self::wrap_dek(
            &Aes256Gcm::new(&Key::<Aes256Gcm>::from(cmk_value)),
            dek,
            &mut rand::rng(),
            LOCAL_SSE_DEK_FORMAT_VERSION,
            b"",
        )
    }

    fn wrap_dek(
        cipher: &Aes256Gcm,
        mut dek: [u8; DEK_LEN],
        rng: &mut impl Rng,
        version: u8,
        aad: &[u8],
    ) -> Result<String, SseError> {
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rng.fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from(nonce_bytes);
        let tag = cipher
            .encrypt_inout_detached(&nonce, aad, dek.as_mut_slice().into())
            .map_err(|_| SseError::internal("Failed to encrypt DEK"))?;

        // Keep the AES-GCM wire representation of ciphertext followed by its tag.
        let mut wrapped = [0u8; WRAPPED_DEK_LEN];
        let (ciphertext, tag_bytes) = wrapped.split_at_mut(dek.len());
        ciphertext.copy_from_slice(&dek);
        tag_bytes.copy_from_slice(&tag);

        let mut encoded_nonce = [0u8; BASE64_STANDARD.encoded_length(NONCE_LEN)];
        let mut encoded_ciphertext = [0u8; BASE64_STANDARD.encoded_length(WRAPPED_DEK_LEN)];
        serde_json::to_string(&LocalSseDekEnvelope {
            version,
            nonce: BASE64_STANDARD.encode_as_str(&nonce_bytes, encoded_nonce.as_mut_slice().as_out()),
            ciphertext: BASE64_STANDARD.encode_as_str(&wrapped, encoded_ciphertext.as_mut_slice().as_out()),
        })
        .map_err(|e| SseError::internal(format!("Failed to serialize encrypted DEK: {e}")))
    }

    /// Authenticate and unwrap a DEK with the provided local master key.
    ///
    /// Context-bound (version 2) envelopes cannot be opened by this context-free
    /// helper; use [`SseDekProvider::decrypt_sse_dek`] with the object context.
    pub fn decrypt_dek(encrypted_dek: &str, cmk_value: [u8; 32]) -> Result<[u8; 32], SseError> {
        Self::unwrap_dek(&Aes256Gcm::new(&Key::<Aes256Gcm>::from(cmk_value)), encrypted_dek, None)
    }

    fn unwrap_dek(
        cipher: &Aes256Gcm,
        encrypted_dek: &str,
        context: Option<&ObjectEncryptionContext>,
    ) -> Result<[u8; DEK_LEN], SseError> {
        let envelope = serde_json::from_str::<LocalSseDekEnvelope<'_>>(encrypted_dek);
        let context_aad_buf;
        let (nonce, ciphertext, aad) = match envelope {
            Ok(envelope) => match envelope.version {
                LOCAL_SSE_DEK_FORMAT_VERSION => (envelope.nonce, envelope.ciphertext, &[][..]),
                LOCAL_SSE_DEK_CONTEXT_BOUND_FORMAT_VERSION => {
                    let context = context.ok_or_else(|| {
                        SseError::internal("Context-bound encrypted DEK requires the object encryption context")
                    })?;
                    context_aad_buf = local_sse_context_aad(context)?;
                    (envelope.nonce, envelope.ciphertext, context_aad_buf.as_slice())
                }
                version => {
                    return Err(SseError::internal(format!("Unsupported encrypted DEK format version: {version}")));
                }
            },
            Err(json_error) if encrypted_dek.trim_start().starts_with('{') => {
                return Err(SseError::internal(format!("Invalid encrypted DEK JSON format: {json_error}")));
            }
            Err(_) => {
                // DEPRECATED: read-only compatibility for persisted colon-delimited DEKs.
                // RUSTFS_COMPAT_TODO(sse-local-dek-json-v1): Remove after all supported upgrades have rewritten legacy DEKs.
                let Some((nonce, ciphertext)) = encrypted_dek.split_once(':') else {
                    return Err(SseError::internal("Invalid encrypted DEK format"));
                };
                if ciphertext.contains(':') {
                    return Err(SseError::internal("Invalid encrypted DEK format"));
                }
                (nonce, ciphertext, &[][..])
            }
        };
        let nonce = Nonce::from(decode_dek_field::<NONCE_LEN>(nonce, "nonce")?);
        let mut wrapped = decode_dek_field::<WRAPPED_DEK_LEN>(ciphertext, "ciphertext")?;
        let (dek, tag_bytes) = wrapped.split_at_mut(DEK_LEN);
        let tag: &Tag = (&*tag_bytes)
            .try_into()
            .map_err(|_| SseError::internal("Invalid DEK authentication tag length"))?;

        cipher
            .decrypt_inout_detached(&nonce, aad, (&mut *dek).into(), tag)
            .map_err(|e| SseError::internal(format!("Failed to decrypt DEK: {e}")))?;

        dek.try_into()
            .map_err(|_| SseError::internal("Decrypted DEK has invalid length"))
    }
}

struct SortedContextMap<'a>(&'a HashMap<String, String>);

impl Serialize for SortedContextMap<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        if self.0.len() <= 1 {
            for (key, value) in self.0 {
                map.serialize_entry(key, value)?;
            }
        } else {
            let mut entries: Vec<(&str, &str)> = self.0.iter().map(|(key, value)| (key.as_str(), value.as_str())).collect();
            entries.sort_unstable_by_key(|&(key, _)| key);
            for (key, value) in entries {
                map.serialize_entry(key, value)?;
            }
        }
        map.end()
    }
}

#[derive(Serialize)]
struct CanonicalLocalSseContext<'a> {
    bucket: &'a str,
    object_key: &'a str,
    content_type: Option<&'a str>,
    size: Option<u64>,
    encryption_context: SortedContextMap<'a>,
}

/// Canonical serialized object encryption context bound as AES-GCM AAD.
fn local_sse_context_aad(context: &ObjectEncryptionContext) -> Result<Vec<u8>, SseError> {
    let canonical = CanonicalLocalSseContext {
        bucket: &context.bucket,
        object_key: &context.object_key,
        content_type: context.content_type.as_deref(),
        size: context.size,
        encryption_context: SortedContextMap(&context.encryption_context),
    };
    let entries_len: usize = context
        .encryption_context
        .iter()
        .map(|(key, value)| key.len().saturating_add(value.len()).saturating_add(8))
        .sum();
    let capacity = 96usize
        .saturating_add(context.bucket.len())
        .saturating_add(context.object_key.len())
        .saturating_add(context.content_type.as_ref().map_or(4, String::len))
        .saturating_add(entries_len);
    let mut aad = Vec::with_capacity(capacity);
    serde_json::to_writer(&mut aad, &canonical)
        .map_err(|e| SseError::internal(format!("Failed to serialize local SSE context: {e}")))?;
    Ok(aad)
}

fn decode_dek_field<const N: usize>(encoded: &str, field: &'static str) -> Result<[u8; N], SseError> {
    let encoded = encoded.as_bytes();
    let len = BASE64_STANDARD
        .decoded_length(encoded)
        .map_err(|_| SseError::internal(format!("Invalid {field} format")))?;
    // The decoder requires room for the exact decoded length.
    if len != N {
        return Err(SseError::internal(format!("Invalid {field} length")));
    }

    let mut decoded = [0u8; N];
    BASE64_STANDARD
        .decode(encoded, decoded.as_mut_slice().as_out())
        .map_err(|_| SseError::internal(format!("Invalid {field} format")))?;
    Ok(decoded)
}

#[async_trait]
impl SseDekProvider for LocalSseDekProvider {
    fn wraps_dek_with_local_master_key(&self) -> bool {
        true
    }

    async fn generate_sse_dek(
        &self,
        context: &ObjectEncryptionContext,
        _kms_key_id: &str,
    ) -> Result<(DataKey, Vec<u8>), SseError> {
        let context_aad = local_sse_context_aad(context)?;
        let mut rng = rand::rng();
        let mut dek = [0u8; DEK_LEN];
        let mut nonce = [0u8; NONCE_LEN];
        rng.fill_bytes(&mut dek);
        rng.fill_bytes(&mut nonce);

        let encrypted_dek =
            Self::wrap_dek(&self.cipher, dek, &mut rng, LOCAL_SSE_DEK_CONTEXT_BOUND_FORMAT_VERSION, &context_aad)?;

        // Return data key and IV
        Ok((
            DataKey {
                plaintext_key: dek,
                nonce,
            },
            encrypted_dek.into_bytes(),
        ))
    }

    async fn decrypt_sse_dek(
        &self,
        encrypted_dek: &[u8],
        _kms_key_id: &str,
        context: &ObjectEncryptionContext,
    ) -> Result<[u8; 32], SseError> {
        let encrypted_dek_str =
            std::str::from_utf8(encrypted_dek).map_err(|_| SseError::internal("Invalid UTF-8 in encrypted DEK"))?;
        Self::unwrap_dek(&self.cipher, encrypted_dek_str, Some(context))
    }

    #[cfg(feature = "m-compatible")]
    async fn decrypt_minio_sse_dek(
        &self,
        encrypted_dek: &[u8],
        _kms_key_id: &str,
        context: &ObjectEncryptionContext,
    ) -> Result<[u8; 32], SseError> {
        let aad = minio_kms_associated_data(context)?;
        decrypt_minio_kms_data_key(encrypted_dek, &self.master_key, &aad)
    }
}
