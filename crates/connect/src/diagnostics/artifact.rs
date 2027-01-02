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

use std::fs::{self, OpenOptions};
use std::io::{self, Cursor, Write as _};
use std::path::Path;

use base64_simd::URL_SAFE_NO_PAD;
use p256::ecdsa::{Signature, SigningKey, signature::Signer as _};
use p256::pkcs8::DecodePrivateKey as _;
use serde::Serialize;
use sha2::{Digest as _, Sha256};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

use crate::DeviceIdentity;
pub(super) use crate::encoding::hex_lower;

const SIGNATURE_DOMAIN: &[u8] = b"rustfs-diagnostic-envelope-v1\0";
const ENVELOPE_PATH: &str = "envelope.json";
const SIGNATURE_PATH: &str = "envelope.sig";
pub(super) const RESULT_PATH: &str = "result.json";
pub(super) const OUTPUT_MODE: u32 = 0o600;

// Keep consent and request types distinct for each tool. Their common fields
// describe the local capture, while the caller supplies the tool's inputs.
macro_rules! define_local_request {
    ($request:ident(consent: $consent:ident) { $($field:ident: $ty:ty,)+ }) => {
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct $consent {
            pub consent_uid: String,
            pub policy_revision: u64,
            pub expires_at_unix: i64,
            pub confirmed: bool,
        }

        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct $request {
            pub organization_name: String,
            pub cluster_name: String,
            pub device_name: String,
            pub run_uid: String,
            pub artifact_uid: String,
            pub schema_version: u16,
            pub capability: String,
            pub consent: $consent,
            pub produced_at_unix: i64,
            pub expires_at_unix: i64,
            pub nonce: [u8; 32],
            $(pub $field: $ty,)+
        }
    };
}

pub(super) use define_local_request;

#[derive(Debug, Error)]
pub(super) enum ArtifactError {
    #[error("diagnostic size limit exceeded")]
    LimitExceeded,
    #[error("diagnostic signing failed")]
    Signing,
    #[error("diagnostic encoding failed")]
    Encoding,
    #[error("diagnostic archive write failed")]
    Io(#[from] std::io::Error),
}

pub(super) struct EnvelopeMetadata<'a, ToolId> {
    pub(super) organization_name: &'a str,
    pub(super) cluster_name: &'a str,
    pub(super) device_name: &'a str,
    pub(super) run_uid: &'a str,
    pub(super) artifact_uid: &'a str,
    pub(super) tool_id: ToolId,
    pub(super) schema_version: u16,
    pub(super) classification: &'static str,
    pub(super) consent_uid: &'a str,
    pub(super) policy_revision: u64,
    pub(super) produced_at: String,
    pub(super) expires_at: String,
    pub(super) nonce: [u8; 32],
}

impl<ToolId: Serialize> EnvelopeMetadata<'_, ToolId> {
    pub(super) fn sign(
        self,
        key: &DeviceIdentity,
        result: &[u8],
        max_envelope_bytes: usize,
        max_decompressed_bytes: Option<usize>,
    ) -> Result<(Vec<u8>, Vec<u8>), ArtifactError> {
        let device_key_id = hex_lower(&Sha256::digest(key.public_key_der()));
        let envelope = Envelope {
            format_version: "rustfs.connect.diagnosticEnvelope/1",
            protocol_version: "v1",
            organization_name: self.organization_name,
            cluster_name: self.cluster_name,
            device_name: self.device_name,
            run_uid: self.run_uid,
            artifact_uid: self.artifact_uid,
            tool_id: self.tool_id,
            schema_version: self.schema_version,
            classification: self.classification,
            consent_uid: self.consent_uid,
            policy_revision: self.policy_revision,
            produced_at: self.produced_at,
            expires_at: self.expires_at,
            nonce: URL_SAFE_NO_PAD.encode_to_string(self.nonce),
            device_key_id: &device_key_id,
            payload: Payload {
                path: RESULT_PATH,
                media_type: "application/json",
                size_bytes: u64::try_from(result.len()).map_err(|_| ArtifactError::LimitExceeded)?,
                sha256: &hex_lower(&Sha256::digest(result)),
            },
        };
        let bytes = serde_json::to_vec(&envelope).map_err(|_| ArtifactError::Encoding)?;
        if bytes.is_empty() || bytes.len() > max_envelope_bytes {
            return Err(ArtifactError::LimitExceeded);
        }
        let signature = signature_document(key, &device_key_id, &bytes)?;
        if let Some(limit) = max_decompressed_bytes {
            let decompressed = result
                .len()
                .checked_add(bytes.len())
                .and_then(|size| size.checked_add(signature.len()))
                .ok_or(ArtifactError::LimitExceeded)?;
            if decompressed > limit {
                return Err(ArtifactError::LimitExceeded);
            }
        }
        Ok((bytes, signature))
    }
}

// Field order is part of the signed JSON. Profiles and telemetry serialize tool IDs as enums.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Envelope<'a, ToolId> {
    format_version: &'static str,
    protocol_version: &'static str,
    organization_name: &'a str,
    cluster_name: &'a str,
    device_name: &'a str,
    run_uid: &'a str,
    artifact_uid: &'a str,
    tool_id: ToolId,
    schema_version: u16,
    classification: &'static str,
    consent_uid: &'a str,
    policy_revision: u64,
    produced_at: String,
    expires_at: String,
    nonce: String,
    device_key_id: &'a str,
    payload: Payload<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Payload<'a> {
    pub(super) path: &'static str,
    pub(super) media_type: &'static str,
    pub(super) size_bytes: u64,
    pub(super) sha256: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SignatureDocument<'a> {
    algorithm: &'static str,
    key_id: &'a str,
    value: String,
}

pub(super) fn signature_document(key: &DeviceIdentity, key_id: &str, envelope: &[u8]) -> Result<Vec<u8>, ArtifactError> {
    let pkcs8 = key.to_pkcs8_der().map_err(|_| ArtifactError::Signing)?;
    let signing_key = SigningKey::from_pkcs8_der(pkcs8.as_slice()).map_err(|_| ArtifactError::Signing)?;
    let mut input = Vec::with_capacity(SIGNATURE_DOMAIN.len() + envelope.len());
    input.extend_from_slice(SIGNATURE_DOMAIN);
    input.extend_from_slice(envelope);
    let signature: Signature = signing_key.sign(&input);
    serde_json::to_vec(&SignatureDocument {
        algorithm: "ES256",
        key_id,
        value: URL_SAFE_NO_PAD.encode_to_string(signature.normalize_s().to_bytes()),
    })
    .map_err(|_| ArtifactError::Encoding)
}

pub(super) fn archive(envelope: &[u8], signature: &[u8], result: &[u8]) -> Result<Vec<u8>, ArtifactError> {
    let cursor = Cursor::new(Vec::with_capacity(envelope.len() + signature.len() + result.len() + 512));
    let mut writer = ZipWriter::new(cursor);
    let options = SimpleFileOptions::DEFAULT
        .compression_method(CompressionMethod::Stored)
        .unix_permissions(OUTPUT_MODE);
    for (name, bytes) in [(ENVELOPE_PATH, envelope), (SIGNATURE_PATH, signature), (RESULT_PATH, result)] {
        writer.start_file(name, options).map_err(|_| ArtifactError::Encoding)?;
        writer.write_all(bytes)?;
    }
    writer
        .finish()
        .map(|cursor| cursor.into_inner())
        .map_err(|_| ArtifactError::Encoding)
}

#[derive(Debug)]
pub(super) enum PublishError {
    InvalidRequest,
    AlreadyExists(io::Error),
    Cancelled,
    Io(io::Error),
    DurabilityAfterCommit(io::Error),
}

// Only creation and the no-clobber link report a name collision.
fn create_error(error: io::Error) -> PublishError {
    if error.kind() == io::ErrorKind::AlreadyExists {
        PublishError::AlreadyExists(error)
    } else {
        PublishError::Io(error)
    }
}

pub(super) fn publish<T, E: From<PublishError>>(
    output: &Path,
    artifact_uid: &str,
    bytes: &[u8],
    cancel: &CancellationToken,
    receipt: impl FnOnce() -> Result<T, E>,
) -> Result<T, E> {
    let parent = output
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let filename = output.file_name().ok_or(PublishError::InvalidRequest)?.to_string_lossy();
    let temporary = parent.join(format!(".{filename}.{artifact_uid}.partial"));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(OUTPUT_MODE);
    }
    let mut file = options.open(&temporary).map_err(create_error)?;
    let saved = (|| {
        file.write_all(bytes).map_err(PublishError::Io)?;
        if cancel.is_cancelled() {
            return Err(PublishError::Cancelled.into());
        }
        file.sync_all().map_err(PublishError::Io)?;
        if cancel.is_cancelled() {
            return Err(PublishError::Cancelled.into());
        }
        // The hard link commits the output. Only the temporary name may be removed after this point.
        fs::hard_link(&temporary, output).map_err(create_error)?;
        fs::remove_file(&temporary).map_err(PublishError::DurabilityAfterCommit)?;
        #[cfg(unix)]
        fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(PublishError::DurabilityAfterCommit)?;
        receipt()
    })();
    if saved.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    saved
}

// These producers expose distinct public errors with identical archive and publication variants.
macro_rules! impl_export_errors {
    ($error:ident) => {
        impl From<$crate::diagnostics::artifact::ArtifactError> for $error {
            fn from(error: $crate::diagnostics::artifact::ArtifactError) -> Self {
                use $crate::diagnostics::artifact::ArtifactError;
                match error {
                    ArtifactError::LimitExceeded => Self::LimitExceeded,
                    ArtifactError::Signing => Self::Signing,
                    ArtifactError::Encoding => Self::Encoding,
                    ArtifactError::Io(error) => Self::Io(error),
                }
            }
        }

        impl From<$crate::diagnostics::artifact::PublishError> for $error {
            fn from(error: $crate::diagnostics::artifact::PublishError) -> Self {
                use $crate::diagnostics::artifact::PublishError;
                match error {
                    PublishError::InvalidRequest => Self::InvalidRequest,
                    PublishError::AlreadyExists(_) => Self::AlreadyExists,
                    PublishError::Cancelled => Self::Cancelled,
                    PublishError::Io(error) => Self::Io(error),
                    PublishError::DurabilityAfterCommit(error) => Self::DurabilityAfterCommit(error),
                }
            }
        }
    };
}

pub(super) use impl_export_errors;

// Keep each tool's public type distinct even when its diagnostic export has the same fields.
macro_rules! define_signed_export {
    ($name:ident, $outcome:ident, $reason:ident) => {
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct $name {
            pub artifact_uid: String,
            pub outcome: $outcome,
            pub reason_code: $reason,
            pub envelope_json: Vec<u8>,
            pub envelope_signature: Vec<u8>,
            pub result_json: Vec<u8>,
            pub archive_bytes: Vec<u8>,
            pub archive_sha256: String,
        }
    };
}

macro_rules! define_saved_export {
    ($name:ident) => {
        #[derive(Clone, Debug, PartialEq, Eq)]
        pub struct $name {
            pub artifact_uid: String,
            pub archive_size_bytes: u64,
            pub archive_sha256: String,
        }
    };
}

pub(super) use {define_saved_export, define_signed_export};
