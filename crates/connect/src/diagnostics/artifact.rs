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
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

use crate::DeviceIdentity;

const SIGNATURE_DOMAIN: &[u8] = b"rustfs-diagnostic-envelope-v1\0";
const ENVELOPE_PATH: &str = "envelope.json";
const SIGNATURE_PATH: &str = "envelope.sig";
pub(super) const RESULT_PATH: &str = "result.json";
pub(super) const OUTPUT_MODE: u32 = 0o600;

#[derive(Debug, Error)]
pub(super) enum ArtifactError {
    #[error("diagnostic signing failed")]
    Signing,
    #[error("diagnostic encoding failed")]
    Encoding,
    #[error("diagnostic archive write failed")]
    Io(#[from] std::io::Error),
}

// Field order is part of the signed JSON. Profiles and telemetry serialize tool IDs as enums.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Envelope<'a, ToolId> {
    pub(super) format_version: &'static str,
    pub(super) protocol_version: &'static str,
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
    pub(super) nonce: String,
    pub(super) device_key_id: &'a str,
    pub(super) payload: Payload<'a>,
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
    AlreadyExists,
    Cancelled,
    Io(io::Error),
    DurabilityAfterCommit(io::Error),
}

// Only creation and the no-clobber link report a name collision.
fn create_error(error: io::Error) -> PublishError {
    if error.kind() == io::ErrorKind::AlreadyExists {
        PublishError::AlreadyExists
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
                    PublishError::AlreadyExists => Self::AlreadyExists,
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
