// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Change only the default reference in the exact persisted document we read.
//! In particular, never reserialize a browser-supplied provider or credentials.

use super::{
    ECStore, KMS_CONFIG_PATH, KmsConfig, decode_persisted_kms_config, kms_config_is_unchanged, open_persisted_kms_config,
};
use crate::admin::handlers::admin_v5::etag_mismatch;
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
    ecstore_object::WriteCompletion,
};
use rustfs_kms::KmsError;
use rustfs_s3_types::{S3Result, s3_error};
use std::sync::Arc;
use zeroize::Zeroizing;

pub(in crate::admin::handlers) struct DefaultKeyWrite {
    store: Arc<ECStore>,
    etag: String,
    document: Zeroizing<Vec<u8>>,
}

impl DefaultKeyWrite {
    /// Call under the service lifecycle lock. An environment-managed service is
    /// not backed by this file, even if a previous deployment left one behind.
    pub(in crate::admin::handlers) async fn prepare(store: Arc<ECStore>, current: &KmsConfig) -> S3Result<Self> {
        if crate::config::get_config_snapshot().is_none_or(|startup| startup.kms_enable) {
            return Err(s3_error!(PreconditionFailed));
        }
        super::ensure_kms_config_persistable(current).map_err(|_| s3_error!(PreconditionFailed))?;
        let (document, info) = com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            KMS_CONFIG_PATH,
            &StorageObjectOptions::default(),
            rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE,
        )
        .await
        .map_err(|err| match err {
            StorageError::ConfigNotFound => s3_error!(PreconditionFailed),
            _ => s3_error!(ServiceUnavailable),
        })?;
        let etag = info
            .etag
            .filter(|s| !s.is_empty())
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let document = Zeroizing::new(document);
        let (clear, _) = open_persisted_kms_config(&document, rustfs_kms::config_secret::config_secret_from_env().as_deref())
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let (persisted, _) = decode_persisted_kms_config(&Zeroizing::new(clear)).map_err(|_| s3_error!(ServiceUnavailable))?;
        if !kms_config_is_unchanged(current, &persisted) {
            return Err(etag_mismatch());
        }
        Ok(Self { store, etag, document })
    }

    pub(in crate::admin::handlers) async fn persist(self, config: KmsConfig) -> Result<(), KmsError> {
        let key = config
            .default_key_id
            .as_deref()
            .ok_or_else(|| KmsError::validation_error("missing default key"))?;
        let data = with_default(&self.document, key)?;
        let options = StorageObjectOptions {
            max_parity: true,
            write_completion: WriteCompletion::TailDrained,
            http_preconditions: Some(HTTPPreconditions {
                if_match: Some(self.etag),
                ..Default::default()
            }),
            ..Default::default()
        };
        com::save_config_with_opts_quiet(self.store, KMS_CONFIG_PATH, data, &options)
            .await
            .map_err(|error| match error {
                StorageError::PreconditionFailed => KmsError::invalid_operation("KMS configuration changed"),
                _ => KmsError::backend_error("could not persist the default key"),
            })
    }
}

fn with_default(document: &[u8], key: &str) -> Result<Vec<u8>, KmsError> {
    let invalid = || KmsError::backend_error("invalid persisted KMS configuration");
    let mut value: serde_json::Value = serde_json::from_slice(document).map_err(|_| invalid())?;
    value
        .as_object_mut()
        .ok_or_else(invalid)?
        .insert("default_key_id".into(), key.into());
    let data = serde_json::to_vec(&value).map_err(|_| invalid())?;
    if data.len() > rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE {
        return Err(invalid());
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_write_preserves_provider_and_opaque_fields() {
        let src =
            serde_json::json!({"backend_config":{"Local":{"master_key":{"sealed":"opaque"}}},"default_key_id":"old","extra":23});
        let bytes = with_default(&serde_json::to_vec(&src).unwrap(), "new").unwrap();
        let mut expected = src;
        expected["default_key_id"] = "new".into();
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&bytes).unwrap(), expected);
        assert!(with_default(b"[]", "new").is_err());
    }
}
