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

use super::config_transaction::ConfigTransactionError;
use crate::admin::runtime_sources::current_action_credentials;
use crate::admin::storage_api::config::{delete_admin_config, save_admin_config};
use crate::admin::storage_api::runtime::ECStore;
use futures::future::BoxFuture;
use rustfs_config::server_config::{Config as ServerConfig, KV, KVS};
use rustfs_config::{BASE_DSN_STRING, COMMENT_KEY, DEFAULT_DELIMITER, ENABLE_KEY, EnableState};
use std::mem::size_of;
use std::sync::Arc;
use tracing::warn;
use uuid::Uuid;

pub(crate) const REDACTED_VALUE: &str = "*redacted*";
pub(crate) const CONFIG_HISTORY_PREFIX: &str = "config/history";
pub(crate) const CONFIG_HISTORY_SUFFIX: &str = ".kv";
pub(crate) const CONFIG_HISTORY_SNAPSHOT_HEADER: &str = "# rustfs-config-history: full-snapshot-v1";
pub(crate) const CONFIG_HISTORY_SNAPSHOT_ENVELOPE_HEADER: &str = "# rustfs-config-history: snapshot-envelope-v2";
pub(crate) const CONFIG_HISTORY_ENCRYPTED_HEADER: &str = "# rustfs-config-history: encrypted-full-snapshot-v2";

pub(crate) fn history_object_name(restore_id: &str) -> String {
    format!("{CONFIG_HISTORY_PREFIX}/{restore_id}{CONFIG_HISTORY_SUFFIX}")
}

pub(crate) fn save_server_config_history<'a>(
    store: Arc<ECStore>,
    data: &'a [u8],
) -> BoxFuture<'a, Result<String, ConfigTransactionError>> {
    Box::pin(async move {
        let restore_id = Uuid::new_v4().to_string();
        save_admin_config(store, &history_object_name(&restore_id), data.to_vec())
            .await
            .map_err(ConfigTransactionError::from)?;
        Ok(restore_id)
    })
}

pub(crate) fn encode_config_history_recovery(config: &ServerConfig) -> Vec<u8> {
    // Recovery snapshots must reproduce the exact enabled state; the display
    // renderer omits enable="on", which would leave restored providers disabled.
    let rendered = render_full_config_with_enable_on(config, false, true);
    let mut snapshot = Vec::with_capacity(CONFIG_HISTORY_SNAPSHOT_HEADER.len() + 1 + rendered.len());
    snapshot.extend_from_slice(CONFIG_HISTORY_SNAPSHOT_HEADER.as_bytes());
    snapshot.push(b'\n');
    snapshot.extend_from_slice(&rendered);
    snapshot
}

pub(crate) fn encode_config_history_snapshot(config: &ServerConfig) -> Result<Vec<u8>, ConfigTransactionError> {
    let recovery = encode_config_history_recovery(config);
    let mut display_config = config.clone();
    for targets in display_config.0.values_mut() {
        for kvs in targets.values_mut() {
            for entry in &mut kvs.0 {
                if (entry.hidden_if_empty || is_sensitive_key_name(&entry.key)) && !entry.value.trim().is_empty() {
                    entry.value = REDACTED_VALUE.to_string();
                }
            }
        }
    }
    let display = render_full_config(&display_config, false);
    let recovery_len = u64::try_from(recovery.len())
        .map_err(|_| ConfigTransactionError::internal("config history recovery snapshot is too large"))?;
    let mut snapshot =
        Vec::with_capacity(CONFIG_HISTORY_SNAPSHOT_ENVELOPE_HEADER.len() + 1 + size_of::<u64>() + recovery.len() + display.len());
    snapshot.extend_from_slice(CONFIG_HISTORY_SNAPSHOT_ENVELOPE_HEADER.as_bytes());
    snapshot.push(b'\n');
    snapshot.extend_from_slice(&recovery_len.to_be_bytes());
    snapshot.extend_from_slice(&recovery);
    snapshot.extend_from_slice(&display);
    Ok(snapshot)
}

pub(crate) type ConfigHistorySnapshotParts<'a> = Option<(&'a [u8], &'a [u8])>;

pub(crate) fn split_config_history_snapshot(data: &[u8]) -> Result<ConfigHistorySnapshotParts<'_>, ConfigTransactionError> {
    let Some(envelope) = data.strip_prefix(CONFIG_HISTORY_SNAPSHOT_ENVELOPE_HEADER.as_bytes()) else {
        return Ok(None);
    };
    let envelope = envelope
        .strip_prefix(b"\n")
        .ok_or_else(|| ConfigTransactionError::invalid_request("config history snapshot envelope header is malformed"))?;
    let (recovery_len, payload) = envelope
        .split_at_checked(size_of::<u64>())
        .ok_or_else(|| ConfigTransactionError::invalid_request("config history snapshot envelope is truncated"))?;
    let recovery_len = u64::from_be_bytes(
        recovery_len
            .try_into()
            .map_err(|_| ConfigTransactionError::invalid_request("config history snapshot envelope length is malformed"))?,
    );
    let recovery_len = usize::try_from(recovery_len)
        .map_err(|_| ConfigTransactionError::invalid_request("config history recovery snapshot length is unsupported"))?;
    let (recovery, display) = payload
        .split_at_checked(recovery_len)
        .ok_or_else(|| ConfigTransactionError::invalid_request("config history snapshot envelope recovery data is truncated"))?;
    Ok(Some((recovery, display)))
}

pub(crate) fn config_history_encryption_key() -> Result<Vec<u8>, ConfigTransactionError> {
    if let Some(key) = rustfs_iam::keyring::encrypt_key() {
        return Ok(key);
    }

    current_action_credentials()
        .map(|credentials| credentials.secret_key.into_bytes())
        .filter(|key| !key.is_empty())
        .ok_or_else(|| ConfigTransactionError::internal("config history encryption key is not initialized"))
}

pub(crate) fn config_history_decryption_keys() -> Result<Vec<Vec<u8>>, ConfigTransactionError> {
    let mut keys = rustfs_iam::keyring::decrypt_keys();
    if let Some(key) = current_action_credentials()
        .map(|credentials| credentials.secret_key.into_bytes())
        .filter(|key| !key.is_empty())
    {
        keys.push(key);
    }
    if keys.is_empty() {
        return Err(ConfigTransactionError::internal("config history decryption key is not initialized"));
    }
    Ok(keys)
}

pub(crate) fn seal_config_history_snapshot(snapshot: &[u8], key: &[u8]) -> Result<Vec<u8>, ConfigTransactionError> {
    let ciphertext = rustfs_crypto::encrypt_stream_io(key, snapshot)
        .map_err(|err| ConfigTransactionError::internal(format!("failed to encrypt config history snapshot: {}", err)))?;
    let mut sealed = Vec::with_capacity(CONFIG_HISTORY_ENCRYPTED_HEADER.len() + 1 + ciphertext.len());
    sealed.extend_from_slice(CONFIG_HISTORY_ENCRYPTED_HEADER.as_bytes());
    sealed.push(b'\n');
    sealed.extend_from_slice(&ciphertext);
    Ok(sealed)
}

pub(crate) fn open_config_history_data_with_keys(data: &[u8], keys: &[Vec<u8>]) -> Result<Vec<u8>, ConfigTransactionError> {
    let Some(ciphertext) = data.strip_prefix(CONFIG_HISTORY_ENCRYPTED_HEADER.as_bytes()) else {
        return Ok(data.to_vec());
    };
    let ciphertext = ciphertext
        .strip_prefix(b"\n")
        .ok_or_else(|| ConfigTransactionError::invalid_request("encrypted config history header is malformed"))?;

    for key in keys {
        if let Ok(plaintext) = rustfs_crypto::decrypt_stream_io(key, ciphertext) {
            return Ok(plaintext);
        }
    }
    Err(ConfigTransactionError::invalid_request("config history snapshot cannot be decrypted"))
}

pub(crate) fn open_config_history_data(data: &[u8]) -> Result<Vec<u8>, ConfigTransactionError> {
    if data.starts_with(CONFIG_HISTORY_ENCRYPTED_HEADER.as_bytes()) {
        return open_config_history_data_with_keys(data, &config_history_decryption_keys()?);
    }
    Ok(data.to_vec())
}

pub(crate) fn save_server_config_history_snapshot(
    store: Arc<ECStore>,
    config: &ServerConfig,
) -> BoxFuture<'_, Result<String, ConfigTransactionError>> {
    Box::pin(async move {
        let snapshot = encode_config_history_snapshot(config)?;
        let sealed = seal_config_history_snapshot(&snapshot, &config_history_encryption_key()?)?;
        save_server_config_history(store, &sealed).await
    })
}

pub(crate) fn delete_server_config_history(
    store: Arc<ECStore>,
    restore_id: &str,
) -> BoxFuture<'_, Result<(), ConfigTransactionError>> {
    Box::pin(async move {
        delete_admin_config(store, &history_object_name(restore_id))
            .await
            .map_err(ConfigTransactionError::from)
    })
}

pub(crate) fn cleanup_config_history_snapshot(store: Arc<ECStore>, restore_id: &str) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        if let Err(err) = delete_server_config_history(store, restore_id).await {
            warn!(
                restore_id,
                error = %err,
                "Failed to remove config history snapshot"
            );
        }
    })
}

pub(crate) fn format_scope(sub_system: &str, target: &str) -> String {
    if target == DEFAULT_DELIMITER {
        sub_system.to_string()
    } else {
        format!("{sub_system}:{target}")
    }
}

pub(crate) fn escape_config_value(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

pub(crate) fn format_kv_pair(key: &str, value: &str) -> String {
    format!(r#"{key}="{}""#, escape_config_value(value))
}

pub(crate) fn is_sensitive_key_name(key: &str) -> bool {
    let normalized = key.trim().to_ascii_lowercase();
    normalized.contains("secret")
        || normalized.contains("password")
        || normalized == "token"
        || normalized.ends_with("_token")
        || normalized == "client_key"
        || normalized.ends_with("_client_key")
        || normalized == "tls_client_key"
        || normalized.ends_with("_tls_client_key")
        || normalized == "private_key"
        || normalized.ends_with("_private_key")
        || normalized == BASE_DSN_STRING
        || normalized.ends_with("_dsn_string")
        || normalized == "dsn"
        || normalized.ends_with("_dsn")
}

pub(crate) fn render_entry_value(entry: &KV, redact_secrets: bool) -> String {
    if redact_secrets && is_sensitive_key_name(&entry.key) && !entry.value.trim().is_empty() {
        REDACTED_VALUE.to_string()
    } else {
        entry.value.clone()
    }
}

fn should_render_config_entry(entry: &KV, include_enable_on: bool) -> bool {
    if entry.hidden_if_empty && entry.value.trim().is_empty() {
        return false;
    }
    if !include_enable_on
        && entry.key == ENABLE_KEY
        && entry
            .value
            .parse::<EnableState>()
            .map(|state| state.is_enabled())
            .unwrap_or(false)
    {
        return false;
    }
    true
}

pub(crate) fn sorted_kv_entries(kvs: &KVS) -> Vec<&KV> {
    let mut entries = kvs.0.iter().filter(|entry| entry.key != COMMENT_KEY).collect::<Vec<_>>();
    entries.sort_by(|lhs, rhs| lhs.key.cmp(&rhs.key));
    entries
}

pub(crate) fn render_scope_line(sub_system: &str, target: &str, kvs: &KVS, redact_secrets: bool) -> Option<String> {
    render_scope_line_with_options(sub_system, target, kvs, redact_secrets, false)
}

fn render_scope_line_with_options(
    sub_system: &str,
    target: &str,
    kvs: &KVS,
    redact_secrets: bool,
    include_enable_on: bool,
) -> Option<String> {
    let entries = sorted_kv_entries(kvs)
        .into_iter()
        .filter(|entry| should_render_config_entry(entry, include_enable_on))
        .collect::<Vec<_>>();
    if entries.is_empty() {
        return None;
    }

    let pairs = entries
        .into_iter()
        .map(|entry| format_kv_pair(&entry.key, &render_entry_value(entry, redact_secrets)))
        .collect::<Vec<_>>();

    Some(format!("{} {}", format_scope(sub_system, target), pairs.join(" ")))
}

pub(crate) fn render_full_config(config: &ServerConfig, redact_secrets: bool) -> Vec<u8> {
    render_full_config_with_enable_on(config, redact_secrets, false)
}

fn render_full_config_with_enable_on(config: &ServerConfig, redact_secrets: bool, include_enable_on: bool) -> Vec<u8> {
    let mut subsystems = config.0.iter().collect::<Vec<_>>();
    subsystems.sort_by_key(|(lhs, _)| *lhs);

    let mut lines = Vec::new();
    for (sub_system, targets) in subsystems {
        let mut sorted_targets = targets.iter().collect::<Vec<_>>();
        sorted_targets.sort_by_key(|(lhs, _)| *lhs);

        for (target, kvs) in sorted_targets {
            if let Some(line) = render_scope_line_with_options(sub_system, target, kvs, redact_secrets, include_enable_on) {
                lines.push(line);
            }
        }
    }

    lines.join("\n").into_bytes()
}
