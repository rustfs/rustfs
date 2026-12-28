// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage::storage_api::{StorageObjectOptions, ecstore_config::com, ecstore_error::Error as StorageError};
use zeroize::Zeroizing;

pub(super) fn merged(before: &ServerConfig, edits: &BTreeMap<String, Edit>) -> S3Result<ServerConfig> {
    let mut next = before.clone();
    for edit in edits.values() {
        edit.apply_to(&mut next)?;
        if selector(&edit.id)?.0 == IDENTITY_OPENID_SUB_SYS && edit.kvs(before)? != edit.kvs(&next)? {
            edit.validate_provider(before, &next)?;
        }
    }
    Ok(next)
}

fn fields(values: &KVS) -> S3Result<BTreeMap<&str, &str>> {
    let mut fields = BTreeMap::new();
    for kv in &values.0 {
        if fields.insert(kv.key.as_str(), kv.value.as_str()).is_some() {
            return Err(invalid());
        }
    }
    Ok(fields)
}

// A historical KV snapshot can reorder keys, and older snapshots can contain
// plugin destinations or keys that are no longer writable. Preserve unchanged
// sections byte-for-byte, and reject any change outside the patch surface.
pub(super) fn validated(before: &ServerConfig, mut next: ServerConfig) -> S3Result<ServerConfig> {
    let added = next.0.keys().filter(|name| !before.0.contains_key(*name));
    for name in before.0.keys().chain(added) {
        let old = before.0.get(name);
        let new = next.0.get(name);
        let targets = old
            .into_iter()
            .chain(new)
            .flat_map(|m| m.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        for target in targets {
            let current = old.and_then(|m| m.get(&target));
            let candidate = new.and_then(|m| m.get(&target));
            let old_values = current.map(fields).transpose()?;
            let proposed = candidate.map(fields).transpose()?;
            if old_values == proposed {
                continue;
            }
            let id = format_scope(name, &target);
            request::editable(&id)?;
            let shape = schema(name)?;
            if let Some(values) = proposed {
                let registered = defaults()?.get(name).ok_or_else(invalid)?;
                for (key, value) in values {
                    if old_values.as_ref().and_then(|v| v.get(key)).copied() == Some(value) {
                        continue;
                    }
                    let field = shape.fields.iter().find(|field| field.key == key).ok_or_else(invalid)?;
                    if key == COMMENT_KEY || (registered.get(key) != value && !request::valid_value(field, value)) {
                        return Err(invalid());
                    }
                }
            }
        }
    }
    // Do not require federation authority merely because a snapshot has a
    // different KVS iteration order than the persisted provider.
    for (name, targets) in &mut next.0 {
        if let Some(old) = before.0.get(name) {
            for (id, values) in targets {
                if let Some(current) = old.get(id)
                    && fields(current)? == fields(values)?
                {
                    *values = current.clone();
                }
            }
        }
    }
    Ok(next)
}

pub(super) async fn load(store: Arc<ECStore>, revision: Uuid, before: &ServerConfig) -> S3Result<ServerConfig> {
    let data = match com::read_config_limited_preserve_empty_with_metadata_opts(
        store,
        &history_object_name(&revision.to_string()),
        &StorageObjectOptions::default(),
        8 * MAX_ADMIN_REQUEST_BODY_SIZE,
    )
    .await
    {
        Ok((data, _)) => Zeroizing::new(data),
        Err(StorageError::ConfigNotFound) => return Err(missing()),
        Err(_) => return Err(unavailable()),
    };
    let config = decode_config_history_snapshot(&data).map_err(|_| invalid())?;
    validated(before, config)
}

pub(super) fn storage_check<'a>(before: &'a ServerConfig, after: &ServerConfig) -> StorageClassMutationCheck<'a> {
    let old = before.get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER).unwrap_or_default();
    let new = after.get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER).unwrap_or_default();
    StorageClassMutationCheck::new(
        before,
        old.get(CLASS_STANDARD) != new.get(CLASS_STANDARD),
        old.get(CLASS_RRS) != new.get(CLASS_RRS),
    )
}

pub(super) async fn commit(
    client: &ServerConfigTransactionClient,
    snapshot: AdminServerConfigSnapshot,
    next: ServerConfig,
    restoring: bool,
) -> S3Result<Uuid> {
    let tx = client
        .persist_mutation(next, snapshot, ConfigConvergence::Converge)
        .await
        .map_err(|_| unavailable())?;
    let generation = tx.committed_generation.filter(|_| tx.persisted).ok_or_else(unavailable)?;
    if client.reconcile_committed_config(None, true).await.is_ok() {
        return Ok(generation);
    }
    // Preserve the original restore rollback rule. Never roll another writer
    // back, and never claim a successful operation when a reload failed.
    if restoring {
        let rollback = client.load_snapshot().await.map_err(|_| unavailable())?;
        validate_restore_rollback_generation(rollback.generation(), Some(generation)).map_err(|_| unavailable())?;
        let previous = &tx.previous_config;
        client
            .prepare_mutation(previous, None, storage_check(&rollback.config, previous))
            .await
            .map_err(|_| unavailable())?;
        rollback.ensure_lock_held().map_err(|_| unavailable())?;
        let saved = client.save_snapshot(previous, &rollback).await.map_err(|_| unavailable())?;
        drop(rollback);
        client
            .reconcile_committed_config(None, saved.persisted())
            .await
            .map_err(|_| unavailable())?;
    }
    Err(unavailable())
}
