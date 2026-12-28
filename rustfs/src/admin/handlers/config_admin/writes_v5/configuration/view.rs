// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::service::config::is_dynamic_config_subsystem;
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac};

fn mac_for(key: &[u8], deployment: Uuid, domain: &[u8]) -> S3Result<HmacSha256> {
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| unavailable())?;
    mac.update(domain);
    mac.update(deployment.as_bytes());
    Ok(mac)
}

fn finish(mac: HmacSha256) -> String {
    faster_hex::hex_string(&mac.finalize().into_bytes())
}

pub(super) struct History {
    digest: String,
    pub(super) missing: BTreeSet<Uuid>,
}

// Read one metadata page at a time under the same configuration transaction
// as the persisted version. A legacy deletion changes the history set without
// changing config.json. Never mint an etag for a partial inventory.
pub(super) async fn history(
    store: Arc<ECStore>,
    snapshot: &AdminServerConfigSnapshot,
    key: &[u8],
    mut wanted: BTreeSet<Uuid>,
) -> S3Result<History> {
    let mut mac = mac_for(key, store.id, b"rustfs.admin.v5.config-history.v1\0")?;
    let mut continuation = None;
    let prefix = format!("{CONFIG_HISTORY_PREFIX}/");
    let mut previous = None;
    loop {
        snapshot.ensure_lock_held().map_err(|_| unavailable())?;
        let page = store
            .clone()
            .list_objects_v2(RUSTFS_META_BUCKET, &prefix, continuation.clone(), None, 1000, false, None, false)
            .await
            .map_err(|_| unavailable())?;
        for entry in page.objects {
            if entry.is_dir {
                continue;
            }
            let Some(id) = history_restore_id_from_name(&entry.name).and_then(|id| canonical_id(&id)) else {
                continue;
            };
            if previous.is_some_and(|prev| prev >= id) {
                return Err(unavailable());
            }
            previous = Some(id);
            wanted.remove(&id);
            mac.update(id.as_bytes());
            mac.update(&entry.size.to_be_bytes());
            mac.update(&entry.mod_time.ok_or_else(unavailable)?.unix_timestamp_nanos().to_be_bytes());
            mac.update(entry.data_dir.unwrap_or_default().as_bytes());
            let tag = entry.etag.as_deref().unwrap_or_default();
            mac.update(&(tag.len() as u64).to_be_bytes());
            mac.update(tag.as_bytes());
        }
        if !page.is_truncated {
            break;
        }
        let next = page
            .next_continuation_token
            .filter(|value| !value.is_empty() && Some(value) != continuation.as_ref())
            .ok_or_else(unavailable)?;
        continuation = Some(next);
    }
    snapshot.ensure_lock_held().map_err(|_| unavailable())?;
    Ok(History {
        digest: finish(mac),
        missing: wanted,
    })
}

fn project(
    config: &ServerConfig,
    deployment: Uuid,
    generation: Option<Uuid>,
    key: &[u8],
    history: &str,
    active: ([u8; 32], Vec<String>),
) -> S3Result<Value> {
    let mut revision = mac_for(key, deployment, b"rustfs.admin.v5.config-active.v1\0")?;
    revision.update(&active.0);
    let active_revision = finish(revision);
    let restart_required = active.1.iter().any(|scope| !is_dynamic_config_subsystem(scope));
    let mut mac = mac_for(key, deployment, b"rustfs.admin.v5.configuration.v1\0")?;
    mac.update(generation.unwrap_or_default().as_bytes());
    mac.update(active_revision.as_bytes());
    mac.update(history.as_bytes());
    let mut sections = BTreeMap::new();
    for (subsystem, targets) in &config.0 {
        // Keep unsupported legacy sections on disk. Only registered fields
        // that also pass the individual section reader may leave the host.
        let shape = match schema(subsystem) {
            Ok(shape) => shape,
            Err(err) if err.code().as_str() == "NoSuchKey" => continue,
            Err(err) => return Err(err),
        };
        for (target, values) in targets {
            let id = format_scope(subsystem, target);
            if selector(&id).ok() != Some((subsystem.as_str(), target.as_str())) {
                continue;
            }
            let view = section(&id, values, &shape, deployment, generation, key)?;
            sections.insert(id, view);
        }
    }
    for item in sections.values() {
        mac.update(item.etag.as_bytes());
    }
    Ok(json!({
        "name":"configuration","sections":sections.into_values().collect::<Vec<_>>(),
        "activeRevision":active_revision,"restartRequired":restart_required,
        "etag":format!("\"{}\"",finish(mac)),
    }))
}

pub(super) fn configuration(
    store: &ECStore,
    snapshot: &AdminServerConfigSnapshot,
    config: &ServerConfig,
    key: &[u8],
    history: &History,
) -> S3Result<Value> {
    if snapshot.object_exists() != snapshot.generation().is_some() {
        return Err(unavailable());
    }
    let instance = store.weak_instance_ctx().upgrade().ok_or_else(unavailable)?;
    let active = instance.applied_config_status(config).ok_or_else(unavailable)?;
    project(config, store.id, snapshot.generation(), key, &history.digest, active)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn configuration_revision_tracks_runtime_and_history_without_exposing_credentials() {
        let deployment = Uuid::new_v4();
        let generation = Some(Uuid::new_v4());
        let mut config = ServerConfig::new();
        let mut values = defaults().unwrap()[IDENTITY_OPENID_SUB_SYS].clone();
        set_kvs_value(&mut values, OIDC_CLIENT_SECRET, "test-secret-not-for-display".into());
        config
            .0
            .entry(IDENTITY_OPENID_SUB_SYS.to_owned())
            .or_default()
            .insert("example".into(), values);
        let view = |history: &str, active| project(&config, deployment, generation, b"test", history, active).unwrap();
        let current = view("one", ([1; 32], vec![]));
        let purged = view("two", ([1; 32], vec![]));
        let stale = view("one", ([2; 32], vec![IDENTITY_OPENID_SUB_SYS.into()]));
        let dynamic = view("one", ([2; 32], vec![SCANNER_SUB_SYS.into()]));
        assert_ne!(current["etag"], purged["etag"]);
        assert_eq!(current["activeRevision"], purged["activeRevision"]);
        assert_ne!(stale["activeRevision"], current["activeRevision"]);
        assert_eq!(stale["restartRequired"], true);
        assert_eq!(dynamic["restartRequired"], false);
        assert!(!current.to_string().contains("test-secret-not-for-display"));
        let entry = current["sections"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["name"] == format!("configSections/{IDENTITY_OPENID_SUB_SYS}:example"))
            .unwrap();
        assert!(
            entry["secretKeys"]
                .as_array()
                .unwrap()
                .iter()
                .any(|key| key == OIDC_CLIENT_SECRET)
        );
    }
}
