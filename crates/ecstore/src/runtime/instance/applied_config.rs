// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The published configuration object is also used to prepare worker reloads.
//! Only startup and successful applications advance the corresponding scopes.
//! Keep neither a second copy of credentials nor process-global state.

use super::InstanceContext;
use rustfs_config::server_config::{Config, KVS};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::{OnceLock, RwLock};

type Digests = BTreeMap<String, [u8; 32]>;

#[derive(Default)]
pub(super) struct AppliedConfig(OnceLock<RwLock<Digests>>);

fn field(hash: &mut Sha256, value: &str) {
    hash.update((value.len() as u64).to_be_bytes());
    hash.update(value.as_bytes());
}

fn digest(targets: &HashMap<String, KVS>) -> [u8; 32] {
    let mut hash = Sha256::new();
    let mut ordered: Vec<_> = targets.iter().collect();
    ordered.sort_unstable_by_key(|(name, _)| *name);
    for (target, kvs) in ordered {
        field(&mut hash, target);
        let mut pairs: Vec<_> = kvs.0.iter().collect();
        pairs.sort_by_key(|kv| &kv.key);
        hash.update((pairs.len() as u64).to_be_bytes());
        for kv in pairs {
            field(&mut hash, &kv.key);
            field(&mut hash, &kv.value);
        }
    }
    hash.finalize().into()
}

fn digests(config: &Config) -> Digests {
    config
        .0
        .iter()
        .map(|(name, targets)| (name.clone(), digest(targets)))
        .collect()
}

impl InstanceContext {
    pub(crate) fn record_startup_config(&self, config: &Config) {
        self.applied_config.0.get_or_init(|| RwLock::new(digests(config)));
    }

    /// Record only the subsystems a worker has actually accepted. Callers hold
    /// the reload fence; this leaf lock is never held across another lock or I/O.
    pub fn record_applied_config(&self, config: &Config, subsystems: &[&str]) {
        let Some(mut active) = self.applied_config.0.get().and_then(|state| state.write().ok()) else {
            return;
        };
        for &name in subsystems {
            if let Some(targets) = config.0.get(name) {
                active.insert(name.to_owned(), digest(targets));
            } else {
                active.remove(name);
            }
        }
    }

    /// Return the active content identity and scopes differing from persisted
    /// settings. The digest includes secrets and must be keyed before export.
    pub fn applied_config_status(&self, desired: &Config) -> Option<([u8; 32], Vec<String>)> {
        let mut pending = digests(desired);
        let active = self.applied_config.0.get()?.read().ok()?;
        let mut hash = Sha256::new();
        for (name, id) in active.iter() {
            field(&mut hash, name);
            hash.update(id);
            if pending.get(name) == Some(id) {
                pending.remove(name);
            } else {
                pending.insert(name.clone(), *id);
            }
        }
        Some((hash.finalize().into(), pending.into_keys().collect()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_config::server_config::KV;

    #[test]
    fn applied_config_tracks_successful_scopes_per_instance_and_ignores_order() {
        let first = InstanceContext::new();
        let other = InstanceContext::new();
        let mut config = Config(HashMap::new());
        assert!(first.applied_config_status(&config).is_none());
        for name in ["dynamic", "restart"] {
            config.0.entry(name.into()).or_default().insert(
                "_".into(),
                KVS(vec![
                    KV {
                        key: "a".into(),
                        value: "one".into(),
                        hidden_if_empty: false,
                    },
                    KV {
                        key: "b".into(),
                        value: "two".into(),
                        hidden_if_empty: false,
                    },
                ]),
            );
        }
        first.record_startup_config(&config);
        other.record_startup_config(&config);
        let initial = first.applied_config_status(&config).unwrap();
        assert!(initial.1.is_empty());
        for targets in config.0.values_mut() {
            targets.get_mut("_").unwrap().0.reverse();
        }
        assert_eq!(first.applied_config_status(&config).unwrap(), initial);
        for targets in config.0.values_mut() {
            targets.get_mut("_").unwrap().0[0].value = "changed".into();
        }
        first.record_startup_config(&config);
        first.record_applied_config(&config, &["dynamic"]);
        let changed = first.applied_config_status(&config).unwrap();
        assert_ne!(changed.0, initial.0);
        assert_eq!(changed.1, ["restart"]);
        assert_eq!(other.applied_config_status(&config).unwrap().1, ["dynamic", "restart"]);
        let restarted = InstanceContext::new();
        restarted.record_startup_config(&config);
        assert!(restarted.applied_config_status(&config).unwrap().1.is_empty());
    }
}
