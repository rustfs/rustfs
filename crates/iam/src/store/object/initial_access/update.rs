// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Updating an existing user's access must not rewrite their credential or
//! rotate any session or delegation epoch. Commit the assignment intent itself
//! under every participating object guard, then publish one cache snapshot.

use super::{
    Activation, Assignment, Error, GroupTransactions, GroupWriteMode, HTTPPreconditions, IamObjectOptions, IamStorageError,
    Intent, LoadMode, MappedPolicy, ObjectStore, OffsetDateTime, OriginalGroup, Result, delete_iam_config, digest, path,
    read_config_preserve_empty_with_metadata_opts, save_iam_config_with_opts,
};
use crate::store::GroupEdit;
use crate::sys::UserAccessRecord;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, sync::OnceLock};

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Replacement {
    id: [u8; 16],
    committed: bool,
    edits: Vec<Membership>,
    previous: Option<MappedPolicy>,
    // An interrupted reload can re-enter resolution after removing the intent.
    #[serde(skip)]
    observed: OnceLock<bool>,
    #[serde(skip)]
    mapping_revision: OnceLock<[u8; 16]>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Membership {
    removed_at: Option<usize>,
    applied: [u8; 32],
}

impl ObjectStore {
    pub(crate) async fn prepare_access_update(
        &self,
        name: &str,
        current: &UserAccessRecord,
        groups: GroupTransactions,
        remove: &BTreeSet<String>,
        policies: Option<&[String]>,
    ) -> Result<Option<Activation>> {
        let user = self.lock_user(name).await?;
        if user.current(name).await?.1 != current.direct.principal_revision {
            return Err(Error::UserRevisionMismatch);
        }
        let now = OffsetDateTime::now_utc();
        let mut originals = Vec::new();
        let mut assignments = Vec::new();
        let mut edits = Vec::new();
        for (group_name, mut edit) in groups.0 {
            let mut group = edit.lock_record(&group_name).await?.group;
            let mut positions = group
                .members
                .iter()
                .enumerate()
                .filter_map(|(index, id)| (id == name).then_some(index));
            let removed_at = positions.next();
            if positions.next().is_some() {
                return Err(Error::InvalidArgument);
            }
            if current.groups.binary_search(&group_name).is_ok() != removed_at.is_some() {
                return Err(Error::UserRevisionMismatch);
            }
            if remove.contains(&group_name) != removed_at.is_some() {
                // Adding an existing member or removing an absent one is a no-op.
                continue;
            }
            originals.push(OriginalGroup {
                name: group_name,
                updated_at: group.update_at,
                digest: digest(&group)?,
            });
            if let Some(index) = removed_at {
                group.members.remove(index);
            } else {
                group.members.push(name.to_owned());
            }
            group.update_at = Some(now);
            edits.push(Membership {
                removed_at,
                applied: digest(&group)?,
            });
            assignments.push(Assignment { edit, group });
        }
        let (mapping, previous, next) = if let Some(selected) = policies.filter(|p| *p != current.direct.policies.as_slice()) {
            let mapping = self.lock_initial_mapping(name).await?;
            let before = mapping.versioned(self.api()).await?;
            if before.as_ref().map(|(_, revision)| *revision) != current.direct.mapping_revision {
                return Err(Error::UserRevisionMismatch);
            }
            (
                Some(mapping),
                before.map(|(entry, _)| entry),
                Some(MappedPolicy {
                    update_at: current.direct.edit_at,
                    ..MappedPolicy::new(&selected.join(","))
                }),
            )
        } else {
            (None, None, None)
        };
        if assignments.is_empty() && mapping.is_none() {
            return Ok(None);
        }
        let intent = Intent {
            user: name.to_owned(),
            generation: current.direct.principal_revision,
            groups: originals,
            policies: next,
            replacement: Some(Replacement {
                id: rand::random(),
                committed: false,
                edits,
                previous,
                observed: OnceLock::new(),
                mapping_revision: OnceLock::new(),
            }),
        };
        Ok(Some(Activation {
            api: self.api(),
            intent,
            user,
            groups: assignments,
            mapping,
        }))
    }
}

impl super::Mapping {
    async fn versioned(&self, api: std::sync::Arc<super::IamStore>) -> Result<Option<(MappedPolicy, [u8; 16])>> {
        match read_config_preserve_empty_with_metadata_opts(api, &self.path, &self.opts()?).await {
            Ok((bytes, meta)) => {
                let revision = meta
                    .data_dir
                    .filter(|id| !id.is_nil())
                    .ok_or_else(|| Error::other("missing binding generation"))?;
                Ok(Some((ObjectStore::decode_iam_config_strict(&bytes)?, revision.into_bytes())))
            }
            Err(IamStorageError::ConfigNotFound) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }
}

impl Activation {
    async fn replacement_state(&self) -> Result<(bool, String)> {
        let (bytes, meta) =
            read_config_preserve_empty_with_metadata_opts(self.api.clone(), &path(), &LoadMode::Locked.read_opts()).await?;
        let mut current: Intent = ObjectStore::decode_iam_config_strict(&bytes)?;
        let change = current
            .replacement
            .as_mut()
            .ok_or_else(|| Error::other("missing user access intent"))?;
        let committed = change.committed;
        change.committed = self.intent.replacement.as_ref().is_some_and(|r| r.committed);
        if serde_json::to_vec(&current)? != serde_json::to_vec(&self.intent)? {
            return Err(Error::other("user access intent changed"));
        }
        let etag = meta
            .etag
            .filter(|tag| !tag.is_empty())
            .ok_or_else(|| Error::other("missing access intent revision"))?;
        Ok((committed, etag))
    }

    pub(crate) async fn write_update(&self) -> Result<()> {
        let (committed, etag) = self.replacement_state().await?;
        if committed {
            return Err(Error::other("already committed user access"));
        }
        self.write_assignments().await?;
        let mut opts = IamObjectOptions {
            max_parity: true,
            http_preconditions: Some(HTTPPreconditions {
                if_match: Some(etag),
                ..Default::default()
            }),
            ..Default::default()
        };
        for guard in self.assignment_locks()?.into_iter().chain([&self.user.guard]) {
            if guard.is_lock_lost() {
                return Err(Error::other("user access lock lost"));
            }
            if let Some(signal) = guard.lock_lost_signal() {
                opts.add_namespace_lock_lost_signal(signal);
            }
        }
        let mut committed = serde_json::to_value(&self.intent)?;
        committed["replacement"]["committed"] = serde_json::Value::Bool(true);
        let data = ObjectStore::prepare_data_for_storage(&serde_json::to_vec(&committed)?)?;
        save_iam_config_with_opts(self.api.clone(), &path(), data, &opts).await?;
        Ok(())
    }

    pub(crate) fn updated_mapping_revision(&self) -> Option<[u8; 16]> {
        self.intent.replacement.as_ref()?.mapping_revision.get().copied()
    }

    pub(super) async fn resolve_update(&self, change: &Replacement) -> Result<Option<[u8; 16]>> {
        let (_, revision) = self.user.current(&self.intent.user).await?;
        if revision != self.intent.generation
            || change.id == [0; 16]
            || change.edits.len() != self.groups.len()
            || self.intent.groups.len() != self.groups.len()
        {
            return Err(Error::other("unexpected user access owner or intent"));
        }
        let committed = match change.observed.get() {
            Some(committed) => *committed,
            None => {
                let state = self.replacement_state().await?.0;
                *change.observed.get_or_init(|| state)
            }
        };
        for ((item, original), edit) in self.groups.iter().zip(&self.intent.groups).zip(&change.edits) {
            let GroupWriteMode::Conditional(target) = &item.edit.mode else {
                return Err(Error::GroupRevisionUnavailable);
            };
            let mut opts = item.edit.fenced(IamObjectOptions::default())?;
            opts.add_write_commit_guard(target);
            let mut current = ObjectStore::read_group_record(self.api.clone(), &original.name, &opts)
                .await?
                .group;
            let fingerprint = digest(&current)?;
            if !committed && fingerprint == original.digest {
                continue;
            }
            if fingerprint != edit.applied {
                return Err(Error::other("unexpected group during user access recovery"));
            }
            if committed {
                continue;
            }
            match edit.removed_at {
                Some(index) if index <= current.members.len() => current.members.insert(index, self.intent.user.clone()),
                None if current.members.last() == Some(&self.intent.user) => {
                    current.members.pop();
                }
                _ => return Err(Error::other("invalid membership rollback")),
            }
            current.update_at = original.updated_at;
            if digest(&current)? != original.digest {
                return Err(Error::other("unexpected original membership"));
            }
            item.edit.save(&current).await?;
        }
        if let (Some(mapping), Some(next)) = (&self.mapping, &self.intent.policies) {
            let current = mapping.versioned(self.api.clone()).await?;
            let policies = current.as_ref().map_or("", |(m, _)| m.policies.as_str());
            if committed {
                if policies != next.policies {
                    return Err(Error::other("unconfirmed user policy update"));
                }
                let (_, generation) = current.ok_or_else(|| Error::other("missing updated binding"))?;
                if *change.mapping_revision.get_or_init(|| generation) != generation {
                    return Err(Error::other("changed update generation"));
                }
            } else if policies == next.policies {
                let previous = change.previous.clone().unwrap_or_else(|| MappedPolicy::new(""));
                mapping.save(self.api.clone(), &previous).await?;
            } else if policies != change.previous.as_ref().map_or("", |m| m.policies.as_str()) {
                return Err(Error::other("unexpected original policy assignment"));
            }
        }
        match delete_iam_config(self.api.clone(), &path()).await {
            Ok(()) | Err(IamStorageError::ConfigNotFound) => Ok(committed.then_some(revision)),
            Err(err) => Err(err.into()),
        }
    }
}
