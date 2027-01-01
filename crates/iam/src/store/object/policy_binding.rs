// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read both generations from storage. The assignment object is a separate
//! namespace from its owner, even when its direct policy set is empty.

use super::{
    Error, GroupInfo, IamObjectOptions, LoadMode, MappedPolicy, NamespaceLocking, ObjectGroupEdit, ObjectStore, Result,
    UserIdentity, UserType, WriteCommitGuard, get_group_info_path, get_lock_acquire_timeout, get_mapped_policy_path,
    get_user_identity_path, read_config_preserve_empty_with_metadata_opts, save_iam_config_with_opts, validate_iam_record_name,
    validate_regular_user_identity,
};
use crate::storage_api::local_edit_stamp;
use time::OffsetDateTime;

pub struct PolicyBindingRecord {
    pub principal_revision: [u8; 16],
    pub mapping_revision: Option<[u8; 16]>,
    pub policies: Vec<String>,
    /// The time that an edit of this assignment gets. Sites order the assignment by it, so the record and what is sent to
    /// the peers must carry the same one.
    pub edit_at: OffsetDateTime,
}

pub(crate) struct BindingEdit {
    identity: WriteCommitGuard,
    mapping: WriteCommitGuard,
    pub(crate) fences: Vec<WriteCommitGuard>,
}

impl BindingEdit {
    pub(crate) fn ensure_live(&self) -> Result<()> {
        if self.identity.is_lock_lost() || self.mapping.is_lock_lost() || self.fences.iter().any(WriteCommitGuard::is_lock_lost) {
            return Err(Error::other("policy binding lock lost"));
        }
        Ok(())
    }

    fn options(&self, group: Option<&WriteCommitGuard>) -> Result<IamObjectOptions> {
        let mut opts = IamObjectOptions::default();
        for guard in [Some(&self.identity), group].into_iter().flatten() {
            if guard.is_lock_lost() {
                return Err(Error::other("policy binding owner lock lost"));
            }
            if let Some(signal) = guard.lock_lost_signal() {
                opts.add_namespace_lock_lost_signal(signal);
            }
        }
        if self.mapping.is_lock_lost() {
            return Err(Error::other("policy binding lock lost"));
        }
        for guard in &self.fences {
            super::references::fence(&mut opts, guard)?;
        }
        opts.add_write_commit_guard(&self.mapping);
        Ok(opts)
    }
}

fn principal_path(name: &str, group: bool) -> String {
    if group {
        get_group_info_path(name)
    } else {
        get_user_identity_path(name, UserType::Reg)
    }
}

impl ObjectStore {
    pub(crate) async fn binding_group_guard(&self, name: &str) -> Result<WriteCommitGuard> {
        validate_iam_record_name(name)?;
        Ok(ObjectGroupEdit::acquire(self.api(), name).await?.guard)
    }

    pub(crate) async fn lock_binding(&self, name: &str, group: bool) -> Result<BindingEdit> {
        validate_iam_record_name(name)?;
        let api = self.api();
        let lock = api.new_ns_lock(Self::BUCKET_NAME, &principal_path(name, group)).await?;
        let identity = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        let path = get_mapped_policy_path(name, UserType::Reg, group);
        let lock = api.new_ns_lock(Self::BUCKET_NAME, &path).await?;
        let mapping = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        Ok(BindingEdit {
            identity,
            mapping,
            fences: Vec::new(),
        })
    }

    /// `deleted_at` is the time at which an earlier principal of this name was deleted, and the assignment with it. An edit
    /// gets a later one.
    pub(crate) async fn binding_record(
        &self,
        name: &str,
        group: bool,
        edit: Option<&BindingEdit>,
        transaction: Option<&WriteCommitGuard>,
        deleted_at: Option<OffsetDateTime>,
    ) -> Result<PolicyBindingRecord> {
        validate_iam_record_name(name)?;
        let mut opts = LoadMode::Locked.read_opts();
        if let Some(edit) = edit {
            opts.add_write_commit_guard(&edit.identity);
        }
        let (bytes, metadata) = read_config_preserve_empty_with_metadata_opts(self.api(), &principal_path(name, group), &opts)
            .await
            .map_err(Error::from)
            .map_err(|error| match error {
                Error::ConfigNotFound if group => Error::NoSuchGroup(name.to_owned()),
                Error::ConfigNotFound => Error::NoSuchUser(name.to_owned()),
                other => other,
            })?;
        if group {
            Self::decode_iam_config_strict::<GroupInfo>(&bytes)?;
        } else {
            let mut regular = Self::decode_iam_config_strict::<UserIdentity>(&bytes)?;
            validate_regular_user_identity(name, &mut regular)?;
            if regular.credentials.is_temp() || regular.credentials.is_service_account() {
                return Err(Error::IAMActionNotAllowed);
            }
        }
        let principal_revision = metadata
            .data_dir
            .filter(|v| !v.is_nil())
            .ok_or_else(|| Error::other("missing principal generation"))?
            .into_bytes();
        let mapping = self.mapping_with_generation(name, group, edit, transaction).await?;
        let edit_at = local_edit_stamp(mapping.as_ref().map(|(mapping, _)| mapping.update_at).max(deleted_at));
        let (mapping_revision, policies) = match mapping {
            Some((mapping, generation)) => {
                let mut policies = mapping.to_slice();
                policies.sort_unstable();
                policies.dedup();
                (Some(generation), policies)
            }
            None => (None, Vec::new()),
        };
        Ok(PolicyBindingRecord {
            principal_revision,
            mapping_revision,
            policies,
            edit_at,
        })
    }

    pub(crate) async fn locked_regular_user(&self, name: &str, edit: &BindingEdit) -> Result<(UserIdentity, [u8; 16])> {
        let mut opts = IamObjectOptions::default();
        opts.add_write_commit_guard(&edit.identity);
        let (identity, generation) = super::user_edit::read(self.api(), name, &principal_path(name, false), &opts).await?;
        Ok((identity, generation.ok_or(Error::UserRevisionMismatch)?))
    }

    pub(crate) async fn mapping_with_generation(
        &self,
        name: &str,
        group: bool,
        edit: Option<&BindingEdit>,
        transaction: Option<&WriteCommitGuard>,
    ) -> Result<Option<(MappedPolicy, [u8; 16])>> {
        let path = get_mapped_policy_path(name, UserType::Reg, group);
        let opts = match edit {
            Some(edit) => edit.options(transaction)?,
            None => LoadMode::Locked.read_opts(),
        };
        match read_config_preserve_empty_with_metadata_opts(self.api(), &path, &opts)
            .await
            .map_err(Error::from)
        {
            Ok((bytes, metadata)) => {
                let generation = metadata
                    .data_dir
                    .filter(|v| !v.is_nil())
                    .ok_or_else(|| Error::other("missing binding generation"))?;
                let mapping: MappedPolicy = Self::decode_iam_config_strict(&bytes)?;
                Ok(Some((mapping, generation.into_bytes())))
            }
            Err(Error::ConfigNotFound) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn save_binding(
        &self,
        name: &str,
        group: bool,
        item: &MappedPolicy,
        edit: &BindingEdit,
        transaction: Option<&WriteCommitGuard>,
    ) -> Result<()> {
        let data = Self::prepare_data_for_storage(&serde_json::to_vec(item)?)?;
        let mut opts = edit.options(transaction)?;
        opts.max_parity = true;
        save_iam_config_with_opts(self.api(), &get_mapped_policy_path(name, UserType::Reg, group), data, &opts).await?;
        Ok(())
    }
}
