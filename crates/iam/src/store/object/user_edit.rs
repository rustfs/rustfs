// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A user's object generation survives a restart and changes even when a
//! replacement identity has exactly the same credentials as its predecessor.

use super::{
    DelegationOwnerIdentity, Error, HTTPPreconditions, IamObjectOptions, IamStorageError, IamStore, LoadMode, MappedPolicy,
    NamespaceLocking, ObjectOperations, ObjectStore, Result, UserIdentity, UserType, WriteCommitGuard, get_lock_acquire_timeout,
    get_mapped_policy_path, get_user_identity_path, read_config_preserve_empty_with_metadata_opts, save_iam_config_with_opts,
    validate_iam_record_name, validate_regular_user_identity,
};
use crate::store::Store;
use std::sync::Arc;

#[cfg(test)]
tokio::task_local! {
    pub(crate) static FAIL_SECOND_IDENTITY_READ: std::cell::Cell<bool>;
}

#[derive(Clone)]
pub(crate) struct UserEdit {
    api: Arc<IamStore>,
    path: String,
    pub(super) guard: WriteCommitGuard,
}

impl ObjectStore {
    pub(crate) async fn user_record(&self, name: &str) -> Result<(UserIdentity, Option<[u8; 16]>)> {
        validate_iam_record_name(name)?;
        let path = get_user_identity_path(name, UserType::Reg);
        read(self.api(), name, &path, &LoadMode::Locked.read_opts()).await
    }

    pub(crate) async fn lock_user(&self, name: &str) -> Result<UserEdit> {
        validate_iam_record_name(name)?;
        let api = self.api();
        let path = get_user_identity_path(name, UserType::Reg);
        let lock = api.new_ns_lock(Self::BUCKET_NAME, &path).await?;
        let guard = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        Ok(UserEdit { api, path, guard })
    }

    pub(crate) async fn ensure_no_derived_user(&self, name: &str) -> Result<()> {
        for kind in [UserType::Svc, UserType::Sts] {
            let path = get_user_identity_path(name, kind);
            if self.read_iam_record_with_revision::<UserIdentity>(&path).await?.is_some() {
                return Err(Error::AccessKeyAlreadyExists);
            }
        }
        Ok(())
    }

    pub(crate) async fn ensure_user_unbound(&self, name: &str) -> Result<()> {
        // The caller holds the parent and policy gates. An empty binding is
        // a generation marker, not an assignment.
        // A regular account with no direct mapping can also resolve an STS
        // parent mapping. A reused key must not inherit that fallback.
        let kinds: &[UserType] = if self.distributed() {
            &[UserType::Reg, UserType::Sts]
        } else {
            &[UserType::Reg]
        };
        for &kind in kinds {
            let path = get_mapped_policy_path(name, kind, false);
            let record = read_config_preserve_empty_with_metadata_opts(self.api(), &path, &LoadMode::Locked.read_opts()).await;
            match record.map_err(Error::from) {
                Ok((bytes, _)) => {
                    let mapping: MappedPolicy = Self::decode_iam_config_strict(&bytes)?;
                    if !mapping.policies.is_empty() {
                        return Err(Error::UserInUse);
                    }
                }
                Err(Error::ConfigNotFound) => {}
                Err(error) => return Err(error),
            }
        }
        if crate::mfa::store::blocks_user_deletion(self.api(), name).await? {
            return Err(Error::UserInUse);
        }
        Ok(())
    }
}

pub(super) async fn read(
    api: Arc<IamStore>,
    name: &str,
    path: &str,
    opts: &IamObjectOptions,
) -> Result<(UserIdentity, Option<[u8; 16]>)> {
    let (bytes, metadata) = read_config_preserve_empty_with_metadata_opts(api, path, opts)
        .await
        .map_err(Error::from)
        .map_err(|err| match err {
            Error::ConfigNotFound => Error::NoSuchUser(name.to_owned()),
            other => other,
        })?;
    let mut identity: UserIdentity = ObjectStore::decode_iam_config_strict(&bytes)?;
    validate_regular_user_identity(name, &mut identity)?;
    if identity.credentials.is_temp() || identity.credentials.is_service_account() {
        return Err(Error::IAMActionNotAllowed);
    }
    Ok((identity, metadata.data_dir.filter(|id| !id.is_nil()).map(|id| id.into_bytes())))
}

impl UserEdit {
    pub(crate) fn fence(&self, opts: &mut IamObjectOptions) -> Result<()> {
        super::references::fence(opts, &self.guard)
    }

    pub(crate) fn ensure_live(&self) -> Result<()> {
        if self.guard.is_lock_lost() {
            return Err(Error::other("user identity lock lost"));
        }
        Ok(())
    }

    fn options(&self) -> Result<IamObjectOptions> {
        self.ensure_live()?;
        let mut opts = IamObjectOptions::default();
        opts.add_write_commit_guard(&self.guard);
        Ok(opts)
    }

    pub(crate) async fn current(&self, name: &str) -> Result<(UserIdentity, [u8; 16])> {
        #[cfg(test)]
        if FAIL_SECOND_IDENTITY_READ.try_with(|seen| seen.replace(true)).unwrap_or(false) {
            return Err(Error::other("injected identity read-back failure"));
        }
        let (identity, revision) = read(self.api.clone(), name, &self.path, &self.options()?).await?;
        Ok((identity, revision.ok_or_else(|| Error::other("missing user generation"))?))
    }

    pub(crate) async fn save(&self, identity: &UserIdentity, create: bool) -> Result<()> {
        self.save_with_assignments(identity, create, &[]).await
    }

    pub(crate) async fn save_with_assignments(
        &self,
        identity: &UserIdentity,
        create: bool,
        assignments: &[&WriteCommitGuard],
    ) -> Result<()> {
        // Match save_regular_user_revision: invalidate delegated plugin
        // authority on each actual write without rotating the STS generation.
        let record = DelegationOwnerIdentity::new(identity.clone());
        let bytes = ObjectStore::prepare_data_for_storage(&serde_json::to_vec(&record)?)?;
        let mut opts = self.options()?;
        opts.max_parity = true;
        for guard in assignments {
            if guard.is_lock_lost() {
                return Err(Error::other("initial assignment lock lost"));
            }
            if let Some(signal) = guard.lock_lost_signal() {
                opts.add_namespace_lock_lost_signal(signal);
            }
        }
        if create {
            opts.http_preconditions = Some(HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            });
        }
        match save_iam_config_with_opts(self.api.clone(), &self.path, bytes, &opts).await {
            Err(IamStorageError::PreconditionFailed) if create => Err(Error::AccessKeyAlreadyExists),
            other => other.map_err(Error::from),
        }
    }

    pub(crate) async fn reset_mfa(
        &self,
        name: &str,
        matches: impl FnOnce([u8; 16], crate::mfa::store::EnrollmentRevision) -> bool + Send,
    ) -> Result<()> {
        use crate::mfa::store::{EnrollmentRevision, read_enrollment_with_opts, record_path};
        // Keep the identity locked while acquiring the exact MFA object used
        // by enrollment, verification and the original administrative delete.
        let (_, user_revision) = self.current(name).await?;
        let path = record_path(name);
        let lock = self.api.new_ns_lock(ObjectStore::BUCKET_NAME, &path).await?;
        let guard = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        let mut opts = self.options()?;
        opts.add_write_commit_guard(&guard);
        let (_, revision) = read_enrollment_with_opts(self.api.clone(), name, &opts).await?;
        let revision = revision.ok_or_else(|| Error::other("missing MFA record generation"))?;
        if self.guard.is_lock_lost() || guard.is_lock_lost() {
            return Err(Error::other("MFA reset lock lost"));
        }
        if !matches(user_revision, revision) {
            return Err(Error::UserRevisionMismatch);
        }
        if revision == EnrollmentRevision::Absent {
            return Ok(());
        }
        opts.delete_prefix = true;
        opts.delete_prefix_object = true;
        self.api.delete_object(ObjectStore::BUCKET_NAME, &path, opts).await?;
        Ok(())
    }

    pub(crate) async fn delete(&self, site: Option<&WriteCommitGuard>) -> Result<()> {
        let mut opts = self.options()?;
        if let Some(site) = site {
            super::references::fence(&mut opts, site)?;
        }
        opts.delete_prefix = true;
        opts.delete_prefix_object = true;
        self.api.delete_object(ObjectStore::BUCKET_NAME, &self.path, opts).await?;
        Ok(())
    }
}
