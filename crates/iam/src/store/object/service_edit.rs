// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional changes to one service identity. The public generation and
//! internal object precondition must come from the same locked read.

use super::{
    Error, HTTPPreconditions, IamObjectOptions, IamStorageError, LoadMode, NamespaceLocking, ObjectStore, Result, UserIdentity,
    UserType, WriteCommitGuard, get_lock_acquire_timeout, get_user_identity_path, save_iam_config_with_opts,
    validate_iam_record_name,
};

pub(crate) struct ServiceRecord {
    pub identity: UserIdentity,
    pub revision: String,
    pub generation: Option<[u8; 16]>,
}

pub(crate) struct ServiceEdit<'a> {
    store: &'a ObjectStore,
    name: &'a str,
    guard: WriteCommitGuard,
}

impl ObjectStore {
    pub(crate) async fn service_snapshot(&self, name: &str) -> Result<Option<ServiceRecord>> {
        self.service_record(name, &LoadMode::Locked.read_opts()).await
    }

    pub(crate) async fn lock_service<'a>(&'a self, name: &'a str) -> Result<ServiceEdit<'a>> {
        validate_iam_record_name(name)?;
        let path = get_user_identity_path(name, UserType::Svc);
        let lock = self.api().new_ns_lock(Self::BUCKET_NAME, &path).await?;
        let guard = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        Ok(ServiceEdit {
            store: self,
            name,
            guard,
        })
    }

    pub(crate) async fn ensure_service_name_available(&self, name: &str) -> Result<()> {
        for kind in [UserType::Reg, UserType::Sts] {
            let path = get_user_identity_path(name, kind);
            if self.read_iam_record_with_revision::<UserIdentity>(&path).await?.is_some() {
                return Err(Error::AccessKeyAlreadyExists);
            }
        }
        Ok(())
    }
}

impl ServiceEdit<'_> {
    fn options(&self) -> Result<IamObjectOptions> {
        if self.guard.is_lock_lost() {
            return Err(Error::other("service account lock lost"));
        }
        let mut opts = IamObjectOptions::default();
        opts.add_write_commit_guard(&self.guard);
        Ok(opts)
    }

    pub(crate) async fn current(&self) -> Result<Option<ServiceRecord>> {
        self.store.service_record(self.name, &self.options()?).await
    }

    pub(crate) async fn save(&self, identity: &UserIdentity, expected: Option<String>) -> Result<()> {
        let data = ObjectStore::prepare_data_for_storage(&serde_json::to_vec(identity)?)?;
        let mut opts = self.options()?;
        let create = expected.is_none();
        opts.max_parity = true;
        opts.http_preconditions = Some(HTTPPreconditions {
            if_none_match: create.then(|| "*".into()),
            if_match: expected,
            ..Default::default()
        });
        let path = get_user_identity_path(self.name, UserType::Svc);
        match save_iam_config_with_opts(self.store.api(), &path, data, &opts).await {
            Err(IamStorageError::PreconditionFailed) if create => Err(Error::AccessKeyAlreadyExists),
            Err(IamStorageError::PreconditionFailed) => Err(Error::UserRevisionMismatch),
            other => other.map_err(Error::from),
        }
    }

    pub(crate) async fn delete(&self, revision: &str) -> Result<()> {
        self.store.delete_service_record(self.name, revision, self.options()?).await
    }
}
