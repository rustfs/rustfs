// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Generation-bound policy writes use the policy object's namespace lock.
//! This also excludes old writers and background re-encryption of that object.

use super::{
    Error, HTTPPreconditions, IAM_CONFIG_POLICY_DB_PREFIX, IamObjectOptions, IamStorageError, IamStore, LoadMode, MappedPolicy,
    NamespaceLocking, ObjectOperations, ObjectStore, PolicyDoc, Result, WriteCommitGuard, get_lock_acquire_timeout,
    get_policy_doc_path, read_config_preserve_empty_with_metadata_opts, save_iam_config_with_opts, validate_iam_record_name,
};
use crate::error::undecodable;
use crate::store::Store;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(crate) struct PolicyEdit {
    api: Arc<IamStore>,
    path: String,
    pub(super) guard: WriteCommitGuard,
}

pub(crate) struct Record {
    pub(crate) doc: PolicyDoc,
    pub(crate) revision: Option<[u8; 16]>,
}

impl ObjectStore {
    pub(crate) async fn policy_record(&self, name: &str) -> Result<Record> {
        validate_iam_record_name(name)?;
        read(self.api(), &get_policy_doc_path(name)?, &LoadMode::Locked.read_opts()).await
    }

    pub(crate) async fn lock_policy(&self, name: &str) -> Result<PolicyEdit> {
        validate_iam_record_name(name)?;
        let api = self.api();
        let path = get_policy_doc_path(name)?;
        let lock = api.new_ns_lock(Self::BUCKET_NAME, &path).await?;
        let guard = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        Ok(PolicyEdit { api, path, guard })
    }

    // Walk the persisted policy database, including service and temporary
    // identities that may not be in this instance's cache. Never infer absence
    // from a listing, decode or storage failure.
    pub(crate) async fn ensure_policy_unbound(&self, name: &str) -> Result<()> {
        // Distributed reference writers pin the policy before saving a
        // mapping. Never wait for their mapping lock while holding this one.
        let mode = if self.distributed() {
            LoadMode::BootstrapNoLock
        } else {
            LoadMode::Locked
        };
        let cancel = CancellationToken::new();
        let _stop = cancel.clone().drop_guard();
        let (tx, mut rx) = mpsc::channel(100);
        self.list_iam_config_items(&IAM_CONFIG_POLICY_DB_PREFIX, cancel, tx).await;
        while let Some(entry) = rx.recv().await {
            if let Some(err) = entry.err {
                return Err(err);
            }
            let key = entry.item.ok_or_else(|| Error::other("missing IAM mapping path"))?;
            let path = format!("{}{key}", *IAM_CONFIG_POLICY_DB_PREFIX);
            let (data, _) = read_config_preserve_empty_with_metadata_opts(self.api(), &path, &mode.read_opts()).await?;
            let mapping: MappedPolicy = Self::decode_iam_config_strict(&data)?;
            if mapping.policies.split(',').any(|id| id.trim() == name) {
                return Err(Error::PolicyInUse);
            }
        }
        Ok(())
    }
}

async fn read(api: Arc<IamStore>, path: &str, opts: &IamObjectOptions) -> Result<Record> {
    let (data, metadata) = read_config_preserve_empty_with_metadata_opts(api, path, opts)
        .await
        .map_err(Error::from)
        .map_err(|err| match err {
            Error::ConfigNotFound => Error::NoSuchPolicy,
            other => other,
        })?;
    let mut doc = PolicyDoc::try_from(ObjectStore::decrypt_data_with_source(&data)?.plain).map_err(undecodable)?;
    if doc.version == 0 {
        doc.create_date = metadata.mod_time;
        doc.update_date = metadata.mod_time;
    }
    Ok(Record {
        doc,
        revision: metadata.data_dir.filter(|id| !id.is_nil()).map(|id| id.into_bytes()),
    })
}

impl PolicyEdit {
    fn options(&self) -> Result<IamObjectOptions> {
        self.ensure_live()?;
        let mut opts = IamObjectOptions::default();
        opts.add_write_commit_guard(&self.guard);
        Ok(opts)
    }

    pub(crate) async fn current(&self) -> Result<Record> {
        read(self.api.clone(), &self.path, &self.options()?).await
    }

    pub(crate) fn ensure_live(&self) -> Result<()> {
        if self.guard.is_lock_lost() {
            return Err(Error::other("policy object lock lost"));
        }
        Ok(())
    }

    pub(crate) async fn save(&self, doc: &PolicyDoc, create: bool, site: Option<&WriteCommitGuard>) -> Result<()> {
        let data = ObjectStore::prepare_data_for_storage(&serde_json::to_vec(doc)?)?;
        let mut opts = self.options()?;
        opts.max_parity = true;
        if let Some(site) = site {
            super::references::fence(&mut opts, site)?;
        }
        if create {
            opts.http_preconditions = Some(HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            });
        }
        match save_iam_config_with_opts(self.api.clone(), &self.path, data, &opts).await {
            Err(IamStorageError::PreconditionFailed) if create => Err(Error::PolicyAlreadyExists),
            other => other.map_err(Error::from),
        }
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
