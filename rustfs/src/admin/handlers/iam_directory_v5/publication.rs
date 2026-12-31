// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Protect a single IAM edit from topology or site changes. A distributed
//! receipt is complete only when every node confirms the committed revision.

use super::confirm_iam_change;
use crate::admin::handlers::{
    admin_v5::{can_write_local_settings, deployment_methods, single_node_deployment, supports_revisioned_writes},
    mutation_receipt_v5::{IamReplay, Permit, Request},
    site_replication::SiteReplicationLifecycleGuard,
};
use crate::admin::operation::AdminRequest;
use crate::admin::runtime_sources::{AppContext, current_notification_system_for_context};
use crate::admin::storage_api::runtime::ECStore;
use crate::app::express_usecase::{revoke_express_iam_policy_cluster_wide, revoke_express_principal_cluster_wide};
use crate::storage::rpc::node_service::heal::heal_topology_fingerprint;
use crate::storage_api::cluster::EndpointServerPools;
use crate::storage_api::site_replication::WriteCommitGuard;
use rustfs_protos::IamCacheRevision;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde_json::Value;
use std::sync::Arc;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

struct Fleet {
    endpoints: Arc<EndpointServerPools>,
    fingerprint: String,
    site: WriteCommitGuard,
}

pub(in crate::admin::handlers) struct IamWrite {
    // Release the shared lock before unpinning the topology and lifecycle.
    fleet: Option<Fleet>,
    local_site: Option<WriteCommitGuard>,
    replicate: bool,
    _topology: tokio::sync::OwnedRwLockReadGuard<()>,
    _lifecycle: SiteReplicationLifecycleGuard,
    store: Arc<ECStore>,
}

impl IamWrite {
    pub(in crate::admin::handlers) async fn acquire(
        req: &AdminRequest,
        store: &Arc<ECStore>,
        method: &'static str,
        distributed_shape: bool,
    ) -> S3Result<Self> {
        let replicated = super::super::admin_v5::replicated_iam_write(method) && distributed_shape;
        if single_node_deployment(store) {
            if !can_write_local_settings(store) {
                return Err(unavailable());
            }
            let lifecycle = SiteReplicationLifecycleGuard::acquire().await?;
            let topology = store.try_pin_topology().ok_or_else(unavailable)?;
            if !can_write_local_settings(store) {
                return Err(unavailable());
            }
            let local_site = if crate::site_replication::site_replication_inactive_on(store.clone()).await? {
                None
            } else if replicated {
                Some(crate::site_replication::lock_site_replication_for_iam(store.clone(), true, false).await?)
            } else {
                return Err(unavailable());
            };
            return Ok(Self {
                fleet: None,
                local_site,
                replicate: false,
                _topology: topology,
                _lifecycle: lifecycle,
                store: store.clone(),
            });
        }

        if !distributed_shape || !supports_revisioned_writes(store) {
            return Err(unavailable());
        }
        let lifecycle = SiteReplicationLifecycleGuard::acquire().await?;
        let topology = store.try_pin_topology().ok_or_else(unavailable)?;
        let endpoints = store.instance_endpoint_snapshot().ok_or_else(unavailable)?;
        if single_node_deployment(store) || !deployment_methods(req, store).await.contains(&method) {
            return Err(unavailable());
        }
        let fingerprint = heal_topology_fingerprint(&endpoints).map_err(|_| unavailable())?;
        let site = crate::site_replication::lock_site_replication_for_iam(store.clone(), replicated, true)
            .await
            .map_err(|_| unavailable())?;
        let guard = Self {
            local_site: None,
            replicate: false,
            fleet: Some(Fleet {
                endpoints,
                fingerprint,
                site,
            }),
            _topology: topology,
            _lifecycle: lifecycle,
            store: store.clone(),
        };
        guard.check(store)?;
        Ok(guard)
    }

    pub(in crate::admin::handlers) fn site(&self) -> Option<&WriteCommitGuard> {
        self.fleet.as_ref().map(|fleet| &fleet.site)
    }

    // A local namespace lock has no lease signal. It still serializes the
    // snapshot with removal, but only a distributed commit uses a lease fence.
    pub(in crate::admin::handlers) fn publication_lock(&self) -> Option<&WriteCommitGuard> {
        self.site().or(self.local_site.as_ref())
    }

    // Hold the site state lock until the new generation and all cache
    // publications are confirmed. An aborted edit leaves a redundant snapshot.
    pub(in crate::admin::handlers) async fn prepare_replication(&mut self) -> S3Result<()> {
        if let Some(site) = self.publication_lock() {
            self.replicate = crate::site_replication::prepare_site_iam_snapshot(self.store.clone(), site).await?;
        }
        Ok(())
    }

    pub(in crate::admin::handlers) fn check(&self, current: &Arc<ECStore>) -> S3Result<()> {
        if !Arc::ptr_eq(&self.store, current) || !supports_revisioned_writes(current) {
            return Err(unavailable());
        }
        match &self.fleet {
            Some(fleet)
                if !fleet.site.is_lock_lost()
                    && current
                        .instance_endpoint_snapshot()
                        .is_some_and(|live| Arc::ptr_eq(&live, &fleet.endpoints)) =>
            {
                Ok(())
            }
            None if can_write_local_settings(current) && !self.publication_lock().is_some_and(WriteCommitGuard::is_lock_lost) => {
                Ok(())
            }
            _ => Err(unavailable()),
        }
    }

    pub(in crate::admin::handlers) async fn lookup(
        &self,
        request: &Request,
        app: &AppContext,
        id: &str,
    ) -> S3Result<Option<Value>> {
        self.check(&app.object_store())?;
        if self.fleet.is_none() {
            return request.lookup(&self.store).await;
        }
        match request.lookup_iam(&self.store).await? {
            None => Ok(None),
            Some(IamReplay::Complete(value)) => Ok(Some(value)),
            Some(IamReplay::Awaiting(permit, revision, value)) => {
                self.publish(app, id, revision).await?;
                permit.finish(&value).await?;
                Ok(Some(value))
            }
        }
    }

    // Keep standalone revocation unchanged. A failed read-back may still mean
    // the edit committed, in which case revocation must run even without a tag.
    pub(in crate::admin::handlers) async fn confirm<T>(
        &self,
        committed: S3Result<T>,
        changed: bool,
        revoke: impl Future<Output = S3Result<()>>,
    ) -> S3Result<T> {
        let revoke_now = changed && (self.fleet.is_none() || committed.is_err());
        confirm_iam_change(committed, revoke_now, revoke).await
    }

    pub(in crate::admin::handlers) async fn finish(
        self,
        mut permit: Permit,
        app: &AppContext,
        id: &str,
        revision: IamCacheRevision,
        value: &Value,
        changed: bool,
    ) -> S3Result<()> {
        let deletion = if self.replicate && changed {
            match revision {
                IamCacheRevision::User(None) | IamCacheRevision::UserAccess { mapping: None, .. } => {
                    let site = self.publication_lock().ok_or_else(unavailable)?;
                    crate::site_replication::record_site_iam_removal(
                        self.store.clone(),
                        site,
                        id,
                        matches!(revision, IamCacheRevision::User(None)),
                    )
                    .await
                }
                _ => Ok(()),
            }
        } else {
            Ok(())
        };
        // Never skip cache invalidation when a tombstone or checkpoint fails.
        if self.fleet.is_some() {
            let saved = match deletion {
                Ok(()) => permit.stage_iam(revision, value).await,
                Err(error) => Err(error),
            };
            self.publish(app, id, revision).await?;
            saved?;
        } else {
            deletion?;
        }
        let result = permit.finish(value).await;
        let replicate = self.replicate;
        drop(self);
        if replicate {
            crate::site_replication::deliver_site_iam_snapshot().await;
        }
        result
    }

    async fn publish(&self, app: &AppContext, id: &str, revision: IamCacheRevision) -> S3Result<()> {
        let fleet = self.fleet.as_ref().ok_or_else(unavailable)?;
        let iam = app.iam().handle();
        let local = async {
            match revision {
                IamCacheRevision::Policy(expected) => iam.refresh_policy_revision(id, expected).await,
                IamCacheRevision::User(expected) => iam.refresh_user_revision(id, expected).await,
                IamCacheRevision::UserAccess { principal, mapping } => {
                    iam.refresh_user_access_revision(id, principal, mapping).await
                }
            }
            .map_err(|_| unavailable())
        };
        let remote = async {
            self.check(&app.object_store())?;
            let notifications = current_notification_system_for_context(Some(app)).ok_or_else(unavailable)?;
            notifications
                .refresh_iam_cache(&fleet.endpoints, self.store.id, &fleet.fingerprint, id, revision)
                .await
                .map_err(|_| unavailable())
        };
        let (local_result, remote_result) = tokio::join!(local, remote);
        // Revoke after publication so a stale cached policy cannot mint a
        // replacement session between revocation and the refresh.
        match revision {
            IamCacheRevision::Policy(_) => revoke_express_iam_policy_cluster_wide(Some(app)).await?,
            _ => revoke_express_principal_cluster_wide(Some(app), [id]).await?,
        }
        local_result?;
        remote_result?;
        self.check(&app.object_store())
    }
}
