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

//! Per-server application-context slot (backlog#1052 S2).
//!
//! The S3 service starts serving before storage and IAM finish initializing,
//! so a server cannot hold its `AppContext` at construction time. This slot is
//! the late-bound carrier: startup creates one per server, hands it to the
//! request-path owners (the `FS` service), and installs the `AppContext` into
//! it once IAM bootstrap completes.
//!
//! Some legacy, non-request call sites still use the ambient compatibility
//! resolver. Request dispatch must instead use the strict installed-context
//! accessors: once a request carries a server slot, an empty slot means that
//! server is not ready rather than that another server's global context applies.

use super::global::{AppContext, get_global_app_context};
use crate::app::storage_api::context::{BootstrapLocalTarget, ECStore, InstanceContext};
use crate::storage_api::cluster::EndpointServerPools;
use arc_swap::ArcSwapOption;
use rustfs_protos::proto_gen::node_service::AdminV5PeerCapabilities;
use std::borrow::Borrow;
use std::sync::{Arc, OnceLock};
use tokio::sync::watch;
use tokio_util::sync::{CancellationToken, DropGuard};

/// Lock-free, hot-reloadable cache for a server's heal-control topology fingerprint.
#[derive(Default)]
pub struct HealTopologyFingerprintCache {
    value: ArcSwapOption<String>,
}

impl std::fmt::Debug for HealTopologyFingerprintCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HealTopologyFingerprintCache")
            .field("initialized", &self.value.load().is_some())
            .finish()
    }
}

impl HealTopologyFingerprintCache {
    pub fn new() -> Self {
        Self {
            value: ArcSwapOption::const_empty(),
        }
    }

    pub fn get(&self) -> Option<String> {
        self.value.load_full().map(|value| (*value).clone())
    }

    pub fn is_initialized(&self) -> bool {
        self.value.load().is_some()
    }

    /// Initialize once if empty; returns `Err(value)` when already populated.
    pub fn set(&self, value: String) -> Result<(), String> {
        let prev = self
            .value
            .compare_and_swap(&None::<Arc<String>>, Some(Arc::new(value.clone())));
        if prev.is_none() { Ok(()) } else { Err(value) }
    }

    /// Atomically replace the cached fingerprint on live topology hot-reload.
    pub fn replace(&self, value: String) -> Option<String> {
        self.value.swap(Some(Arc::new(value))).map(|previous| (*previous).clone())
    }
}

type KmsReloadHandler = for<'a> fn(&'a ServerContextSlot, &'a str, &'a str) -> futures::future::BoxFuture<'a, Option<String>>;

struct KmsReloadPeer {
    available: fn(&ECStore) -> bool,
    apply: KmsReloadHandler,
}

/// Late-bound, per-server handle to the application context.
pub struct ServerContextSlot {
    pub(crate) text_build_requests: Arc<rustfs_table_catalog::VectorTextBuildRequests>,
    vector_worker: ArcSwapOption<VectorWorker>,
    // Prove Send and Sync for the storage graph once at construction. Otherwise
    // rustc repeats that work for each handler future carrying a request.
    bindings: Box<dyn Borrow<ServerBindings> + Send + Sync>,
    heal_topology_fingerprint: Arc<HealTopologyFingerprintCache>,
    pub(crate) admin_v5_peer_capabilities: OnceLock<AdminV5PeerCapabilities>,
    /// The path mode installed in this server's gateway, shared by its listeners.
    pub(crate) admin_v5_strict_paths: OnceLock<bool>,
    kms_reload_peer: OnceLock<KmsReloadPeer>,
}

#[derive(Default)]
struct ServerBindings {
    app_context: ArcSwapOption<AppContext>,
    instance_ctx: Option<Arc<InstanceContext>>,
    #[cfg(feature = "internode-transport")]
    peer_control: std::sync::Weak<crate::app::storage_api::context::InstalledControlService>,
}

impl Default for ServerContextSlot {
    fn default() -> Self {
        Self::with_bindings(ServerBindings::default())
    }
}

// Manual Debug: AppContext is not Debug, so summarize installation state.
impl std::fmt::Debug for ServerContextSlot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerContextSlot")
            .field("app_context_installed", &self.bindings().app_context.load().is_some())
            .field("heal_topology_fingerprint_initialized", &self.heal_topology_fingerprint.is_initialized())
            .finish()
    }
}

impl rustfs_table_catalog::CatalogServerContext for ServerContextSlot {
    fn installed_object_store(&self) -> Option<Arc<crate::app::storage_api::context::ECStore>> {
        self.installed_app_context().map(|context| context.object_store())
    }

    fn has_installed_app_context(&self) -> bool {
        self.installed_app_context().is_some()
    }
}

struct VectorWorker {
    stopping: CancellationToken,
    finished: CancellationToken,
}

impl ServerContextSlot {
    pub(crate) const VECTOR_WORKER_HEADER: &'static str = "x-rustfs-vector-worker";

    /// Keep reporting this server's worker until its owner has joined all claimed work.
    pub(crate) fn track_vector_worker(&self, stopping: &CancellationToken) -> DropGuard {
        let finished = CancellationToken::new();
        self.vector_worker.store(Some(Arc::new(VectorWorker {
            stopping: stopping.clone(),
            finished: finished.clone(),
        })));
        finished.drop_guard()
    }

    pub(crate) fn vector_worker_status(&self) -> Option<&'static str> {
        let worker = self.vector_worker.load();
        let worker = worker.as_ref()?;
        if worker.finished.is_cancelled() {
            None
        } else if worker.stopping.is_cancelled() {
            Some("draining")
        } else {
            Some("running")
        }
    }

    pub(crate) async fn wait_for_stopping_vector_worker(&self) {
        if let Some(worker) = self.vector_worker.load_full()
            && worker.stopping.is_cancelled()
        {
            worker.finished.cancelled().await;
        }
    }

    pub fn new() -> Arc<Self> {
        Arc::default()
    }

    fn with_bindings(bindings: ServerBindings) -> Self {
        Self {
            text_build_requests: Arc::default(),
            vector_worker: ArcSwapOption::empty(),
            bindings: Box::new(bindings),
            heal_topology_fingerprint: Arc::new(HealTopologyFingerprintCache::new()),
            admin_v5_peer_capabilities: OnceLock::new(),
            admin_v5_strict_paths: OnceLock::new(),
            kms_reload_peer: OnceLock::new(),
        }
    }

    fn bindings(&self) -> &ServerBindings {
        self.bindings.as_ref().borrow()
    }

    /// Bind the listener to its foundation before it can accept requests.
    pub fn with_instance_context(ctx: Arc<InstanceContext>) -> Arc<Self> {
        Arc::new(Self::with_bindings(ServerBindings {
            instance_ctx: Some(ctx),
            ..ServerBindings::default()
        }))
    }

    #[cfg(feature = "internode-transport")]
    pub(crate) fn with_peer_control(
        ctx: Arc<InstanceContext>,
        control: Option<&Arc<crate::app::storage_api::context::InstalledControlService>>,
    ) -> Arc<Self> {
        Arc::new(Self::with_bindings(ServerBindings {
            instance_ctx: Some(ctx),
            peer_control: control.map(Arc::downgrade).unwrap_or_default(),
            ..ServerBindings::default()
        }))
    }

    #[cfg(feature = "internode-transport")]
    pub(crate) fn peer_control(&self) -> Option<Arc<crate::app::storage_api::context::InstalledControlService>> {
        self.bindings().peer_control.upgrade()
    }

    /// Install this server's application context (once). Returns `false` if
    /// the slot was already installed; the first installation wins, matching
    /// the process-global singleton's `get_or_init` semantics.
    pub fn install(&self, context: Arc<AppContext>) -> bool {
        self.try_install(context).is_ok()
    }

    /// Claim the slot before any process-global application publication.
    /// Repeated installation, even of the same Arc, is an explicit conflict.
    pub fn try_install(&self, context: Arc<AppContext>) -> std::io::Result<()> {
        if self
            .bootstrap_target()
            .is_some_and(|target| !target.is_for_store(&context.object_store()))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "application context does not belong to this server foundation",
            ));
        }
        let previous = self
            .bindings()
            .app_context
            .compare_and_swap(&None::<Arc<AppContext>>, Some(context));
        if previous.is_some() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "server application context is already installed",
            ));
        }
        Ok(())
    }

    /// Atomically swap the installed application context for the same server
    /// foundation during a live zero-downtime topology hot-reload.
    pub fn swap_app_context(&self, context: Arc<AppContext>) -> std::io::Result<Arc<AppContext>> {
        if self
            .bootstrap_target()
            .is_some_and(|target| !target.is_for_store(&context.object_store()))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "hot-reloaded application context does not belong to this server foundation",
            ));
        }
        loop {
            let current = self.bindings().app_context.load_full().ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::NotFound, "server application context is not installed yet")
            })?;
            let prev = self
                .bindings()
                .app_context
                .compare_and_swap(&Some(Arc::clone(&current)), Some(Arc::clone(&context)));
            if prev.as_ref().is_some_and(|observed| Arc::ptr_eq(observed, &current)) {
                return Ok(current);
            }
        }
    }

    /// Immutable, restricted startup capability; never resolves an ambient store.
    pub fn bootstrap_target(&self) -> Option<BootstrapLocalTarget> {
        self.bindings().instance_ctx.clone().map(BootstrapLocalTarget::new)
    }

    /// Pin the listener's endpoint topology, including before application startup completes.
    pub(crate) fn transport_endpoint_snapshot(&self) -> Option<Arc<EndpointServerPools>> {
        self.installed_object_store()
            .and_then(|store| store.instance_endpoint_snapshot())
            .or_else(|| self.bindings().instance_ctx.as_ref()?.endpoint_snapshot())
    }

    pub(crate) fn subscribe_transport_topology(&self) -> Option<watch::Receiver<u64>> {
        self.installed_object_store()
            .map(|store| store.subscribe_topology_generation())
            .or_else(|| {
                self.bindings()
                    .instance_ctx
                    .as_ref()
                    .map(|instance| instance.subscribe_topology_generation())
            })
    }

    /// Only a management listener advertising ReloadKms installs this callback.
    pub(crate) fn install_kms_reload(&self, available: fn(&ECStore) -> bool, apply: KmsReloadHandler) {
        self.kms_reload_peer.get_or_init(|| KmsReloadPeer { available, apply });
    }

    pub(crate) fn kms_reload_handler(&self) -> Option<KmsReloadHandler> {
        let peer = self.kms_reload_peer.get()?;
        let store = self.installed_object_store()?;
        (peer.available)(&store).then_some(peer.apply)
    }

    /// This server's installed application context, if startup has completed.
    ///
    /// Request-scoped resolution must use this accessor so an empty slot never
    /// resolves through another server's ambient context.
    pub fn installed_app_context(&self) -> Option<Arc<AppContext>> {
        self.bindings().app_context.load_full()
    }

    /// This server's installed object store, if startup has completed.
    pub fn installed_object_store(&self) -> Option<Arc<ECStore>> {
        self.installed_app_context().map(|context| context.object_store())
    }

    /// This server's application context: the installed one, or the
    /// process-global singleton as the legacy compatibility default.
    ///
    /// This accessor is for callers without request-slot semantics. Request
    /// dispatch must use [`Self::installed_app_context`] instead.
    pub fn app_context(&self) -> Option<Arc<AppContext>> {
        self.installed_app_context().or_else(get_global_app_context)
    }

    /// This server's object store, resolved through [`Self::app_context`].
    pub fn object_store(&self) -> Option<Arc<ECStore>> {
        self.app_context().map(|context| context.object_store())
    }

    pub fn heal_topology_fingerprint(&self) -> Arc<HealTopologyFingerprintCache> {
        Arc::clone(&self.heal_topology_fingerprint)
    }
}

#[cfg(test)]
mod tests {
    use super::{ServerContextSlot, get_global_app_context};
    use std::sync::Arc;

    // Before anything is installed — and with no global AppContext in this
    // process (nextest runs each test in its own process) — resolution yields
    // nothing: the same "not ready yet" answer the ambient path gives before
    // IAM bootstrap completes.
    #[test]
    fn empty_slot_retains_ambient_compatibility() {
        let slot = ServerContextSlot::new();
        assert_eq!(slot.app_context().is_some(), get_global_app_context().is_some());
        assert_eq!(slot.object_store().is_some(), get_global_app_context().is_some());
    }

    #[test]
    fn transport_endpoint_snapshot_follows_the_bound_instance() {
        use super::{EndpointServerPools, InstanceContext};
        use crate::storage_api::cluster::{Endpoint, Endpoints, PoolEndpoints};

        let instance = Arc::new(InstanceContext::new());
        instance.set_endpoints(EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: Endpoints::from(vec![Endpoint::try_from("http://peer.test:80/drive").unwrap()]),
            cmd_line: String::new(),
            platform: String::new(),
        }]));

        let slot = ServerContextSlot::with_instance_context(Arc::clone(&instance));
        assert!(slot.installed_app_context().is_none());
        assert!(slot.subscribe_transport_topology().is_some());
        let snapshot = slot.transport_endpoint_snapshot().unwrap();
        assert!(Arc::ptr_eq(&snapshot, &slot.transport_endpoint_snapshot().unwrap()));

        let mut updated = snapshot.as_ref().clone();
        updated.0[0].endpoints = Endpoints::from(vec![Endpoint::try_from("http://new-peer.test:9000/drive").unwrap()]);
        assert!(instance.replace_endpoints(updated).is_some());
        let current = slot.transport_endpoint_snapshot().unwrap();
        assert!(!Arc::ptr_eq(&snapshot, &current));
        assert_eq!(snapshot.0[0].endpoints.as_ref()[0].url.host_str(), Some("peer.test"));
        assert_eq!(current.0[0].endpoints.as_ref()[0].url.host_str(), Some("new-peer.test"));
        assert!(ServerContextSlot::new().transport_endpoint_snapshot().is_none());
    }

    #[test]
    fn heal_topology_cache_is_owned_by_each_server_slot() {
        let first = ServerContextSlot::new();
        let second = ServerContextSlot::new();

        assert!(!Arc::ptr_eq(&first.heal_topology_fingerprint(), &second.heal_topology_fingerprint()));
    }
}
