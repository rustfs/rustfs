//! Native peer registrations owned by one NIXL completion thread.

use super::{Agent, NIXL_METADATA_HEADER, NixlError, nixl_err};
use std::cell::Cell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

const IDLE_TTL: Duration = Duration::from_secs(300);
pub(super) const SWEEP_INTERVAL: Duration = Duration::from_secs(60);

/// Trust domain of a remote NIXL agent registration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerRole {
    /// External S3-over-RDMA client (`x-rustfs-nixl-*` headers).
    S3Client,
    /// Authenticated cluster peer (`read_file_nixl` / `write_file_nixl`).
    Internode,
}

pub(super) trait MetadataRegistry {
    fn load(&self, bytes: &[u8]) -> Result<String, NixlError>;
    fn unload(&self, name: &str) -> Result<(), NixlError>;
}

impl MetadataRegistry for Agent {
    fn load(&self, bytes: &[u8]) -> Result<String, NixlError> {
        self.load_remote_md(bytes).map_err(nixl_err("load remote metadata"))
    }

    fn unload(&self, name: &str) -> Result<(), NixlError> {
        self.invalidate_remote_md(name)
            .map_err(nixl_err("invalidate remote metadata"))
    }
}

struct Peer {
    role: PeerRole,
    metadata: Option<Arc<[u8]>>,
    signed_digest: Option<[u8; 32]>,
    idle_since: Rc<Cell<Instant>>,
}

impl Peer {
    fn idle(&self) -> bool {
        Rc::strong_count(&self.idle_since) == 1
    }

    fn is_fresh(&self) -> bool {
        self.metadata.is_some()
    }

    fn clear_fresh(&mut self) {
        self.metadata = None;
        self.signed_digest = None;
    }

    fn acquire(&self) -> RemoteLease {
        RemoteLease(Rc::clone(&self.idle_since))
    }
}

/// The completion thread drops this lease after the native request handle.
pub(super) struct RemoteLease(Rc<Cell<Instant>>);

impl Drop for RemoteLease {
    fn drop(&mut self) {
        // The cache and this final request are the two remaining owners.
        if Rc::strong_count(&self.0) == 2 {
            self.0.set(Instant::now());
        }
    }
}

pub(super) struct RemoteCache {
    peers: HashMap<String, Peer>,
    capacity: usize,
}

impl RemoteCache {
    pub(super) fn new(capacity: usize) -> Self {
        Self {
            peers: HashMap::new(),
            capacity,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    pub(super) fn acquire(
        &mut self,
        registry: &impl MetadataRegistry,
        role: PeerRole,
        name: &str,
        metadata: Option<&[u8]>,
        expected_digest: Option<[u8; 32]>,
    ) -> Result<RemoteLease, NixlError> {
        if role == PeerRole::Internode && expected_digest.is_none() {
            return Err(NixlError::Token(
                "internode agent registration requires a signed metadata digest".to_owned(),
            ));
        }

        if let Some(peer) = self.peers.get(name) {
            if peer.role != role {
                // An S3 client must never reuse, evict, or collide with a cluster peer.
                // Conversely, an authenticated internode peer preempts an idle S3 squatter.
                if role == PeerRole::S3Client {
                    return Err(NixlError::Token(format!("agent {name:?} is reserved for internode transport")));
                }
                if !peer.idle() {
                    return Err(NixlError::Token(format!("agent {name:?} has active transfers under another role")));
                }
            } else if let Some(cached) = peer.metadata.as_deref() {
                let expected_matches = role != PeerRole::Internode || peer.signed_digest == expected_digest;
                if expected_matches && metadata.is_none_or(|incoming| incoming == cached) {
                    return Ok(peer.acquire());
                }
                if !expected_matches && metadata.is_none() {
                    return Err(NixlError::Token("agent metadata digest mismatch".to_owned()));
                }
                if !peer.idle() {
                    return Err(NixlError::Token("peer metadata changed while transfers are active".to_owned()));
                }
            } else if !peer.idle() {
                return Err(NixlError::Token("peer metadata changed while transfers are active".to_owned()));
            }
            self.evict(registry, name)?;
        }

        let metadata = metadata.ok_or_else(|| NixlError::Token(format!("agent {name:?} needs {NIXL_METADATA_HEADER}")))?;
        // Retry outstanding cleanup before loading another registration.
        self.trim_stale(registry)?;
        let loaded = registry.load(metadata)?;
        if loaded != name {
            if let Some(peer) = self.peers.get_mut(&loaded) {
                // Native loads can merge descriptors into an existing registration.
                peer.clear_fresh();
            } else if let Err(error) = registry.unload(&loaded) {
                self.peers.insert(
                    loaded,
                    Peer {
                        role,
                        metadata: None,
                        signed_digest: None,
                        idle_since: Rc::new(Cell::new(Instant::now())),
                    },
                );
                return Err(error);
            }
            return Err(NixlError::Token(format!("metadata belongs to agent {loaded:?}, request names {name:?}")));
        }
        let peer = Peer {
            role,
            metadata: Some(Arc::from(metadata)),
            signed_digest: if role == PeerRole::Internode { expected_digest } else { None },
            idle_since: Rc::new(Cell::new(Instant::now())),
        };
        let lease = peer.acquire();
        self.peers.insert(loaded, peer);
        // Only a successful registration displaces an idle peer of the same role.
        // Failed cleanup leaves the victim stale for the next admission or periodic sweep.
        let _ = self.trim_role(registry, role);
        Ok(lease)
    }

    fn trim_stale(&mut self, registry: &impl MetadataRegistry) -> Result<(), NixlError> {
        if let Some((stale, _)) = self
            .peers
            .iter()
            .filter(|(_, peer)| peer.idle() && !peer.is_fresh())
            .min_by_key(|(_, peer)| peer.idle_since.get())
        {
            let stale = stale.clone();
            self.evict(registry, &stale)?;
        }
        Ok(())
    }

    fn trim_role(&mut self, registry: &impl MetadataRegistry, role: PeerRole) -> Result<(), NixlError> {
        let role_count = self
            .peers
            .values()
            .filter(|peer| peer.role == role && peer.is_fresh())
            .count();
        if role_count > self.capacity
            && let Some((oldest, _)) = self
                .peers
                .iter()
                .filter(|(_, peer)| peer.idle() && peer.role == role && peer.is_fresh())
                .min_by_key(|(_, peer)| peer.idle_since.get())
        {
            let oldest = oldest.clone();
            self.evict(registry, &oldest)?;
        }
        Ok(())
    }

    fn evict(&mut self, registry: &impl MetadataRegistry, name: &str) -> Result<(), NixlError> {
        // A backend error can occur after native cleanup has partly succeeded.
        // Never reuse a registration once invalidation has started.
        self.mark_stale(name);
        registry.unload(name)?;
        self.peers.remove(name);
        Ok(())
    }

    pub(super) fn mark_stale(&mut self, name: &str) {
        if let Some(peer) = self.peers.get_mut(name) {
            peer.clear_fresh();
        }
    }

    pub(super) fn sweep(&mut self, registry: &impl MetadataRegistry, now: Instant) {
        self.peers.retain(|name, peer| {
            if !peer.idle() || (peer.is_fresh() && now.duration_since(peer.idle_since.get()) < IDLE_TTL) {
                return true;
            }
            peer.clear_fresh();
            registry.unload(name).is_err()
        });
    }
}

#[cfg(test)]
mod tests;
