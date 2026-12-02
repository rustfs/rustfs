use super::*;
use std::cell::{Cell, RefCell};
use std::collections::HashSet;

#[derive(Default)]
struct Registry {
    peers: RefCell<HashSet<String>>,
    fail_next_load: Cell<bool>,
    fail_next_unload: Cell<bool>,
}

impl MetadataRegistry for Registry {
    fn load(&self, bytes: &[u8]) -> Result<String, NixlError> {
        if self.fail_next_load.replace(false) {
            return Err(NixlError::Token("simulated load failure".to_owned()));
        }
        let name = std::str::from_utf8(bytes)
            .expect("test metadata")
            .split(':')
            .next()
            .expect("agent name");
        self.peers.borrow_mut().insert(name.to_owned());
        Ok(name.to_owned())
    }
    fn unload(&self, name: &str) -> Result<(), NixlError> {
        if self.fail_next_unload.replace(false) {
            return Err(NixlError::Token("simulated backend failure".to_owned()));
        }
        assert!(self.peers.borrow_mut().remove(name));
        Ok(())
    }
}

#[test]
fn pressure_and_expiry_skip_live_transfers_and_unload_native_metadata() {
    let backend = Registry::default();
    let mut cache = RemoteCache::new(2);
    let active = cache
        .acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None)
        .expect("pin a");
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "b", Some(b"b"), None)
            .expect("cache b"),
    );
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "c", Some(b"c"), None)
            .expect("evict b"),
    );
    assert!(!backend.peers.borrow().contains("b"));
    assert!(cache.acquire(&backend, PeerRole::S3Client, "b", None, None).is_err());
    let later = Instant::now() + IDLE_TTL;
    cache.sweep(&backend, later);
    assert_eq!(*backend.peers.borrow(), HashSet::from(["a".to_owned()]));
    assert!(
        cache
            .acquire(&backend, PeerRole::S3Client, "a", Some(b"a:new"), None)
            .is_err()
    );
    drop(active);
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "a", Some(b"a:new"), None)
            .expect("replace idle generation"),
    );
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", None, None).is_ok());
    cache.sweep(&backend, later + IDLE_TTL);
    assert!(backend.peers.borrow().is_empty());
}

#[test]
fn a_failed_transfer_requires_fresh_metadata_after_its_siblings_finish() {
    let backend = Registry::default();
    let mut cache = RemoteCache::new(2);
    let active = cache
        .acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None)
        .expect("in flight");
    cache.mark_stale("a");
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", None, None).is_err());
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None).is_err());
    drop(active);
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None)
            .expect("reconnect"),
    );
    assert!(
        cache
            .acquire(&backend, PeerRole::S3Client, "wrong", Some(b"another"), None)
            .is_err()
    );
    assert!(!backend.peers.borrow().contains("another"));
}

#[test]
fn failed_eviction_cannot_reuse_a_partially_invalidated_registration() {
    let backend = Registry::default();
    let mut cache = RemoteCache::new(1);
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None)
            .expect("initial registration"),
    );
    backend.fail_next_unload.set(true);
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "b", Some(b"b"), None)
            .expect("new registration is usable"),
    );
    assert!(cache.acquire(&backend, PeerRole::S3Client, "b", None, None).is_ok());
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", None, None).is_err());
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None)
            .expect("reload peer"),
    );
}

#[test]
fn idle_lifetime_starts_after_the_last_native_request_finishes() {
    let backend = Registry::default();
    let mut cache = RemoteCache::new(2);
    let first = cache
        .acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None)
        .expect("first lease");
    let last = cache
        .acquire(&backend, PeerRole::S3Client, "a", None, None)
        .expect("second lease");
    // The last idle timestamp predates both transfers.
    last.0.set(Instant::now() - IDLE_TTL - SWEEP_INTERVAL);
    drop(first);
    cache.sweep(&backend, Instant::now());
    assert!(backend.peers.borrow().contains("a"));
    drop(last);
    cache.sweep(&backend, Instant::now() + SWEEP_INTERVAL);
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", None, None).is_ok());
    cache.sweep(&backend, Instant::now() + IDLE_TTL);
    assert!(backend.peers.borrow().is_empty());
}

#[test]
fn unsuccessful_registration_preserves_idle_peers_at_capacity() {
    let backend = Registry::default();
    let mut cache = RemoteCache::new(1);
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None)
            .expect("cache a"),
    );

    backend.fail_next_load.set(true);
    assert!(cache.acquire(&backend, PeerRole::S3Client, "b", Some(b"b"), None).is_err());
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", None, None).is_ok());
    assert!(cache.acquire(&backend, PeerRole::S3Client, "b", Some(b"c"), None).is_err());
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", None, None).is_ok());
    assert_eq!(*backend.peers.borrow(), HashSet::from(["a".to_owned()]));
}

#[test]
fn unexpected_loaded_name_requires_a_refresh_after_its_transfers_finish() {
    let backend = Registry::default();
    let mut cache = RemoteCache::new(2);
    let active = cache
        .acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None)
        .expect("pin a");

    assert!(
        cache
            .acquire(&backend, PeerRole::S3Client, "b", Some(b"a:new"), None)
            .is_err()
    );
    assert!(backend.peers.borrow().contains("a"));
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", None, None).is_err());
    drop(active);
    assert!(cache.acquire(&backend, PeerRole::S3Client, "a", Some(b"a"), None).is_ok());
}

#[test]
fn internode_peers_require_signed_digests_and_resist_s3_client_collisions_or_eviction() {
    let backend = Registry::default();
    let mut cache = RemoteCache::new(1);
    let peer_md = b"rustfs-node1:rail0";
    let peer_digest = [0x11; 32];
    let wrong_digest = [0x22; 32];

    assert!(
        cache
            .acquire(&backend, PeerRole::Internode, "rustfs-node1", Some(peer_md), None)
            .is_err(),
        "internode registrations must require a signed digest"
    );

    // Pre-existing idle S3 squatter is preempted by an authenticated internode peer.
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "rustfs-node1", Some(b"rustfs-node1:squatter"), None)
            .expect("s3 squatter"),
    );
    drop(
        cache
            .acquire(&backend, PeerRole::Internode, "rustfs-node1", Some(peer_md), Some(peer_digest))
            .expect("authenticated internode peer preempts idle squatter"),
    );

    // An S3 client cannot overwrite, reuse, or evict an internode registration.
    assert!(
        cache
            .acquire(&backend, PeerRole::S3Client, "rustfs-node1", Some(b"rustfs-node1:attacker"), None)
            .is_err(),
        "s3 client must not overwrite internode peer"
    );
    assert!(
        cache
            .acquire(&backend, PeerRole::S3Client, "rustfs-node1", None, None)
            .is_err(),
        "s3 client must not reuse internode peer"
    );
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "client-1", Some(b"client-1"), None)
            .expect("s3 client 1"),
    );
    drop(
        cache
            .acquire(&backend, PeerRole::S3Client, "client-2", Some(b"client-2"), None)
            .expect("s3 client 2 evicts client-1, not internode peer"),
    );
    assert!(backend.peers.borrow().contains("rustfs-node1"));
    assert!(!backend.peers.borrow().contains("client-1"));

    // Cached internode lookup enforces the signed digest without evicting the valid peer.
    assert!(
        cache
            .acquire(&backend, PeerRole::Internode, "rustfs-node1", None, Some(wrong_digest))
            .is_err(),
        "cached internode lookup must reject mismatched digest"
    );
    assert!(backend.peers.borrow().contains("rustfs-node1"));
    assert!(
        cache
            .acquire(&backend, PeerRole::Internode, "rustfs-node1", None, Some(peer_digest))
            .is_ok(),
        "cached internode lookup with matching digest succeeds"
    );
    assert!(
        cache
            .acquire(&backend, PeerRole::Internode, "rustfs-node1", Some(peer_md), Some(peer_digest))
            .is_ok(),
        "cached internode lookup with matching metadata and digest reuses registration"
    );
}
