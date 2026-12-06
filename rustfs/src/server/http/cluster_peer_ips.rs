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

mod snapshot;

use crate::storage_api::cluster::EndpointServerPools;
use arc_swap::ArcSwap;
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use snapshot::PeerIpSnapshot;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet, binary_heap::PeekMut, hash_map::Entry};
use std::future::Future;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;
use url::Host;

const DNS_TTL: Duration = Duration::from_secs(30);
const REFRESH_INTERVAL: Duration = Duration::from_secs(15);
const RETRY_INTERVAL: Duration = Duration::from_secs(5);
const DNS_TIMEOUT: Duration = Duration::from_secs(2);

struct DnsPeer {
    addresses: Vec<IpAddr>,
    expires_at: Instant,
}

#[derive(Default)]
struct PeerTopology {
    endpoints: Option<Arc<EndpointServerPools>>,
    literals: Vec<IpAddr>,
    dns: HashMap<Arc<str>, DnsPeer>,
    refreshes: BinaryHeap<Reverse<(Instant, Arc<str>)>>,
}

impl PeerTopology {
    fn update(&mut self, endpoints: Option<Arc<EndpointServerPools>>, now: Instant) -> bool {
        // A held Arc prevents address reuse, so pointer identity also identifies the published layout.
        if self.endpoints.as_ref().map(Arc::as_ptr) == endpoints.as_ref().map(Arc::as_ptr) {
            return false;
        }
        let hosts: HashSet<_> = endpoints
            .as_deref()
            .into_iter()
            .flat_map(|pools| pools.as_ref())
            .flat_map(|pool| pool.endpoints.as_ref())
            .filter(|endpoint| endpoint.url.scheme() != "file")
            .filter_map(|endpoint| endpoint.url.host())
            .collect();

        self.dns.retain(|name, _| hosts.contains(&Host::Domain(name.as_ref())));
        self.refreshes.retain(|Reverse((_, host))| self.dns.contains_key(host));
        self.literals.clear();
        for host in hosts {
            match host {
                Host::Ipv4(ip) => self.literals.push(ip.into()),
                Host::Ipv6(ip) => self.literals.push(ip.into()),
                Host::Domain(name) if !self.dns.contains_key(name) => {
                    let host: Arc<str> = Arc::from(name);
                    self.refreshes.push(Reverse((now, Arc::clone(&host))));
                    self.dns.insert(
                        host,
                        DnsPeer {
                            addresses: Vec::new(),
                            expires_at: now,
                        },
                    );
                }
                Host::Domain(_) => {}
            }
        }
        self.endpoints = endpoints;
        true
    }

    fn take_due(&mut self, now: Instant) -> Option<Arc<str>> {
        let next = self.refreshes.peek_mut()?;
        let Reverse((deadline, _)) = &*next;
        if now < *deadline {
            return None;
        }
        let Reverse((_, host)) = PeekMut::pop(next);
        Some(host)
    }

    fn finish_lookup(&mut self, host: Arc<str>, addresses: Option<Vec<IpAddr>>, finished_at: Instant) -> bool {
        // Removing and re-adding a hostname creates a different key allocation.
        let identity = Arc::as_ptr(&host);
        let Entry::Occupied(mut entry) = self.dns.entry(host) else {
            return false;
        };
        if !std::ptr::eq(Arc::as_ptr(entry.key()), identity) {
            return false;
        }
        let peer = entry.get_mut();
        let (interval, changed) = if let Some(addresses) = addresses.filter(|addresses| !addresses.is_empty()) {
            peer.addresses = addresses;
            peer.expires_at = finished_at + DNS_TTL;
            (REFRESH_INTERVAL, true)
        } else {
            // A failure leaves the original address expiry in place.
            (RETRY_INTERVAL, false)
        };
        self.refreshes
            .push(Reverse((finished_at + interval, Arc::clone(entry.key()))));
        changed
    }

    fn snapshot(&self, now: Instant) -> PeerIpSnapshot {
        let mut snapshot = PeerIpSnapshot::default();
        for ip in &self.literals {
            snapshot.insert_literal(*ip);
        }
        for peer in self.dns.values().filter(|peer| now < peer.expires_at) {
            for ip in &peer.addresses {
                snapshot.insert_dns(*ip, peer.expires_at.into_std());
            }
        }
        snapshot
    }
}

/// Refreshes configured peer membership independently of incoming connections.
/// The listener primes the first snapshot before accepting. Unresolved and expired
/// addresses always stay on the external transport policy.
#[derive(Default)]
pub(super) struct ClusterPeerIps {
    snapshot: ArcSwap<PeerIpSnapshot>,
}

impl ClusterPeerIps {
    pub(super) fn contains(&self, ip: IpAddr) -> bool {
        self.snapshot.load().contains(ip, || Instant::now().into_std())
    }

    pub(super) async fn run(
        &self,
        initial_refresh: oneshot::Sender<()>,
        endpoints: impl Fn() -> Option<Arc<EndpointServerPools>>,
        topology_changes: Option<watch::Receiver<u64>>,
    ) {
        self.run_with(initial_refresh, endpoints, topology_changes, |host| async move {
            tokio::net::lookup_host((host.as_ref(), 0))
                .await
                .ok()
                .map(|addrs| addrs.map(|addr| addr.ip()).collect())
        })
        .await;
    }

    async fn run_with<Resolve>(
        &self,
        initial_refresh: oneshot::Sender<()>,
        endpoints: impl Fn() -> Option<Arc<EndpointServerPools>>,
        mut topology_changes: Option<watch::Receiver<u64>>,
        resolve: impl Fn(Arc<str>) -> Resolve,
    ) where
        Resolve: Future<Output = Option<Vec<IpAddr>>>,
    {
        let mut topology = PeerTopology::default();
        let mut pending = FuturesUnordered::new();
        let mut initial_refresh = Some(initial_refresh);
        let warmup_deadline = Instant::now() + DNS_TIMEOUT;
        let mut changed_addresses = false;

        loop {
            let now = Instant::now();
            let changed_layout = topology.update(endpoints(), now);
            if changed_layout || changed_addresses {
                self.snapshot.store(topology.snapshot(now).into());
                changed_addresses = false;
            }

            while let Some(host) = topology.take_due(now) {
                let lookup = resolve(Arc::clone(&host));
                pending.push(async move {
                    let addresses = tokio::time::timeout(DNS_TIMEOUT, lookup).await.ok().flatten();
                    (host, addresses, Instant::now())
                });
            }

            let mut next_refresh = now + REFRESH_INTERVAL;
            if let Some(Reverse((deadline, _))) = topology.refreshes.peek() {
                next_refresh = next_refresh.min(*deadline);
            }
            if initial_refresh.is_some() {
                if pending.is_empty() || now >= warmup_deadline {
                    if let Some(initial_refresh) = initial_refresh.take() {
                        let _ = initial_refresh.send(());
                    }
                } else {
                    next_refresh = next_refresh.min(warmup_deadline);
                }
            }

            tokio::select! {
                () = tokio::time::sleep_until(next_refresh) => {}
                result = pending.next(), if !pending.is_empty() => {
                    // Fold ready answers into the next publication together.
                    let mut completed = result;
                    while let Some((host, addresses, finished_at)) = completed {
                        changed_addresses |= topology.finish_lookup(host, addresses, finished_at);
                        completed = pending.next().now_or_never().flatten();
                    }
                }
                closed = async {
                    match &mut topology_changes {
                        Some(changes) => changes.changed().await.is_err(),
                        None => std::future::pending().await,
                    }
                } => {
                    if closed {
                        topology_changes = None;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage_api::cluster::{Endpoint, Endpoints, PoolEndpoints};
    use std::cell::RefCell;
    use tokio::sync::{Notify, mpsc};
    use tokio::time::advance;

    fn endpoint_snapshot(urls: &[&str]) -> Arc<EndpointServerPools> {
        let endpoints = urls
            .iter()
            .map(|url| Endpoint::try_from(*url).expect("valid test endpoint"))
            .collect::<Vec<_>>();
        Arc::new(EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: endpoints.len(),
            endpoints: Endpoints::from(endpoints),
            cmd_line: String::new(),
            platform: String::new(),
        }]))
    }

    #[test]
    fn refresh_queue_keeps_new_and_retained_hosts_at_their_own_deadlines() {
        let mut topology = PeerTopology::default();
        let now = Instant::now();
        topology.update(
            Some(endpoint_snapshot(&["http://keep.test:80/drive", "http://retire.test:80/drive"])),
            now,
        );
        let first = topology.take_due(now).expect("first due hostname");
        let second = topology.take_due(now).expect("second due hostname");
        assert_eq!(first.as_ref(), "keep.test");
        assert_eq!(second.as_ref(), "retire.test");
        assert!(topology.take_due(now).is_none());
        assert!(topology.finish_lookup(first, Some(vec![IpAddr::from([192, 0, 2, 1])]), now));
        assert!(!topology.finish_lookup(second, None, now));

        topology.update(
            Some(endpoint_snapshot(&["http://keep.test:80/drive", "http://new.test:80/drive"])),
            now + Duration::from_secs(1),
        );
        assert!(topology.take_due(now).is_none());
        assert_eq!(
            topology
                .take_due(now + Duration::from_secs(1))
                .expect("new host is due")
                .as_ref(),
            "new.test"
        );
        assert!(topology.take_due(now + RETRY_INTERVAL).is_none(), "the retired retry was removed");
        assert_eq!(
            topology
                .take_due(now + REFRESH_INTERVAL)
                .expect("retained host keeps its deadline")
                .as_ref(),
            "keep.test"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn first_snapshot_is_published_before_listener_is_warmed() {
        let peers = ClusterPeerIps::default();
        let (initial_refresh, mut warmed) = oneshot::channel();
        let entered = Notify::new();
        let release = Notify::new();
        let peer: IpAddr = "192.0.2.10".parse().unwrap();
        let literal: IpAddr = "2001:db8::10".parse().unwrap();

        let topology = endpoint_snapshot(&[
            "http://peer.test:80/drive",
            "https://peer.test:443/other",
            "https://[2001:db8::10]:443/drive",
        ]);
        let resolve = peers.run_with(
            initial_refresh,
            || Some(Arc::clone(&topology)),
            None,
            |host| {
                assert_eq!(host.as_ref(), "peer.test");
                async {
                    entered.notify_one();
                    release.notified().await;
                    Some(vec![peer])
                }
            },
        );
        let accept = async {
            entered.notified().await;
            assert!(matches!(warmed.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
            assert!(!peers.contains(peer));
            release.notify_one();
            warmed.await.unwrap();
            assert!(peers.contains("::ffff:192.0.2.10".parse().unwrap()));
            assert!(peers.contains(literal));
            assert!(!peers.contains("192.0.2.11".parse().unwrap()));
        };
        tokio::select! {
            _ = resolve => panic!("DNS worker exited while warming"),
            () = accept => {}
        }
    }

    #[tokio::test(start_paused = true)]
    async fn startup_timeout_is_bounded_and_idle_worker_recovers() {
        let peers = ClusterPeerIps::default();
        let (initial_refresh, warmed) = oneshot::channel();
        let (retry, mut lookup) = mpsc::unbounded_channel();
        let first = std::cell::Cell::new(true);
        let start = Instant::now();
        let peer = IpAddr::from([192, 0, 2, 32]);

        let topology = endpoint_snapshot(&["http://peer.test:9000/drive"]);
        let resolve = peers.run_with(
            initial_refresh,
            || Some(Arc::clone(&topology)),
            None,
            |_| async {
                if first.replace(false) {
                    std::future::pending().await
                } else {
                    retry.send(()).unwrap();
                    Some(vec![peer])
                }
            },
        );
        let observe = async {
            warmed.await.unwrap();
            assert_eq!(start.elapsed(), DNS_TIMEOUT);
            assert!(!peers.contains(peer));
            lookup.recv().await.unwrap();
            assert_eq!(start.elapsed(), DNS_TIMEOUT + RETRY_INTERVAL);
            assert!(peers.contains(peer));
        };
        tokio::select! {
            _ = resolve => panic!("DNS worker exited during retry"),
            () = observe => {}
        }
    }

    #[tokio::test(start_paused = true)]
    async fn partial_dns_failure_preserves_only_unexpired_answers_for_configured_hosts() {
        let peers = ClusterPeerIps::default();
        let (initial_refresh, warmed) = oneshot::channel();
        let (status_tx, mut status_rx) = mpsc::unbounded_channel();
        let state = std::cell::Cell::new(0);
        let healthy_lookups = std::cell::Cell::new(0);
        let initial = IpAddr::from([192, 0, 2, 7]);
        let other = IpAddr::from([192, 0, 2, 8]);
        let moved = IpAddr::from([192, 0, 2, 9]);
        let literal = IpAddr::from([192, 0, 2, 15]);
        let initial_topology = endpoint_snapshot(&[
            "http://a.test:9000/drive",
            "http://b.test:9000/drive",
            "http://192.0.2.15:9000/drive",
        ]);
        let updated_topology = endpoint_snapshot(&["http://b.test:9000/drive", "http://192.0.2.15:9000/drive"]);
        let resolve = peers.run_with(
            initial_refresh,
            || {
                Some(Arc::clone(if state.get() < 3 {
                    &initial_topology
                } else {
                    &updated_topology
                }))
            },
            None,
            |host| {
                let stage = state.get();
                if host.as_ref() == "b.test" {
                    healthy_lookups.set(healthy_lookups.get() + 1);
                }
                if host.as_ref() == "a.test" || stage == 3 {
                    status_tx.send(()).unwrap();
                }
                std::future::ready(match (host.as_ref(), stage) {
                    ("a.test", 0) => Some(vec![initial]),
                    ("a.test", 2) => Some(vec![moved]),
                    ("b.test", _) => Some(vec![other]),
                    _ => None,
                })
            },
        );
        let observe = async {
            status_rx.recv().await.unwrap();
            warmed.await.unwrap();
            assert!(peers.contains(initial));
            state.set(1);
            advance(REFRESH_INTERVAL).await;
            status_rx.recv().await.unwrap();
            assert!(peers.contains(initial));
            advance(RETRY_INTERVAL).await;
            status_rx.recv().await.unwrap();
            assert_eq!(healthy_lookups.get(), 2, "a failing hostname must not refresh healthy hosts early");
            advance(DNS_TTL - REFRESH_INTERVAL - RETRY_INTERVAL).await;
            assert!(!peers.contains(initial), "a failed answer must not extend the original deadline");
            assert!(peers.contains(other));
            assert!(peers.contains(literal));
            status_rx.recv().await.unwrap();
            state.set(2);
            advance(RETRY_INTERVAL).await;
            status_rx.recv().await.unwrap();
            assert!(peers.contains(moved));
            state.set(3);
            advance(REFRESH_INTERVAL).await;
            status_rx.recv().await.unwrap();
            assert!(!peers.contains(moved), "removing a host revokes its cached address at the next refresh");
        };
        tokio::select! {
            _ = resolve => panic!("DNS worker exited during refresh"),
            () = observe => {}
        }
    }
    #[tokio::test(start_paused = true)]
    async fn topology_changes_apply_while_dns_is_in_flight() {
        let peers = ClusterPeerIps::default();
        let (initial_refresh, warmed) = oneshot::channel();
        let (changed, changes) = watch::channel(0);
        let checking_retired_peer = Notify::new();
        let finish_retired_lookup = Notify::new();
        let retired_lookup_finished = Notify::new();
        let checking_replacement = Notify::new();
        let checking_readded_peer = Notify::new();
        let attempts = std::cell::Cell::new(0);
        let start = Instant::now();
        let original = IpAddr::from([192, 0, 2, 10]);
        let retired = IpAddr::from([192, 0, 2, 11]);
        let replacement_literal = IpAddr::from([192, 0, 2, 12]);
        let topology = RefCell::new(endpoint_snapshot(&["http://192.0.2.10:9000/drive"]));

        let resolve = peers.run_with(
            initial_refresh,
            || Some(Arc::clone(&topology.borrow())),
            Some(changes),
            |host| {
                let attempts = &attempts;
                let checking_retired_peer = &checking_retired_peer;
                let finish_retired_lookup = &finish_retired_lookup;
                let retired_lookup_finished = &retired_lookup_finished;
                let checking_replacement = &checking_replacement;
                let checking_readded_peer = &checking_readded_peer;
                async move {
                    match host.as_ref() {
                        "retiring.test" if attempts.replace(attempts.get() + 1) == 0 => {
                            checking_retired_peer.notify_one();
                            finish_retired_lookup.notified().await;
                            retired_lookup_finished.notify_one();
                            Some(vec![retired])
                        }
                        "retiring.test" => {
                            checking_readded_peer.notify_one();
                            std::future::pending().await
                        }
                        "replacement.test" => {
                            checking_replacement.notify_one();
                            std::future::pending().await
                        }
                        _ => panic!("unexpected DNS lookup for {host}"),
                    }
                }
            },
        );
        let observe = async {
            warmed.await.expect("initial topology was published");
            assert!(peers.contains(original));
            topology.replace(endpoint_snapshot(&["http://192.0.2.10:9000/drive", "http://retiring.test:9000/drive"]));
            changed.send_replace(1);
            checking_retired_peer.notified().await;
            assert!(peers.contains(original));
            topology.replace(endpoint_snapshot(&["http://replacement.test:9000/drive", "http://192.0.2.12:9000/drive"]));
            changed.send_replace(2);
            tokio::time::timeout(DNS_TIMEOUT / 2, checking_replacement.notified())
                .await
                .expect("topology publication and its new DNS lookup must not wait for the old lookup");
            assert_eq!(start.elapsed(), Duration::ZERO);
            assert!(!peers.contains(original));
            assert!(peers.contains(replacement_literal));

            topology.replace(endpoint_snapshot(&[
                "http://replacement.test:9000/drive",
                "http://retiring.test:9000/drive",
                "http://192.0.2.12:9000/drive",
            ]));
            changed.send_replace(3);
            checking_readded_peer.notified().await;
            finish_retired_lookup.notify_one();
            retired_lookup_finished.notified().await;
            assert!(
                !peers.contains(retired),
                "a lookup from a retired hostname must not be applied to its replacement"
            );
        };
        tokio::select! {
            _ = resolve => panic!("DNS worker exited while applying topology"),
            result = tokio::time::timeout(REFRESH_INTERVAL, observe) => {
                result.expect("topology regression must complete within one refresh interval");
            }
        }
    }
}
