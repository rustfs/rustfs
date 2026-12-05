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
use snapshot::PeerIpSnapshot;
use std::collections::{HashMap, HashSet};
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
    refresh_at: Instant,
}

#[derive(Default)]
struct PeerTopology {
    endpoints: Option<Arc<EndpointServerPools>>,
    literals: Vec<IpAddr>,
    dns: HashMap<String, DnsPeer>,
}

impl PeerTopology {
    fn update(&mut self, endpoints: Option<Arc<EndpointServerPools>>, now: Instant) {
        // A held Arc prevents address reuse, so pointer identity also identifies the published layout.
        if self.endpoints.as_ref().map(Arc::as_ptr) == endpoints.as_ref().map(Arc::as_ptr) {
            return;
        }
        let hosts: HashSet<_> = endpoints
            .as_deref()
            .into_iter()
            .flat_map(|pools| pools.as_ref())
            .flat_map(|pool| pool.endpoints.as_ref())
            .filter(|endpoint| endpoint.url.scheme() != "file")
            .filter_map(|endpoint| endpoint.url.host())
            .collect();

        self.dns.retain(|name, _| hosts.contains(&Host::Domain(name.as_str())));
        self.literals.clear();
        for host in hosts {
            match host {
                Host::Ipv4(ip) => self.literals.push(ip.into()),
                Host::Ipv6(ip) => self.literals.push(ip.into()),
                Host::Domain(name) if !self.dns.contains_key(name) => {
                    self.dns.insert(
                        name.to_owned(),
                        DnsPeer {
                            addresses: Vec::new(),
                            expires_at: now,
                            refresh_at: now,
                        },
                    );
                }
                Host::Domain(_) => {}
            }
        }
        self.endpoints = endpoints;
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
        self.snapshot.load().contains(ip, Instant::now().into_std())
    }

    pub(super) async fn run(
        &self,
        initial_refresh: oneshot::Sender<()>,
        endpoints: impl Fn() -> Option<Arc<EndpointServerPools>>,
        topology_changes: Option<watch::Receiver<u64>>,
    ) {
        self.run_with(initial_refresh, endpoints, topology_changes, |host| async move {
            tokio::net::lookup_host((host, 0))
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
        resolve: impl Fn(String) -> Resolve,
    ) where
        Resolve: Future<Output = Option<Vec<IpAddr>>>,
    {
        let mut topology = PeerTopology::default();
        let mut initial_refresh = Some(initial_refresh);
        loop {
            let now = Instant::now();
            topology.update(endpoints(), now);
            let lookups = topology
                .dns
                .iter_mut()
                .filter(|(_, peer)| peer.refresh_at <= now)
                .map(|(host, peer)| {
                    let lookup = resolve(host.clone());
                    async move {
                        let resolved = tokio::time::timeout(DNS_TIMEOUT, lookup).await.ok().flatten();
                        let finished_at = Instant::now();
                        if let Some(addresses) = resolved.filter(|addresses| !addresses.is_empty()) {
                            peer.addresses = addresses;
                            peer.expires_at = finished_at + DNS_TTL;
                            peer.refresh_at = finished_at + REFRESH_INTERVAL;
                        } else {
                            // A failure leaves the original address expiry in place.
                            peer.refresh_at = finished_at + RETRY_INTERVAL;
                        }
                    }
                });
            futures::future::join_all(lookups).await;

            let now = Instant::now();
            // Publish against the latest layout if it changed while DNS was in flight.
            topology.update(endpoints(), now);
            let mut snapshot = PeerIpSnapshot::default();
            for ip in &topology.literals {
                snapshot.insert_literal(*ip);
            }
            let mut next_refresh = now + REFRESH_INTERVAL;
            for peer in topology.dns.values() {
                if now < peer.expires_at {
                    for ip in &peer.addresses {
                        snapshot.insert_dns(*ip, peer.expires_at.into_std());
                    }
                }
                next_refresh = next_refresh.min(peer.refresh_at);
            }
            self.snapshot.store(snapshot.into());
            if let Some(initial_refresh) = initial_refresh.take() {
                let _ = initial_refresh.send(());
            }

            let Some(changes) = &mut topology_changes else {
                tokio::time::sleep_until(next_refresh).await;
                continue;
            };
            tokio::select! {
                () = tokio::time::sleep_until(next_refresh) => {}
                result = changes.changed() => {
                    if result.is_err() {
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
                assert_eq!(host, "peer.test");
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
                if host == "b.test" {
                    healthy_lookups.set(healthy_lookups.get() + 1);
                }
                if host == "a.test" || stage == 3 {
                    status_tx.send(()).unwrap();
                }
                std::future::ready(match (host.as_str(), stage) {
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
    async fn topology_notification_retires_in_flight_dns_answers_before_publication() {
        let peers = ClusterPeerIps::default();
        let (initial_refresh, warmed) = oneshot::channel();
        let (changed, changes) = watch::channel(0);
        let checking_retired_peer = Notify::new();
        let finish_retired_lookup = Notify::new();
        let checking_replacement = Notify::new();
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
                let checking_retired_peer = &checking_retired_peer;
                let finish_retired_lookup = &finish_retired_lookup;
                let checking_replacement = &checking_replacement;
                async move {
                    if host == "retiring.test" {
                        checking_retired_peer.notify_one();
                        finish_retired_lookup.notified().await;
                        Some(vec![retired])
                    } else {
                        assert_eq!(host, "replacement.test");
                        checking_replacement.notify_one();
                        std::future::pending().await
                    }
                }
            },
        );
        let observe = async {
            warmed.await.expect("initial topology was published");
            assert!(peers.contains(original));
            topology.replace(endpoint_snapshot(&["http://retiring.test:9000/drive"]));
            changed.send_replace(1);
            checking_retired_peer.notified().await;
            assert_eq!(start.elapsed(), Duration::ZERO, "topology notification should wake an idle worker");
            topology.replace(endpoint_snapshot(&["http://replacement.test:9000/drive", "http://192.0.2.12:9000/drive"]));
            changed.send_replace(2);
            finish_retired_lookup.notify_one();
            checking_replacement.notified().await;
            assert!(!peers.contains(original));
            assert!(!peers.contains(retired));
            assert!(peers.contains(replacement_literal));
        };
        tokio::select! {
            _ = resolve => panic!("DNS worker exited while applying topology"),
            () = observe => {}
        }
    }
}
