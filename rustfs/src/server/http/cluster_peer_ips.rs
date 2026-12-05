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

use arc_swap::ArcSwap;
use snapshot::PeerIpSnapshot;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::IpAddr;
use std::time::Duration;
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
        initial_refresh: tokio::sync::oneshot::Sender<()>,
        endpoints: impl Fn() -> HashSet<Host<String>>,
    ) {
        self.run_with(initial_refresh, endpoints, |host| async move {
            tokio::net::lookup_host((host, 0))
                .await
                .ok()
                .map(|addrs| addrs.map(|addr| addr.ip()).collect())
        })
        .await;
    }

    async fn run_with<Resolve>(
        &self,
        initial_refresh: tokio::sync::oneshot::Sender<()>,
        endpoints: impl Fn() -> HashSet<Host<String>>,
        resolve: impl Fn(String) -> Resolve,
    ) where
        Resolve: Future<Output = Option<Vec<IpAddr>>>,
    {
        let mut previous = HashMap::<String, DnsPeer>::new();
        let mut current = HashMap::new();
        let mut initial_refresh = Some(initial_refresh);
        loop {
            let now = Instant::now();
            let mut snapshot = PeerIpSnapshot::default();
            let lookups = endpoints().into_iter().filter_map(|host| {
                let host = match host {
                    Host::Ipv4(ip) => {
                        snapshot.insert_literal(ip.into());
                        return None;
                    }
                    Host::Ipv6(ip) => {
                        snapshot.insert_literal(ip.into());
                        return None;
                    }
                    Host::Domain(host) => host,
                };
                let previous = match previous.remove(&host) {
                    Some(peer) if peer.refresh_at > now => {
                        current.insert(host, peer);
                        return None;
                    }
                    peer => peer,
                };
                let resolve = &resolve;
                Some(async move {
                    let resolved = tokio::time::timeout(DNS_TIMEOUT, resolve(host.clone())).await.ok().flatten();
                    let finished_at = Instant::now();
                    let peer = match resolved.filter(|addresses| !addresses.is_empty()) {
                        Some(addresses) => DnsPeer {
                            addresses,
                            expires_at: finished_at + DNS_TTL,
                            refresh_at: finished_at + REFRESH_INTERVAL,
                        },
                        None => {
                            // A failure may retain the hostname's last answer until its original deadline.
                            let mut peer = previous.filter(|peer| finished_at < peer.expires_at).unwrap_or(DnsPeer {
                                addresses: Vec::new(),
                                expires_at: finished_at,
                                refresh_at: finished_at,
                            });
                            peer.refresh_at = finished_at + RETRY_INTERVAL;
                            peer
                        }
                    };
                    (host, peer)
                })
            });
            let results = futures::future::join_all(lookups).await;
            current.extend(results);

            let now = Instant::now();
            let mut next_refresh = now + REFRESH_INTERVAL;
            for peer in current.values() {
                if now < peer.expires_at {
                    for ip in &peer.addresses {
                        snapshot.insert_dns(*ip, peer.expires_at.into_std());
                    }
                }
                next_refresh = next_refresh.min(peer.refresh_at);
            }
            // Entries left in the old map belong to hosts that left the topology.
            std::mem::swap(&mut current, &mut previous);
            current.clear();

            self.snapshot.store(snapshot.into());
            if let Some(initial_refresh) = initial_refresh.take() {
                let _ = initial_refresh.send(());
            }
            tokio::time::sleep_until(next_refresh).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::{Notify, mpsc, oneshot};
    use tokio::time::advance;

    #[tokio::test(start_paused = true)]
    async fn first_snapshot_is_published_before_listener_is_warmed() {
        let peers = ClusterPeerIps::default();
        let (initial_refresh, mut warmed) = oneshot::channel();
        let entered = Notify::new();
        let release = Notify::new();
        let peer: IpAddr = "192.0.2.10".parse().unwrap();
        let literal: IpAddr = "2001:db8::10".parse().unwrap();

        let resolve = peers.run_with(
            initial_refresh,
            || [Host::Domain("peer.test".into()), Host::Ipv6("2001:db8::10".parse().unwrap())].into(),
            |_| async {
                entered.notify_one();
                release.notified().await;
                Some(vec![peer])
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

        let resolve = peers.run_with(
            initial_refresh,
            || [Host::Domain("peer.test".into())].into(),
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
        let resolve = peers.run_with(
            initial_refresh,
            || {
                let mut hosts = HashSet::from([Host::Domain("b.test".into()), Host::Ipv4([192, 0, 2, 15].into())]);
                if state.get() < 3 {
                    hosts.insert(Host::Domain("a.test".into()));
                }
                hosts
            },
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
}
