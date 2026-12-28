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

//! Read-only coordinator observations from the configured members of this deployment.
use crate::admin::runtime_sources::AppContext;
use crate::admin::storage_api::metrics::{CollectMetricsOpts, MetricType, collect_local_metrics};
use futures::future::BoxFuture;
use futures::{StreamExt, stream};
use jiff::Timestamp;
use rustfs_madmin::metrics::{ScannerAttemptSample, ScannerCheckpointSample, ScannerNodeSample};
use serde::Serialize;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::{Instant, timeout_at};

const PROBE_WINDOW: Duration = Duration::from_secs(2);
const FENCE_WINDOW: Duration = Duration::from_secs(1);
const REUSE_WINDOW: Duration = Duration::from_secs(2);
const PROBE_CONCURRENCY: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum State {
    Scanning,
    Idle,
    Unknown,
}

impl State {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Scanning => "scanning",
            Self::Idle => "idle",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct Summary {
    pub(crate) state: State,
    pub(crate) nodes_total: usize,
    pub(crate) nodes_responded: usize,
    pub(crate) sampled_at: Timestamp,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) leader: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) current: Option<Current>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_attempt: Option<LastAttempt>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) last_success_at: Option<Timestamp>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) checkpoint: Option<ScannerCheckpointSample>,
    #[serde(skip)]
    pub(crate) env_managed_config: Vec<String>,
    #[serde(skip)]
    pub(crate) config_coverage_complete: bool,
    /// Cluster scanner enablement derived from the responding nodes, when known.
    #[serde(skip)]
    pub(crate) scanner_enabled: Option<bool>,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct Current {
    #[serde(skip)]
    pub(crate) epoch: u64,
    pub(crate) cycle: u64,
    pub(crate) started_at: Timestamp,
    pub(crate) objects_scanned: u64,
    pub(crate) leader: String,
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct LastAttempt {
    #[serde(skip)]
    pub(crate) epoch: u64,
    pub(crate) cycle: u64,
    pub(crate) result: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) partial_reason: Option<String>,
    pub(crate) duration_seconds: f64,
}

pub(crate) struct DurableCycle {
    pub(crate) epoch: u64,
    pub(crate) cycle: u64,
    pub(crate) last_success_at: Option<Timestamp>,
}

pub(crate) fn summarize(total: usize, samples: &[(String, ScannerNodeSample)], durable: Option<DurableCycle>) -> Summary {
    let fence = durable.as_ref().map(|record| (record.epoch, record.cycle));
    let covered = total > 0 && total == samples.len();
    let active_count = samples.iter().filter(|(_, node)| node.active).count();
    let mut holders = samples.iter().filter(|(_, node)| node.leader);
    let holder = holders.next();
    let conflict = holders.next().is_some();
    let mut attempts = samples
        .iter()
        .filter_map(|(_, node)| node.last_attempt.as_ref())
        .collect::<Vec<_>>();
    attempts.sort_unstable_by_key(|a| (a.epoch, a.cycle));
    let mut attempts = attempts.into_iter().rev();
    let latest = attempts.next();
    let tied = latest
        .zip(attempts.next())
        .is_some_and(|(a, b)| (a.epoch, a.cycle) == (b.epoch, b.cycle));
    let fenced_leader = holder.filter(|(_, node)| node.epoch.is_some() && node.epoch == fence.map(|(epoch, _)| epoch));
    let current = fenced_leader.and_then(|(host, node)| {
        let epoch = node.epoch?;
        let started_at = node.started_at?;
        if fence != Some((epoch, node.cycle))
            || conflict
            || active_count != 1
            || !node.active
            || latest.is_some_and(|a| (a.epoch, a.cycle) > (epoch, node.cycle))
        {
            return None;
        }
        Some(Current {
            epoch,
            cycle: node.cycle,
            started_at,
            objects_scanned: node.objects_scanned,
            leader: host.clone(),
        })
    });
    let state = if current.is_some() {
        State::Scanning
    } else if covered && active_count == 0 && !conflict && fenced_leader.is_some() {
        State::Idle
    } else {
        State::Unknown
    };
    let scanner_enabled = if state != State::Unknown || samples.iter().any(|(_, node)| node.scanner_enabled == Some(true)) {
        Some(true)
    } else if covered && samples.iter().all(|(_, node)| node.scanner_enabled == Some(false)) {
        Some(false)
    } else {
        None
    };
    let last_attempt = latest
        .filter(|a| covered && !tied && fence.is_some_and(|head| (a.epoch, a.cycle) <= head))
        .or_else(|| {
            // A timed-out follower probe must not hide the fenced leader's
            // verified previous attempt while the leader is actively scanning.
            // Only fall back when the probe set is incomplete and the leader's
            // attempt is the latest in the fenced epoch.
            let head = fence?;
            (state == State::Scanning && !covered && !tied)
                .then(|| fenced_leader.and_then(|(_, node)| node.last_attempt.as_ref()))
                .flatten()
                .filter(|a| {
                    a.epoch == head.0 && a.cycle <= head.1 && latest.is_none_or(|l| (l.epoch, l.cycle) <= (a.epoch, a.cycle))
                })
        })
        .map(|a: &ScannerAttemptSample| LastAttempt {
            epoch: a.epoch,
            cycle: a.cycle,
            result: a.result.clone(),
            partial_reason: a.partial_reason.clone(),
            duration_seconds: a.duration_seconds,
        });
    let leader = (state != State::Unknown)
        .then(|| fenced_leader.map(|(host, _)| host.clone()))
        .flatten();
    let checkpoint = (state != State::Unknown)
        .then(|| fenced_leader.and_then(|(_, node)| node.checkpoint.clone()))
        .flatten();
    let mut env_managed_config: Vec<String> = samples
        .iter()
        .flat_map(|(_, node)| node.env_managed_config.iter().flatten().cloned())
        .collect();
    env_managed_config.sort_unstable();
    env_managed_config.dedup();
    Summary {
        state,
        nodes_total: total,
        nodes_responded: samples.len(),
        sampled_at: Timestamp::now(),
        leader,
        current,
        last_attempt,
        last_success_at: durable.and_then(|record| record.last_success_at),
        checkpoint,
        env_managed_config,
        config_coverage_complete: covered && samples.iter().all(|(_, node)| node.env_managed_config.is_some()),
        scanner_enabled,
    }
}

fn probe(context: &AppContext) -> BoxFuture<'_, Summary> {
    Box::pin(async move {
        let Some(endpoints) = context.endpoints().handle() else { return summarize(0, &[], None) };
        let nodes = endpoints.get_nodes();
        let total = nodes.len();
        let notification = context.notification_system().handle();
        let deadline = Instant::now() + PROBE_WINDOW;
        let mut samples = stream::iter(nodes)
            .map(|node| {
                let notification = notification.as_deref();
                async move {
                    let opts = CollectMetricsOpts::default();
                    let host = if node.grid_host.is_empty() && node.is_local {
                        "local".to_owned()
                    } else {
                        node.grid_host
                    };
                    let fetch = async {
                        if node.is_local {
                            collect_local_metrics(MetricType::SCANNER_SUMMARY, &opts).await.scanner_node
                        } else {
                            notification?
                                .peer_client_for_grid_host(&host)?
                                .get_metrics(MetricType::SCANNER_SUMMARY, &opts)
                                .await
                                .ok()?
                                .scanner_node
                        }
                    };
                    let sample = timeout_at(deadline, fetch).await.ok().flatten()?;
                    Some((host, sample))
                }
            })
            .buffer_unordered(PROBE_CONCURRENCY)
            .filter_map(|sample| async { sample })
            .collect::<Vec<_>>()
            .await;
        // Require distinct configured identities, even if a malformed endpoint table
        // contains overlapping aliases. Missing coverage cannot establish idleness.
        samples.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let responses = samples.len();
        samples.dedup_by(|a, b| a.0 == b.0);
        if responses != samples.len() {
            return summarize(total, &samples, None);
        }
        let fence = if let Some(store) = crate::admin::runtime_sources::current_object_store_handle_for_context(Some(context)) {
            timeout_at(deadline + FENCE_WINDOW, rustfs_scanner::scanner::read_scanner_status_fence(store))
                .await
                .ok()
                .and_then(Result::ok)
        } else {
            None
        };
        let durable = fence.map(|(epoch, record)| DurableCycle {
            epoch,
            cycle: record.next,
            last_success_at: record.last_success_at(),
        });
        summarize(total, &samples, durable)
    })
}

struct Cache {
    owner: Weak<AppContext>,
    observation: Arc<OnceCell<(Instant, Summary)>>,
}

/// Concurrent Console refreshes share a cancellable, bounded fan-out. Never reuse a
/// sample from another server context or refresh its observation timestamp on a hit.
pub(crate) fn read(context: Option<Arc<AppContext>>) -> BoxFuture<'static, Summary> {
    Box::pin(async move {
        static CACHE: Mutex<Option<Cache>> = Mutex::new(None);
        let Some(context) = context else { return summarize(0, &[], None) };
        let owner = Arc::downgrade(&context);
        let observation = {
            let mut cache = CACHE.lock().unwrap_or_else(|e| e.into_inner());
            let cached = cache.as_ref().filter(|entry| {
                entry.owner.ptr_eq(&owner) && entry.observation.get().is_none_or(|(time, _)| time.elapsed() < REUSE_WINDOW)
            });
            if let Some(entry) = cached {
                Arc::clone(&entry.observation)
            } else {
                let observation = Arc::new(OnceCell::new());
                *cache = Some(Cache {
                    owner,
                    observation: Arc::clone(&observation),
                });
                observation
            }
        };
        observation
            .get_or_init(|| async {
                let summary = probe(&context).await;
                (Instant::now(), summary)
            })
            .await
            .1
            .clone()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn durable(epoch: u64, cycle: u64) -> Option<DurableCycle> {
        Some(DurableCycle {
            epoch,
            cycle,
            last_success_at: None,
        })
    }

    fn with_fence(total: usize, samples: &[(String, ScannerNodeSample)]) -> Summary {
        let cycle = samples.iter().find(|(_, node)| node.leader).map_or(0, |(_, node)| node.cycle);
        summarize(total, samples, durable(9, cycle))
    }

    fn node(name: &str, sample: ScannerNodeSample) -> (String, ScannerNodeSample) {
        (name.to_owned(), sample)
    }

    fn leader(cycle: u64) -> ScannerNodeSample {
        ScannerNodeSample {
            active: true,
            leader: true,
            epoch: Some(9),
            cycle,
            started_at: Some(Timestamp::UNIX_EPOCH),
            objects_scanned: 301_363,
            ..Default::default()
        }
    }

    fn partial(epoch: u64, cycle: u64) -> ScannerAttemptSample {
        ScannerAttemptSample {
            epoch,
            cycle,
            result: "partial".into(),
            partial_reason: Some("runtime".into()),
            duration_seconds: 1801.225,
        }
    }

    #[test]
    fn cluster_scanner_only_reports_success_from_durable_history() {
        let when = Timestamp::constant(1_700_000_000, 0);
        // An older peer may send its speculative timestamp even if persistence failed.
        let mut peer = serde_json::to_value(leader(40)).expect("peer sample");
        peer["last_success_at"] = serde_json::json!(when);
        let samples = [node("owner", serde_json::from_value(peer).expect("compatible peer"))];
        assert!(summarize(1, &samples, None).last_success_at.is_none());
        assert!(summarize(1, &samples, durable(9, 40)).last_success_at.is_none());
        let confirmed = Timestamp::constant(1_699_000_000, 0);
        let record = DurableCycle {
            epoch: 9,
            cycle: 40,
            last_success_at: Some(confirmed),
        };
        assert_eq!(summarize(1, &samples, Some(record)).last_success_at, Some(confirmed));
    }

    #[test]
    fn cluster_scanner_requires_a_current_persisted_fence_to_trust_a_leader() {
        let samples = [node("former", leader(40))];
        assert_eq!(summarize(4, &samples, None).state, State::Unknown);
        assert_eq!(summarize(4, &samples, durable(10, 41)).state, State::Unknown);
        assert_eq!(summarize(4, &samples, durable(9, 41)).state, State::Unknown);
        assert_eq!(summarize(4, &samples, durable(9, 40)).state, State::Scanning);
        let idle = [node(
            "owner",
            ScannerNodeSample {
                leader: true,
                epoch: Some(9),
                ..Default::default()
            },
        )];
        assert_eq!(summarize(1, &idle, durable(9, 41)).state, State::Idle);
        assert_eq!(summarize(2, &idle, durable(9, 41)).state, State::Unknown);
        assert_eq!(summarize(1, &idle, None).state, State::Unknown);
    }

    #[test]
    fn cluster_scanner_returns_leader_progress_and_previous_attempt_on_a_follower_request() {
        let mut old_leader = ScannerNodeSample {
            last_attempt: Some(partial(8, 39)),
            ..Default::default()
        };
        old_leader.objects_scanned = 999;
        let status = with_fence(2, &[node("receiving-node", old_leader), node("scan-leader", leader(40))]);
        assert_eq!(status.state, State::Scanning);
        assert_eq!((status.nodes_responded, status.nodes_total), (2, 2));
        let current = status.current.expect("leader is known");
        assert_eq!(
            (current.leader.as_str(), current.cycle, current.objects_scanned),
            ("scan-leader", 40, 301_363)
        );
        let attempt = status.last_attempt.expect("completed partial");
        assert_eq!(
            (attempt.cycle, attempt.result.as_str(), attempt.partial_reason.as_deref()),
            (39, "partial", Some("runtime"))
        );
        assert!(status.last_success_at.is_none());
    }

    #[test]
    fn cluster_scanner_missing_peers_allow_positive_activity_but_cannot_establish_idle() {
        let active = with_fence(4, &[node("leader", leader(0))]);
        assert_eq!(active.state, State::Scanning);
        assert_eq!(active.current.expect("first cycle").cycle, 0);
        assert_eq!(with_fence(4, &[node("follower", Default::default())]).state, State::Unknown);
        assert_eq!(with_fence(1, &[node("local", Default::default())]).state, State::Unknown);
        assert_eq!(with_fence(0, &[]).state, State::Unknown);
    }

    #[test]
    fn cluster_scanner_keeps_fenced_leader_attempt_when_a_follower_probe_times_out() {
        let previous = ScannerAttemptSample {
            result: "success".into(),
            partial_reason: None,
            ..partial(9, 39)
        };
        let scan_leader = ScannerNodeSample {
            last_attempt: Some(previous),
            ..leader(40)
        };
        let samples = [node("scan-leader", scan_leader)];
        let summary = summarize(2, &samples, durable(9, 40));
        assert_eq!(summary.state, State::Scanning);
        assert_eq!((summary.nodes_responded, summary.nodes_total), (1, 2));
        let attempt = summary
            .last_attempt
            .expect("the fenced leader's verified previous attempt survives a missing follower");
        assert_eq!((attempt.epoch, attempt.cycle, attempt.result.as_str()), (9, 39, "success"));
        // The leader's own attempt is required; an unrelated follower attempt is not substituted.
        let leader_without_attempt = summarize(2, &[node("scan-leader", leader(40))], durable(9, 40));
        assert!(leader_without_attempt.last_attempt.is_none());
    }

    #[test]
    fn cluster_scanner_fallback_ignores_tied_attempts() {
        let tied = |total| {
            summarize(
                total,
                &[
                    node(
                        "scan-leader",
                        ScannerNodeSample {
                            last_attempt: Some(partial(9, 39)),
                            ..leader(40)
                        },
                    ),
                    node(
                        "peer",
                        ScannerNodeSample {
                            last_attempt: Some(partial(9, 39)),
                            ..Default::default()
                        },
                    ),
                ],
                durable(9, 40),
            )
        };
        let covered = tied(2);
        assert_eq!(covered.state, State::Scanning);
        assert!(covered.last_attempt.is_none());
        let incomplete = tied(3);
        assert_eq!(incomplete.state, State::Scanning);
        assert!(incomplete.last_attempt.is_none());
    }

    #[test]
    fn cluster_scanner_fallback_requires_the_fenced_epoch() {
        let previous_epoch = ScannerNodeSample {
            epoch: Some(10),
            last_attempt: Some(partial(9, 39)),
            ..leader(40)
        };
        let stale = summarize(2, &[node("scan-leader", previous_epoch)], durable(10, 40));
        assert_eq!(stale.state, State::Scanning);
        assert!(stale.last_attempt.is_none());
        let stale_with_peer = summarize(
            3,
            &[
                node(
                    "scan-leader",
                    ScannerNodeSample {
                        epoch: Some(10),
                        last_attempt: Some(partial(9, 39)),
                        ..leader(40)
                    },
                ),
                node(
                    "peer",
                    ScannerNodeSample {
                        last_attempt: Some(partial(10, 39)),
                        ..Default::default()
                    },
                ),
            ],
            durable(10, 40),
        );
        assert_eq!(stale_with_peer.state, State::Scanning);
        assert!(stale_with_peer.last_attempt.is_none());
    }

    #[test]
    fn cluster_scanner_fallback_does_not_override_a_newer_same_epoch_peer_attempt() {
        let scan_leader = ScannerNodeSample {
            epoch: Some(10),
            last_attempt: Some(partial(10, 39)),
            ..leader(41)
        };
        let peer = ScannerNodeSample {
            last_attempt: Some(partial(10, 40)),
            ..Default::default()
        };
        let summary = summarize(3, &[node("scan-leader", scan_leader), node("peer", peer)], durable(10, 41));
        assert_eq!(summary.state, State::Scanning);
        assert!(summary.last_attempt.is_none());
    }

    #[test]
    fn cluster_scanner_withholds_conflicting_or_unidentified_coordinators() {
        let ambiguous = with_fence(2, &[node("former", leader(39)), node("new", leader(40))]);
        assert_eq!(ambiguous.state, State::Unknown);
        assert!(ambiguous.current.is_none());
        let unverified = ScannerNodeSample {
            epoch: None,
            ..leader(40)
        };
        assert_eq!(with_fence(1, &[node("unknown", unverified)]).state, State::Unknown);
        let later = ScannerNodeSample {
            last_attempt: Some(partial(10, 41)),
            ..Default::default()
        };
        assert_eq!(with_fence(2, &[node("stale", leader(40)), node("new", later)]).state, State::Unknown);
    }

    #[test]
    fn cluster_scanner_selects_latest_attempt_by_generation_without_fabricating_success() {
        let a = ScannerNodeSample {
            last_attempt: Some(partial(9, 500)),
            ..Default::default()
        };
        let b = ScannerNodeSample {
            last_attempt: Some(partial(10, 2)),
            ..Default::default()
        };
        let members = [node("new", b), node("old", a)];
        assert!(summarize(2, &members, durable(9, 501)).last_attempt.is_none());
        let status = summarize(2, &members, durable(10, 3));
        assert_eq!(status.last_attempt.expect("latest epoch").cycle, 2);
        let json = serde_json::to_value(status.state).expect("state");
        assert_eq!(json, "unknown");
        let json = serde_json::to_value(with_fence(2, &[node("one", Default::default())])).expect("frame");
        assert!(
            json.get("last_success_at").is_none()
                && json.get("last_attempt").is_none()
                && json.get("current").is_none()
                && json.get("leader").is_none()
                && json.get("checkpoint").is_none()
        );
    }

    #[test]
    fn cluster_scanner_unions_environment_managed_config_from_responded_nodes() {
        let leader_sample = ScannerNodeSample {
            env_managed_config: Some(vec!["speed".into(), "delay".into()]),
            ..leader(40)
        };
        let follower = ScannerNodeSample {
            env_managed_config: Some(vec!["walkers_per_disk".into(), "speed".into()]),
            ..Default::default()
        };
        let status = with_fence(2, &[node("leader", leader_sample), node("follower", follower)]);
        assert_eq!(status.env_managed_config, ["delay", "speed", "walkers_per_disk"]);
        assert!(status.config_coverage_complete);
        assert!(!summarize(0, &[], None).config_coverage_complete);
        assert!(!summarize(1, &[("old".into(), ScannerNodeSample::default())], None).config_coverage_complete);
        let ready = ScannerNodeSample {
            env_managed_config: Some(Vec::new()),
            ..Default::default()
        };
        assert!(!summarize(2, &[("a".into(), ready.clone())], None).config_coverage_complete);
        assert!(summarize(1, &[("a".into(), ready)], None).config_coverage_complete);
        let json = serde_json::to_value(&status).expect("summary json");
        assert!(json.get("env_managed_config").is_none());
    }

    #[test]
    fn cluster_scanner_reports_cluster_enablement_from_node_samples() {
        let enabled_leader = ScannerNodeSample {
            scanner_enabled: Some(true),
            ..leader(40)
        };
        let disabled_peer = ScannerNodeSample {
            scanner_enabled: Some(false),
            ..Default::default()
        };
        let scanning = with_fence(2, &[node("leader", enabled_leader), node("disabled-peer", disabled_peer.clone())]);
        assert_eq!(scanning.state, State::Scanning);
        assert_eq!(scanning.scanner_enabled, Some(true));

        let all_disabled = with_fence(
            2,
            &[
                node(
                    "first",
                    ScannerNodeSample {
                        scanner_enabled: Some(false),
                        ..Default::default()
                    },
                ),
                node("second", disabled_peer),
            ],
        );
        assert_eq!(all_disabled.state, State::Unknown);
        assert_eq!(all_disabled.scanner_enabled, Some(false));

        let partial = with_fence(
            3,
            &[node(
                "first",
                ScannerNodeSample {
                    scanner_enabled: Some(false),
                    ..Default::default()
                },
            )],
        );
        assert_eq!(partial.scanner_enabled, None);
    }

    #[test]
    fn cluster_scanner_reports_the_verified_idle_leader_and_checkpoint() {
        let checkpoint = ScannerCheckpointSample {
            persisted_sets: 2,
            cleared: 1,
            ..Default::default()
        };
        let idle = ScannerNodeSample {
            leader: true,
            epoch: Some(9),
            checkpoint: Some(checkpoint.clone()),
            ..Default::default()
        };
        let status = summarize(1, &[node("owner", idle)], durable(9, 41));
        assert_eq!(status.state, State::Idle);
        assert_eq!(status.leader.as_deref(), Some("owner"));
        assert_eq!(status.checkpoint, Some(checkpoint));
    }

    #[test]
    fn cluster_scanner_reports_checkpoint_only_from_a_verified_leader() {
        let checkpoint = ScannerCheckpointSample {
            resume_after: "bucket/prefix".into(),
            reason: "objects".into(),
            last_event: "used".into(),
            persisted_sets: 2,
            used: 3,
            ignored: 1,
            stale: 0,
            cleared: 0,
            save_failures: 1,
        };
        let mut active = leader(40);
        active.checkpoint = Some(checkpoint.clone());
        let status = with_fence(1, &[node("leader", active.clone())]);
        assert_eq!(status.state, State::Scanning);
        assert_eq!(status.checkpoint, Some(checkpoint.clone()));

        let ambiguous = with_fence(2, &[node("former", active.clone()), node("new", leader(40))]);
        assert_eq!(ambiguous.state, State::Unknown);
        assert!(ambiguous.checkpoint.is_none());

        let unverified = ScannerNodeSample { epoch: None, ..active };
        assert_eq!(with_fence(1, &[node("unknown", unverified)]).state, State::Unknown);
        assert!(
            with_fence(
                1,
                &[node(
                    "unknown",
                    ScannerNodeSample {
                        epoch: None,
                        ..leader(40)
                    }
                )]
            )
            .checkpoint
            .is_none()
        );

        let follower = ScannerNodeSample {
            checkpoint: Some(checkpoint),
            ..Default::default()
        };
        let leader_without_checkpoint = with_fence(2, &[node("leader", leader(40)), node("follower", follower)]);
        assert_eq!(leader_without_checkpoint.state, State::Scanning);
        assert!(leader_without_checkpoint.checkpoint.is_none());
    }
}
