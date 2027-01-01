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

//! Opt-in reporting of a single cluster-wide logical byte count for paid support.
//! No measurement is queued for later delivery or taken from the inventory cache.

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::HeartbeatConfig;
use crate::telemetry::{TelemetryDelivery, TelemetryError, TelemetryTransport};

pub const ENV_CAPACITY_REPORTING: &str = "RUSTFS_CONNECT_CAPACITY_REPORTING";
const CADENCE: Duration = Duration::from_secs(900);
const MAX_AGE: Duration = Duration::from_secs(24 * 3600);
pub const MAX_CLOCK_SKEW: Duration = Duration::from_secs(60);

/// The persisted scanner timestamp must travel with the total, even on retries.
pub struct UsageSnapshot {
    pub measured_at: SystemTime,
    pub used_bytes: u64,
    pub node_count: u32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Request {
    protocol_version: &'static str,
    request_id: String,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct Challenge {
    protocol_version: String,
    request_id: String,
    period_id: String,
    sequence: u32,
    challenge: String,
}

impl Challenge {
    fn parse(bytes: &[u8], request: &Request) -> Option<Self> {
        if bytes.len() > 1024 {
            return None;
        }
        let reply: Self = serde_json::from_slice(bytes).ok()?;
        let canonical_hex = |s: &str, len| s.len() == len && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase());
        (reply.protocol_version == request.protocol_version
            && reply.request_id == request.request_id
            && reply.sequence > 0
            && canonical_hex(&reply.period_id, 32)
            && canonical_hex(&reply.challenge, 64))
        .then_some(reply)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Report {
    #[serde(flatten)]
    challenge: Challenge,
    deployment_id: String,
    measured_at: u64,
    used_bytes: String,
    node_count: u32,
}

impl UsageSnapshot {
    fn ready_in(&self, now: SystemTime) -> Option<Duration> {
        if self.node_count == 0 || self.measured_at < UNIX_EPOCH {
            return None;
        }
        match now.duration_since(self.measured_at) {
            Ok(age) => (age <= MAX_AGE).then_some(Duration::ZERO),
            Err(skew) => (skew.duration() <= MAX_CLOCK_SKEW).then_some(skew.duration()),
        }
    }

    fn report(self, deployment: Uuid, challenge: Challenge, now: SystemTime) -> Option<Report> {
        if !self.ready_in(now)?.is_zero() {
            return None;
        }
        Some(Report {
            challenge,
            deployment_id: deployment.to_string(),
            measured_at: self.measured_at.duration_since(UNIX_EPOCH).ok()?.as_secs(),
            used_bytes: self.used_bytes.to_string(),
            node_count: self.node_count,
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
enum DeliveryFailure {
    Deferred,
    AuthenticationStopped,
}

fn accepted(delivery: Result<TelemetryDelivery, TelemetryError>) -> Result<Vec<u8>, DeliveryFailure> {
    match delivery {
        Ok(TelemetryDelivery::Accepted { body, .. }) => Ok(body),
        Ok(TelemetryDelivery::AuthenticationStopped { .. }) => Err(DeliveryFailure::AuthenticationStopped),
        _ => Err(DeliveryFailure::Deferred),
    }
}

async fn send<F, Fut>(transport: &TelemetryTransport, deployment: Uuid, sample: &F) -> Result<(), DeliveryFailure>
where
    F: Fn() -> Fut,
    Fut: Future<Output = Option<UsageSnapshot>>,
{
    let snapshot = sample().await.ok_or(DeliveryFailure::Deferred)?;
    let delay = snapshot.ready_in(SystemTime::now()).ok_or(DeliveryFailure::Deferred)?;
    if !delay.is_zero() {
        // Wait for a follower's clock to catch up before acquiring a short-lived challenge.
        // Connect rejects future timestamps. Never rewrite the scanner's measurement time.
        tokio::time::sleep(delay).await;
    }
    let request = Request {
        protocol_version: "v1",
        request_id: Uuid::new_v4().to_string(),
    };
    let body = accepted(transport.post_once("supportUsage:challenge", &request).await)?;
    let challenge = Challenge::parse(&body, &request).ok_or(DeliveryFailure::Deferred)?;
    let report = snapshot
        .report(deployment, challenge, SystemTime::now())
        .ok_or(DeliveryFailure::Deferred)?;
    accepted(transport.post_once("supportUsage:report", &report).await)?;
    Ok(())
}

// Nodes in a deployment read the same scan together, even after a rolling restart.
// Spread different deployments across the interval instead of a fleet-wide quarter-hour burst.
fn next_interval(deployment: Uuid, now: SystemTime) -> Duration {
    let seconds = now.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();
    let phase = (deployment.as_u128() % u128::from(CADENCE.as_secs())) as u64;
    let delay = Duration::from_secs((phase + CADENCE.as_secs() - seconds % CADENCE.as_secs()) % CADENCE.as_secs());
    if delay < Duration::from_secs(60) {
        delay + CADENCE
    } else {
        delay
    }
}

fn valid_deployment(id: Uuid) -> bool {
    matches!(id.get_version_num(), 4 | 7) && id.get_variant() == uuid::Variant::RFC4122
}

pub(crate) async fn run<F, Fut>(config: HeartbeatConfig, deployment: Uuid, sample: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = Option<UsageSnapshot>>,
{
    if !valid_deployment(deployment) {
        return;
    }
    let Ok(transport) = TelemetryTransport::new(config) else {
        return;
    };
    loop {
        // Phase the first read as well as retries. A retry always takes a new sample.
        tokio::time::sleep(next_interval(deployment, SystemTime::now())).await;
        let result = tokio::time::timeout(MAX_CLOCK_SKEW + Duration::from_secs(60), send(&transport, deployment, &sample)).await;
        if matches!(result, Ok(Err(DeliveryFailure::AuthenticationStopped))) {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;

    fn request() -> Request {
        Request {
            protocol_version: "v1",
            request_id: Uuid::new_v4().to_string(),
        }
    }

    fn challenge(request: &Request) -> Challenge {
        Challenge {
            protocol_version: "v1".into(),
            request_id: request.request_id.clone(),
            period_id: "a".repeat(32),
            challenge: "1".repeat(64),
            sequence: 1,
        }
    }

    fn sample(measured_at: SystemTime) -> UsageSnapshot {
        UsageSnapshot {
            used_bytes: u64::MAX,
            node_count: 3,
            measured_at,
        }
    }

    #[test]
    fn nodes_share_a_deployment_schedule_after_a_rolling_restart() {
        let id = Uuid::from_u128(750);
        let first = UNIX_EPOCH + Duration::from_secs(100);
        let later = first + Duration::from_secs(300);
        assert_eq!(first + next_interval(id, first), later + next_interval(id, later));
    }

    #[test]
    fn report_preserves_scan_time_exact_bytes_and_only_the_agreed_fields() {
        let request = request();
        let reply = challenge(&request);
        let mut response = json!(reply);
        // A newer v1 server can add fields. Never echo them back as measurements.
        response["expiresAt"] = json!(2_000_100);
        response["usedBytes"] = json!("0");
        let wire = serde_json::to_vec(&response).unwrap();
        let now = UNIX_EPOCH + Duration::from_secs(2_000_000);
        let snapshot = sample(now - Duration::from_secs(42));
        let deployment_id = Uuid::new_v4();
        let report = snapshot
            .report(deployment_id, Challenge::parse(&wire, &request).unwrap(), now)
            .unwrap();
        assert_eq!(
            json!(report),
            json!({
                "protocolVersion":"v1", "requestId":request.request_id, "sequence":1,
                "challenge":reply.challenge, "periodId":reply.period_id, "deploymentId":deployment_id.to_string(),
                "measuredAt":1_999_958, "usedBytes":"18446744073709551615", "nodeCount":3
            })
        );
    }

    #[test]
    fn suppress_stale_future_or_unidentified_cluster_measurements() {
        let now = SystemTime::now();
        let id = Uuid::new_v4();
        for at in [now + Duration::from_secs(1), now - MAX_AGE - Duration::from_secs(1)] {
            assert!(sample(at).report(id, challenge(&request()), now).is_none());
        }
        assert!(valid_deployment(id));
        assert!(!valid_deployment(Uuid::nil()));
        assert!(!valid_deployment(Uuid::from_u128(4 << 76)));
        let mut none = sample(now);
        none.node_count = 0;
        assert!(none.ready_in(now).is_none());
        assert!(none.report(id, challenge(&request()), now).is_none());
    }

    #[test]
    fn a_slow_follower_waits_only_for_bounded_clock_skew_and_preserves_scan_time() {
        let now = UNIX_EPOCH + Duration::from_secs(2_000_000);
        assert_eq!(sample(now - MAX_AGE).ready_in(now), Some(Duration::ZERO));
        assert_eq!(sample(now - MAX_AGE - Duration::from_millis(1)).ready_in(now), None);
        assert_eq!(sample(now + MAX_CLOCK_SKEW + Duration::from_millis(1)).ready_in(now), None);
        for skew in [Duration::from_millis(1), MAX_CLOCK_SKEW] {
            let at = now + skew;
            let snapshot = sample(at);
            assert_eq!(snapshot.ready_in(now), Some(skew));
            let sent = snapshot
                .report(Uuid::new_v4(), challenge(&request()), at)
                .expect("clock caught up");
            assert_eq!(sent.measured_at, at.duration_since(UNIX_EPOCH).expect("valid scan time").as_secs());
        }
    }

    #[test]
    fn only_accepted_responses_advance_delivery_and_revocation_stops_it() {
        for status in [401, 403] {
            assert_eq!(
                accepted(Ok(TelemetryDelivery::AuthenticationStopped { status, reason: None })),
                Err(DeliveryFailure::AuthenticationStopped)
            );
        }
        assert_eq!(
            accepted(Ok(TelemetryDelivery::Retry { retry_after: None })),
            Err(DeliveryFailure::Deferred)
        );
        assert_eq!(
            accepted(Ok(TelemetryDelivery::Rejected {
                status: 409,
                reason: None
            })),
            Err(DeliveryFailure::Deferred)
        );
        assert_eq!(accepted(Err(TelemetryError::Endpoint)), Err(DeliveryFailure::Deferred));
        assert_eq!(
            accepted(Ok(TelemetryDelivery::Accepted {
                cluster_name: String::new(),
                body: vec![1]
            })),
            Ok(vec![1])
        );
    }

    proptest! {
        #[test]
        fn challenge_accepts_only_canonical_scoped_values(
            nonce in prop_oneof!["[0-9a-f]{64}", "[0-9a-gA-F]{60,68}"],
            seq in prop_oneof![Just(0u32), any::<u32>()],
        ) {
            let request = request();
            let mut reply = challenge(&request);
            reply.challenge = nonce.clone();
            reply.sequence = seq;
            let wire = serde_json::to_vec(&reply).unwrap();
            let expected = nonce.len() == 64 && nonce.bytes().all(|b| matches!(b, b'0'..=b'9'|b'a'..=b'f')) && seq != 0;
            prop_assert_eq!(Challenge::parse(&wire, &request).is_some(), expected);
        }

        #[test]
        fn rejects_mismatched_replayed_or_malformed_challenges(bytes in proptest::collection::vec(any::<u8>(),0..1100)) {
            let original = request();
            let valid = serde_json::to_vec(&challenge(&original)).unwrap();
            prop_assert!(Challenge::parse(&valid, &request()).is_none());
            let mut malformed = valid;
            malformed.push(0);
            malformed.extend(bytes);
            prop_assert!(Challenge::parse(&malformed, &original).is_none());
        }
    }
}
