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

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::admin::runtime_sources::ServerContextSlot;
use crate::admin::storage_api::access::ReqInfo;
use crate::admin::storage_api::contract::bucket::BucketOperations as _;
use crate::admin::storage_api::runtime::PeerLiveEventsFilter;
use http::Method;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

#[test]
fn validate_listen_notification_query_accepts_valid_values() {
    let uri: Uri = "/demo-bucket?events=s3:ObjectCreated:*&prefix=logs/&suffix=.json&ping=3"
        .parse()
        .expect("uri should parse");

    assert!(validate_listen_notification_query(&uri).is_ok());
}

#[test]
fn validate_listen_notification_query_rejects_invalid_event_or_duplicate_filters() {
    let invalid_event: Uri = "/demo-bucket?events=invalid-event".parse().expect("uri should parse");
    let duplicate_prefix: Uri = "/demo-bucket?events=s3:ObjectCreated:*&prefix=a&prefix=b"
        .parse()
        .expect("uri should parse");
    let invalid_ping: Uri = "/demo-bucket?events=s3:ObjectCreated:*&ping=0"
        .parse()
        .expect("uri should parse");

    assert_eq!(
        validate_listen_notification_query(&invalid_event)
            .expect_err("invalid event should fail")
            .code(),
        &S3ErrorCode::InvalidArgument
    );
    assert_eq!(
        validate_listen_notification_query(&duplicate_prefix)
            .expect_err("duplicate prefix should fail")
            .code(),
        &S3ErrorCode::InvalidArgument
    );
    assert_eq!(
        validate_listen_notification_query(&invalid_ping)
            .expect_err("invalid ping should fail")
            .code(),
        &S3ErrorCode::InvalidArgument
    );
}

#[test]
fn listen_notification_keepalive_plan_defaults_to_space_keepalive() {
    let uri: Uri = "/demo-bucket?events=s3:ObjectCreated:Put".parse().expect("uri should parse");
    let (interval, payload) = listen_notification_keepalive_plan(&uri).expect("default keepalive plan should succeed");
    assert_eq!(interval, Duration::from_millis(500));
    assert_eq!(payload, Bytes::from_static(b" "));
}

#[test]
fn listen_notification_keepalive_plan_uses_empty_record_payload_when_ping_is_present() {
    let uri: Uri = "/demo-bucket?events=s3:ObjectCreated:Put&ping=3"
        .parse()
        .expect("uri should parse");
    let (interval, payload) = listen_notification_keepalive_plan(&uri).expect("positive ping keepalive plan should succeed");
    assert_eq!(interval, Duration::from_secs(3));
    assert_eq!(payload, Bytes::from_static(b"{\"Records\":[]}\n"));
}

#[test]
fn listen_notification_keepalive_plan_never_returns_zero_duration_for_ping_zero() {
    let uri: Uri = "/demo-bucket?events=s3:ObjectCreated:Put&ping=0"
        .parse()
        .expect("uri should parse");
    let err =
        listen_notification_keepalive_plan(&uri).expect_err("ping=0 must return 400 InvalidArgument instead of zero duration");
    assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
    assert_eq!(err.status_code(), Some(StatusCode::BAD_REQUEST));
}

#[test]
fn parse_listen_notification_filter_expands_event_mask_and_filters() {
    let uri: Uri = "/demo-bucket?events=s3:ObjectCreated:*&events=s3:ObjectRemoved:Delete&prefix=logs/&suffix=.json"
        .parse()
        .expect("uri should parse");

    let filter = parse_listen_notification_filter(&uri, Some("demo-bucket")).expect("filter should parse");

    assert_eq!(filter.bucket.as_deref(), Some("demo-bucket"));
    assert_eq!(filter.prefix.as_deref(), Some("logs/"));
    assert_eq!(filter.suffix.as_deref(), Some(".json"));
    assert_ne!(filter.event_mask & EventName::ObjectCreatedPut.mask(), 0);
    assert_ne!(filter.event_mask & EventName::ObjectRemovedDelete.mask(), 0);
    assert_eq!(filter.event_mask & EventName::ObjectAccessedGet.mask(), 0);
}

#[test]
fn event_matches_listen_notification_respects_bucket_event_and_object_filters() {
    let filter = ListenNotificationFilter {
        bucket: Some("demo-bucket".to_string()),
        event_mask: rustfs_s3_ops::put_object_created_event_mask(),
        prefix: Some("logs/".to_string()),
        suffix: Some(".json".to_string()),
    };

    let matched = NotificationEvent::new_test_event("demo-bucket", "logs/app.json", EventName::ObjectCreatedPut);
    assert!(event_matches_listen_notification(&matched, &filter));

    let wrong_bucket = NotificationEvent::new_test_event("other-bucket", "logs/app.json", EventName::ObjectCreatedPut);
    assert!(!event_matches_listen_notification(&wrong_bucket, &filter));

    let wrong_event = NotificationEvent::new_test_event("demo-bucket", "logs/app.json", EventName::ObjectRemovedDelete);
    assert!(!event_matches_listen_notification(&wrong_event, &filter));

    let wrong_prefix = NotificationEvent::new_test_event("demo-bucket", "archive/app.json", EventName::ObjectCreatedPut);
    assert!(!event_matches_listen_notification(&wrong_prefix, &filter));

    let wrong_suffix = NotificationEvent::new_test_event("demo-bucket", "logs/app.txt", EventName::ObjectCreatedPut);
    assert!(!event_matches_listen_notification(&wrong_suffix, &filter));
}

#[test]
fn listen_notification_filter_matches_peer_live_event_filter() {
    let filters = [
        ListenNotificationFilter {
            bucket: Some("demo-bucket".to_string()),
            event_mask: EventName::ObjectCreatedPut.mask(),
            prefix: Some("logs/".to_string()),
            suffix: Some(".json".to_string()),
        },
        ListenNotificationFilter {
            bucket: None,
            event_mask: 0,
            prefix: None,
            suffix: None,
        },
        ListenNotificationFilter {
            bucket: Some("demo-bucket".to_string()),
            event_mask: EventName::ObjectRemovedDelete.mask(),
            prefix: Some("logs/".to_string()),
            suffix: None,
        },
    ];
    let events = [
        NotificationEvent::new_test_event("demo-bucket", "logs/app.json", EventName::ObjectCreatedPut),
        NotificationEvent::new_test_event("demo-bucket", "logs%2Fapp.json", EventName::ObjectCreatedPut),
        NotificationEvent::new_test_event("demo-bucket", "archive/app.json", EventName::ObjectCreatedPut),
        NotificationEvent::new_test_event("other-bucket", "logs/app.json", EventName::ObjectRemovedDelete),
        NotificationEvent::new_test_event("demo-bucket", "logs/app.txt", EventName::ObjectAccessedGet),
    ];
    for filter in filters {
        let peer = rustfs_notify::LiveEventFilter {
            bucket: filter.bucket.clone(),
            prefix: filter.prefix.clone(),
            suffix: filter.suffix.clone(),
            event_mask: filter.event_mask,
        };
        for event in &events {
            assert_eq!(
                event_matches_listen_notification(event, &filter),
                peer.matches(event),
                "filter={filter:?}, key={}",
                event.s3.object.key
            );
        }
    }
}

#[test]
fn listener_principal_uses_durable_parent_for_derived_credentials() {
    let temp = rustfs_credentials::Credentials {
        access_key: "temp-session-key".to_string(),
        session_token: "temp-session-token".to_string(),
        parent_user: "alice".to_string(),
        ..Default::default()
    };
    assert_eq!(listener_principal(&temp), "alice");

    let service = rustfs_credentials::Credentials {
        access_key: "service-account-key".to_string(),
        parent_user: "bob".to_string(),
        claims: Some(std::collections::HashMap::from([(
            rustfs_credentials::IAM_POLICY_CLAIM_NAME_SA.to_string(),
            serde_json::json!("embedded"),
        )])),
        ..Default::default()
    };
    assert_eq!(listener_principal(&service), "bob");

    let regular = rustfs_credentials::Credentials {
        access_key: "carol".to_string(),
        ..Default::default()
    };
    assert_eq!(listener_principal(&regular), "carol");
}

#[test]
fn event_matches_listen_notification_decodes_object_key_before_filtering() {
    let filter = ListenNotificationFilter {
        bucket: Some("demo-bucket".to_string()),
        event_mask: EventName::ObjectCreatedPut.mask(),
        prefix: Some("logs/".to_string()),
        suffix: Some(".json".to_string()),
    };

    let encoded = NotificationEvent::new_test_event("demo-bucket", "logs%2Fapp.json", EventName::ObjectCreatedPut);
    assert!(event_matches_listen_notification(&encoded, &filter));
}

#[test]
fn listen_notification_distinguishes_spaces_from_literal_pluses() {
    let keys = [
        "Quarter+2%2Ffile+1.csv",
        "Quarter+2%2Ffile%2B1.csv",
        "Quarter%2B2%2Ffile+1.csv",
        "Quarter%2B2%2Ffile%2B1.csv",
        "Quarter%25202%2Ffile%25201.csv",
    ];
    for (query, expected) in [
        ("prefix=Quarter%20", vec![keys[0], keys[1]]),
        ("prefix=Quarter%2B", vec![keys[2], keys[3]]),
        ("suffix=%201.csv", vec![keys[0], keys[2]]),
        ("suffix=%2B1.csv", vec![keys[1], keys[3]]),
        ("prefix=Quarter%2520", vec![keys[4]]),
    ] {
        let uri: Uri = format!("/demo-bucket?events=s3:ObjectCreated:Put&{query}")
            .parse()
            .expect("valid URI");
        let filter = parse_listen_notification_filter(&uri, Some("demo-bucket")).expect("valid filter");
        let matched: Vec<_> = keys
            .into_iter()
            .filter(|key| {
                let event = NotificationEvent::new_test_event("demo-bucket", key, EventName::ObjectCreatedPut);
                event_matches_listen_notification(&event, &filter)
            })
            .collect();
        assert_eq!(matched, expected, "{query}");
    }
}

#[test]
fn serialize_listen_notification_gap_marks_gap_and_skipped_count() {
    let payload = serialize_listen_notification_gap(Some(7));
    let value: serde_json::Value = serde_json::from_slice(&payload).expect("gap document JSON");
    assert_eq!(value["gap"], true);
    assert_eq!(value["skipped"], 7);
    assert_eq!(value["Records"], serde_json::json!([]));

    let reset: serde_json::Value = serde_json::from_slice(&serialize_listen_notification_gap(None)).expect("reset gap JSON");
    assert_eq!(reset["gap"], true);
    assert!(reset.get("skipped").is_none());
}

const TEST_INCARNATION_A: &str = "incarnation-a";
const TEST_INCARNATION_B: &str = "incarnation-b";

fn test_listen_filter() -> ListenNotificationFilter {
    ListenNotificationFilter {
        bucket: None,
        event_mask: 0,
        prefix: None,
        suffix: None,
    }
}

fn encoded_events(keys: &[&str]) -> Vec<u8> {
    let events: Vec<NotificationEvent> = keys
        .iter()
        .map(|key| NotificationEvent::new_test_event("demo-bucket", key, EventName::ObjectCreatedPut))
        .collect();
    serde_json::to_vec(&events).expect("test events should serialize")
}

fn remote_batch(
    events: Vec<u8>,
    next_sequence: u64,
    truncated: bool,
    gap: bool,
    incarnation_id: &str,
    supports_reset_replay: bool,
) -> RemoteLiveEventBatch {
    RemoteLiveEventBatch {
        events,
        next_sequence,
        truncated,
        gap,
        incarnation_id: incarnation_id.to_string(),
        supports_reset_replay,
    }
}

fn head_batch(next_sequence: u64, incarnation_id: &str) -> RemoteLiveEventBatch {
    remote_batch(Vec::new(), next_sequence, false, false, incarnation_id, true)
}

fn legacy_batch(events: Vec<u8>, next_sequence: u64, truncated: bool) -> RemoteLiveEventBatch {
    remote_batch(events, next_sequence, truncated, false, "", false)
}

type ScriptedRequestLog = Arc<Mutex<Vec<PeerLiveEventsQuery>>>;
type ScriptedResponses = Arc<Mutex<VecDeque<Result<RemoteLiveEventBatch, String>>>>;

struct ScriptedPeer {
    label: &'static str,
    requests: ScriptedRequestLog,
    responses: ScriptedResponses,
}

impl ScriptedPeer {
    fn new(label: &'static str, responses: Vec<RemoteLiveEventBatch>) -> Self {
        Self {
            label,
            requests: Arc::new(Mutex::new(Vec::new())),
            responses: Arc::new(Mutex::new(responses.into_iter().map(Ok).collect())),
        }
    }

    fn request_log(&self) -> ScriptedRequestLog {
        Arc::clone(&self.requests)
    }
}

impl RemoteLiveEventSource for ScriptedPeer {
    fn peer_label(&self) -> String {
        self.label.to_string()
    }

    fn fetch_live_events<'a>(&'a self, query: PeerLiveEventsQuery) -> BoxFuture<'a, Result<RemoteLiveEventBatch, String>> {
        self.requests.lock().expect("scripted peer requests lock").push(query);
        let response = self
            .responses
            .lock()
            .expect("scripted peer responses lock")
            .pop_front()
            .unwrap_or_else(|| Err("scripted peer ran out of responses".to_string()));
        Box::pin(async move { response })
    }
}

#[derive(Default)]
struct RecordingListenSink {
    sent: Vec<Bytes>,
}

impl ListenNotificationSink for RecordingListenSink {
    fn sink_allowed(&mut self) -> BoxFuture<'_, bool> {
        Box::pin(async { true })
    }

    fn sink_send<'a>(&'a mut self, _tx: &'a mpsc::Sender<Result<Bytes, StdError>>, bytes: Bytes) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            self.sent.push(bytes);
            true
        })
    }
}

fn sent_payloads(sent: &[Bytes]) -> Vec<serde_json::Value> {
    sent.iter()
        .map(|payload| serde_json::from_slice(payload).expect("sent listen payload should be JSON"))
        .collect()
}

fn gap_payload_count(payloads: &[serde_json::Value]) -> usize {
    payloads
        .iter()
        .filter(|payload| payload.get("gap") == Some(&serde_json::Value::Bool(true)))
        .count()
}

fn delivered_event_keys(payloads: &[serde_json::Value]) -> Vec<String> {
    payloads
        .iter()
        .filter_map(|payload| {
            let record = payload.get("Records")?.as_array()?.first()?;
            Some(record.pointer("/s3/object/key")?.as_str()?.to_string())
        })
        .collect()
}

#[tokio::test]
async fn fresh_stream_primes_new_peer_at_head_without_pre_subscription_replay_or_gap() {
    let peer = ScriptedPeer::new(
        "peer-a",
        vec![
            head_batch(5000, TEST_INCARNATION_A),
            remote_batch(Vec::new(), 5000, false, false, TEST_INCARNATION_A, true),
        ],
    );
    let requests = peer.request_log();
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = ListenNotificationFilter {
        bucket: Some("demo-bucket".to_owned()),
        event_mask: EventName::ObjectCreatedPut.mask(),
        prefix: Some("logs/".to_owned()),
        suffix: Some(".json".to_owned()),
    };
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    {
        let queries = requests.lock().expect("scripted peer requests lock");
        assert_eq!(queries.len(), 2);
        assert!(queries[0].head_only, "first request must prime the cursor at the head");
        assert_eq!(queries[0].after_sequence, 0);
        assert!(queries[0].supports_reset_replay);
        assert_eq!(queries[0].incarnation_id, "");
        assert_eq!(queries[0].filter, PeerLiveEventsFilter::default());
        assert!(!queries[1].head_only);
        assert_eq!(queries[1].after_sequence, 5000, "polling starts at the primed head");
        assert!(queries[1].supports_reset_replay);
        assert_eq!(queries[1].incarnation_id, TEST_INCARNATION_A);
        assert_eq!(queries[1].filter.bucket, "demo-bucket");
        assert_eq!(queries[1].filter.prefix, "logs/");
        assert_eq!(queries[1].filter.suffix, ".json");
        assert_eq!(
            queries[1].filter.event_mask_lo,
            u64::try_from(filter.event_mask & u128::from(u64::MAX)).unwrap_or_default()
        );
        assert_eq!(
            queries[1].filter.event_mask_hi,
            u64::try_from(filter.event_mask >> 64).unwrap_or_default()
        );
    }
    assert!(
        sink.sent.is_empty(),
        "a fresh stream must not emit a gap or retained pre-subscription events"
    );
    assert!(peers[0].state.primed);
    assert_eq!(peers[0].state.next_sequence, 5000);
    assert_eq!(peers[0].state.incarnation_id.as_deref(), Some(TEST_INCARNATION_A));
}

#[tokio::test]
async fn fresh_stream_drains_pre_change_peer_history_without_replay_or_gap() {
    let peer = ScriptedPeer::new(
        "legacy-peer",
        vec![
            legacy_batch(encoded_events(&["old-1"]), 500, true),
            legacy_batch(encoded_events(&["old-2"]), 1024, false),
            legacy_batch(Vec::new(), 1024, false),
        ],
    );
    let requests = peer.request_log();
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = test_listen_filter();
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    {
        let queries = requests.lock().expect("scripted peer requests lock");
        assert_eq!(queries.len(), 3);
        assert!(queries[0].head_only);
        assert_eq!(queries[0].after_sequence, 0);
        assert_eq!(queries[0].limit, LISTEN_NOTIFICATION_PEER_PRIME_LIMIT);
        assert!(queries[1].head_only, "legacy priming pages until the head");
        assert_eq!(queries[1].after_sequence, 500);
        assert!(!queries[2].head_only);
        assert_eq!(queries[2].after_sequence, 1024);
        assert_eq!(queries[2].incarnation_id, "");
    }
    assert!(
        sink.sent.is_empty(),
        "legacy priming must discard retained history without emitting events or a gap"
    );
    assert!(peers[0].state.primed);
    assert_eq!(peers[0].state.next_sequence, 1024);
    assert!(peers[0].state.incarnation_id.is_none());
}

#[tokio::test]
async fn remote_incarnation_change_replays_new_history_even_when_new_head_passes_old_cursor() {
    let first_page = encoded_events(&["new-1", "new-2"]);
    let second_page = encoded_events(&["new-3", "new-4", "new-5", "new-6", "new-7", "new-8", "new-9", "new-10"]);
    let peer = ScriptedPeer::new(
        "peer-a",
        vec![
            head_batch(5, TEST_INCARNATION_A),
            remote_batch(first_page, 2, true, true, TEST_INCARNATION_B, true),
            remote_batch(second_page, 10, false, false, TEST_INCARNATION_B, true),
        ],
    );
    let requests = peer.request_log();
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = test_listen_filter();
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    {
        let queries = requests.lock().expect("scripted peer requests lock");
        assert_eq!(queries.len(), 3);
        assert!(queries[0].head_only);
        assert!(!queries[1].head_only);
        assert_eq!(queries[1].after_sequence, 5);
        assert_eq!(queries[1].incarnation_id, TEST_INCARNATION_A);
        assert!(!queries[2].head_only);
        assert_eq!(queries[2].after_sequence, 2, "reset replay continues from the new head page");
        assert_eq!(queries[2].incarnation_id, TEST_INCARNATION_B);
    }
    let payloads = sent_payloads(&sink.sent);
    assert_eq!(gap_payload_count(&payloads), 1, "restart emits one gap");
    let keys = delivered_event_keys(&payloads);
    let expected = (1..=10).map(|index| format!("new-{index}")).collect::<Vec<_>>();
    assert_eq!(keys, expected, "new history events replay once even though new head 10 >= old cursor 5");
    assert_eq!(peers[0].state.next_sequence, 10);
    assert_eq!(peers[0].state.incarnation_id.as_deref(), Some(TEST_INCARNATION_B));
}

#[tokio::test]
async fn remote_incarnation_change_without_gap_replays_from_zero_instead_of_skipping_prefix() {
    let skipped_page = encoded_events(&["new-6", "new-7"]);
    let replayed = encoded_events(&["new-1", "new-2", "new-3", "new-4", "new-5", "new-6", "new-7"]);
    let peer = ScriptedPeer::new(
        "peer-a",
        vec![
            head_batch(5, TEST_INCARNATION_A),
            remote_batch(skipped_page, 7, false, false, TEST_INCARNATION_B, true),
            remote_batch(replayed, 7, false, false, TEST_INCARNATION_B, true),
        ],
    );
    let requests = peer.request_log();
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = test_listen_filter();
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    {
        let queries = requests.lock().expect("scripted peer requests lock");
        assert_eq!(queries.len(), 3);
        assert_eq!(queries[1].after_sequence, 5);
        assert_eq!(queries[1].incarnation_id, TEST_INCARNATION_A);
        assert_eq!(queries[2].after_sequence, 0, "unsafe partial page is discarded and replayed from zero");
        assert_eq!(queries[2].incarnation_id, TEST_INCARNATION_B);
    }
    let payloads = sent_payloads(&sink.sent);
    assert_eq!(gap_payload_count(&payloads), 1);
    let keys = delivered_event_keys(&payloads);
    let expected = (1..=7).map(|index| format!("new-{index}")).collect::<Vec<_>>();
    assert_eq!(keys, expected, "partial page is not delivered twice");
    assert_eq!(peers[0].state.next_sequence, 7);
    assert_eq!(peers[0].state.incarnation_id.as_deref(), Some(TEST_INCARNATION_B));
}

#[tokio::test]
async fn deferred_prime_completion_emits_exactly_one_gap() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let responses = Arc::new(Mutex::new(VecDeque::from([
        Err("initial prime failed".to_string()),
        Ok(head_batch(10, TEST_INCARNATION_A)),
        Ok(remote_batch(Vec::new(), 10, false, false, TEST_INCARNATION_A, true)),
    ])));
    let peer = ScriptedPeer {
        label: "peer-a",
        requests: Arc::clone(&requests),
        responses,
    };
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = test_listen_filter();
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    prime_remote_live_event_peers_concurrently(&mut peers).await;
    assert!(!peers[0].state.primed, "failed initial prime leaves the cursor deferred");
    assert!(peers[0].state.deferred_prime_gap_pending);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    let queries = requests.lock().expect("scripted peer requests lock");
    assert_eq!(queries.len(), 3);
    assert!(queries[0].head_only);
    assert!(queries[1].head_only, "first deferred tick retries head-only priming");
    assert!(!queries[2].head_only);
    drop(queries);
    let payloads = sent_payloads(&sink.sent);
    assert_eq!(gap_payload_count(&payloads), 1, "deferred prime reports one gap");
    assert!(peers[0].state.primed);
    assert_eq!(peers[0].state.next_sequence, 10);
    assert!(!peers[0].state.deferred_prime_gap_pending);
}

#[tokio::test]
async fn concurrent_prime_queries_all_peers_before_waiting_for_any_response() {
    struct BarrierPeer {
        label: &'static str,
        barrier: Arc<tokio::sync::Barrier>,
        incarnation: &'static str,
    }

    impl RemoteLiveEventSource for BarrierPeer {
        fn peer_label(&self) -> String {
            self.label.to_string()
        }

        fn fetch_live_events<'a>(&'a self, _query: PeerLiveEventsQuery) -> BoxFuture<'a, Result<RemoteLiveEventBatch, String>> {
            Box::pin(async move {
                self.barrier.wait().await;
                Ok(head_batch(7, self.incarnation))
            })
        }
    }

    let barrier = Arc::new(tokio::sync::Barrier::new(2));
    let mut peers = vec![
        PeerLiveEventCursor {
            client: BarrierPeer {
                label: "peer-a",
                barrier: Arc::clone(&barrier),
                incarnation: TEST_INCARNATION_A,
            },
            state: PeerLiveEventCursorState::default(),
        },
        PeerLiveEventCursor {
            client: BarrierPeer {
                label: "peer-b",
                barrier,
                incarnation: TEST_INCARNATION_B,
            },
            state: PeerLiveEventCursorState::default(),
        },
    ];

    tokio::time::timeout(Duration::from_secs(2), prime_remote_live_event_peers_concurrently(&mut peers))
        .await
        .expect("both peers must be primed concurrently");
    assert!(peers.iter().all(|peer| peer.state.primed));
    assert_eq!(peers[0].state.next_sequence, 7);
    assert_eq!(peers[1].state.next_sequence, 7);
}

#[tokio::test]
async fn peer_tick_bounds_repeated_reset_and_truncated_pages() {
    let mut responses = vec![head_batch(5, TEST_INCARNATION_A)];
    for index in 0..10 {
        let incarnation = if index % 2 == 0 {
            TEST_INCARNATION_B
        } else {
            TEST_INCARNATION_A
        };
        responses.push(remote_batch(Vec::new(), (index % 2) as u64 + 1, true, true, incarnation, true));
    }
    let peer = ScriptedPeer::new("peer-a", responses);
    let requests = peer.request_log();
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = test_listen_filter();
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    let queries = requests.lock().expect("scripted peer requests lock");
    assert_eq!(
        queries.len(),
        2 + LISTEN_NOTIFICATION_PEER_MAX_RESET_RETRIES as usize,
        "prime plus at most MAX_RESET_RETRIES+1 reset responses per tick"
    );
    drop(queries);
    let payloads = sent_payloads(&sink.sent);
    assert_eq!(
        gap_payload_count(&payloads),
        1 + LISTEN_NOTIFICATION_PEER_MAX_RESET_RETRIES as usize,
        "each reset emits one gap until the per-tick reset cap stops the peer"
    );
}

#[tokio::test]
async fn peer_tick_bounds_truncated_pages_without_reset() {
    let mut responses = vec![head_batch(0, TEST_INCARNATION_A)];
    for next_sequence in 1..=20 {
        responses.push(remote_batch(Vec::new(), next_sequence, true, false, TEST_INCARNATION_A, true));
    }
    let peer = ScriptedPeer::new("peer-a", responses);
    let requests = peer.request_log();
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = test_listen_filter();
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    let queries = requests.lock().expect("scripted peer requests lock");
    assert_eq!(
        queries.len(),
        1 + LISTEN_NOTIFICATION_PEER_MAX_PAGES_PER_TICK,
        "a truncated peer is capped at the per-tick page budget"
    );
    drop(queries);
    assert!(sink.sent.is_empty(), "a growing same-incarnation stream emits no spurious gaps");
    assert_eq!(peers[0].state.next_sequence, LISTEN_NOTIFICATION_PEER_MAX_PAGES_PER_TICK as u64);
}

#[tokio::test]
async fn pre_change_peer_responses_ignore_gap_and_keep_cursor_monotonic() {
    let peer = ScriptedPeer::new(
        "legacy-peer",
        vec![
            legacy_batch(Vec::new(), 500, false),
            remote_batch(Vec::new(), 400, false, true, "", false),
        ],
    );
    let requests = peer.request_log();
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = test_listen_filter();
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    let queries = requests.lock().expect("scripted peer requests lock");
    assert_eq!(queries.len(), 2);
    assert_eq!(queries[1].after_sequence, 500);
    assert_eq!(queries[1].incarnation_id, "");
    drop(queries);
    assert!(sink.sent.is_empty(), "legacy responses must not emit reset gaps");
    assert_eq!(peers[0].state.next_sequence, 500, "legacy cursor never moves backwards");
    assert!(peers[0].state.incarnation_id.is_none());
}

#[tokio::test]
async fn legacy_peer_upgraded_mid_stream_replays_new_history_after_one_gap() {
    let replayed = encoded_events(&["new-1", "new-2", "new-3", "new-4", "new-5", "new-6"]);
    let peer = ScriptedPeer::new(
        "peer-a",
        vec![
            legacy_batch(Vec::new(), 5, false),
            remote_batch(encoded_events(&["new-6"]), 6, false, false, TEST_INCARNATION_B, true),
            remote_batch(replayed, 6, false, false, TEST_INCARNATION_B, true),
        ],
    );
    let requests = peer.request_log();
    let mut peers = vec![PeerLiveEventCursor {
        client: peer,
        state: PeerLiveEventCursorState::default(),
    }];
    let filter = test_listen_filter();
    let mut sink = RecordingListenSink::default();
    let (tx, _rx) = mpsc::channel(16);

    assert!(fan_in_remote_live_events(&mut peers, &filter, &tx, &mut sink).await);

    {
        let queries = requests.lock().expect("scripted peer requests lock");
        assert_eq!(queries.len(), 3);
        assert_eq!(queries[1].after_sequence, 5);
        assert_eq!(queries[1].incarnation_id, "");
        assert_eq!(queries[2].after_sequence, 0);
        assert_eq!(queries[2].incarnation_id, TEST_INCARNATION_B);
    }
    let payloads = sent_payloads(&sink.sent);
    assert_eq!(gap_payload_count(&payloads), 1);
    let keys = delivered_event_keys(&payloads);
    let expected = (1..=6).map(|index| format!("new-{index}")).collect::<Vec<_>>();
    assert_eq!(keys, expected);
    assert_eq!(peers[0].state.next_sequence, 6);
    assert_eq!(peers[0].state.incarnation_id.as_deref(), Some(TEST_INCARNATION_B));
}

#[test]
fn serialize_listen_notification_event_wraps_records_payload() {
    let event = NotificationEvent::new_test_event("demo-bucket", "logs/app.json", EventName::ObjectCreatedPut);

    let payload = serialize_listen_notification_event(&event).expect("payload should serialize");
    let body = std::str::from_utf8(payload.as_ref()).expect("payload should be utf-8");

    assert!(body.contains("\"Records\":["));
    assert!(body.contains("\"name\":\"demo-bucket\""));
    assert!(body.contains("\"eventName\":\"ObjectCreatedPut\"") || body.contains("s3:ObjectCreated:Put"));
    assert!(body.ends_with('\n'));
}

#[test]
#[serial_test::serial]
fn listen_notification_streams_close_after_identity_policy_or_bucket_revocation() {
    crate::app::gating_test_env::run_large_stack_test("listen-revocation", || async {
        use crate::admin::runtime_sources::{AppContext, IamInterface};
        use crate::admin::storage_api::contract::bucket::{DeleteBucketOptions, MakeBucketOptions};
        use rustfs_iam::store::{Store as _, UserType, object::ObjectStore};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version":1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("IAM");
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let context = Arc::new(AppContext::new(store.clone(), Arc::new(ReadyIam(iam.clone())), ambient.kms()));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "listen-test-root".into(),
            secret_key: "listen-root-secret".into(),
            status: "on".into(),
            ..Default::default()
        }));
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        for (case, bucket_scoped) in [
            ("detach", false),
            ("disable", true),
            ("delete", false),
            ("rotate", true),
            ("recreate", true),
            ("expire", true),
        ] {
            let key = format!("listen-{case}");
            let bucket = format!("listen-{case}-{}", uuid::Uuid::new_v4());
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("bucket");
            iam.create_user(
                &key,
                &AddOrUpdateUserReq {
                    secret_key: "listen-user-secret".into(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("listener");
            let parent_credentials = rustfs_credentials::Credentials {
                access_key: key.clone(),
                secret_key: "listen-user-secret".into(),
                status: "on".into(),
                ..Default::default()
            };
            let policy = serde_json::json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow",
                "Action":["s3:ListenNotification","s3:ListenBucketNotification"],"Resource":"arn:aws:s3:::*"}]});
            iam.set_policy(
                &key,
                Policy::parse_config(&serde_json::to_vec(&policy).expect("policy JSON")).expect("policy"),
            )
            .await
            .expect("set policy");
            iam.policy_db_set(&key, UserType::Reg, false, &key)
                .await
                .expect("attach policy");
            let temporary = if case == "expire" {
                let claims = std::collections::HashMap::from([
                    (
                        "exp".to_string(),
                        serde_json::json!((time::OffsetDateTime::now_utc() + time::Duration::seconds(5)).unix_timestamp()),
                    ),
                    ("parent".to_string(), serde_json::json!(key)),
                ]);
                let mut cred = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, "listen-root-secret")
                    .expect("signed temporary credentials");
                cred.parent_user = key.clone();
                iam.set_temp_user_from_parent(&cred, &parent_credentials)
                    .await
                    .expect("temporary listener");
                Some(cred)
            } else {
                None
            };
            let uri: Uri = if bucket_scoped {
                format!("/{bucket}?events=s3:ObjectCreated:*&ping=1")
            } else {
                "/?events=s3:ObjectCreated:*&ping=1".to_string()
            }
            .parse()
            .expect("listen URI");
            let mut request = TestRequest::new(Method::GET, uri.clone())
                .extension(Arc::clone(&slot))
                .extension(ReqInfo {
                    bucket: bucket_scoped.then(|| bucket.clone()),
                    ..Default::default()
                });
            request = match &temporary {
                Some(cred) => request.header("x-amz-security-token", &cred.session_token).credentials(
                    &cred.access_key,
                    &cred.secret_key,
                    None,
                ),
                None => request.credentials(&key, "listen-user-secret", None),
            };
            let action = Action::S3Action(if bucket_scoped {
                S3Action::ListenBucketNotificationAction
            } else {
                S3Action::ListenNotificationAction
            });
            let mut authorization = ListenNotificationAuthorization::capture(
                request.build().into_envelope(),
                bucket_scoped.then_some(bucket.as_str()),
                action,
            )
            .await
            .expect("admit subscription");
            assert!(authorization.still_allowed().await, "initial listener {case}");
            // Fill a real stream's output channel, then revoke while its next
            // send is waiting. A consumer pause cannot defer reauthorization.
            let (tx, mut rx) = mpsc::channel(1);
            assert!(authorization.send(&tx, Bytes::from_static(b"before")).await);
            match case {
                "expire" => {
                    tokio::time::sleep(Duration::from_secs(6)).await;
                }
                "detach" => {
                    iam.policy_db_set(&key, UserType::Reg, false, "").await.expect("detach");
                }
                "disable" => {
                    iam.set_user_status(&key, AccountStatus::Disabled).await.expect("disable");
                }
                "delete" => {
                    iam.delete_user(&key, false).await.expect("delete user");
                }
                "rotate" => {
                    iam.rotate_user_secret_key(&key, "replacement-listen-secret")
                        .await
                        .expect("rotate");
                }
                "recreate" => {
                    store
                        .delete_bucket(&bucket, &DeleteBucketOptions::default())
                        .await
                        .expect("delete bucket");
                    store
                        .make_bucket(&bucket, &MakeBucketOptions::default())
                        .await
                        .expect("recreate bucket");
                }
                _ => unreachable!(),
            }
            assert!(
                !tokio::time::timeout(Duration::from_secs(8), authorization.send(&tx, Bytes::from_static(b"after")))
                    .await
                    .expect("revocation must retire a backpressured stream"),
                "{case}"
            );
            assert_eq!(rx.recv().await.expect("previous event").expect("bytes"), Bytes::from_static(b"before"));
            assert!(rx.try_recv().is_err(), "revoked event leaked: {case}");
            let response = build_listen_notification_response(&uri, bucket_scoped.then_some(bucket.as_str()), authorization)
                .await
                .expect("stream headers");
            tokio::time::timeout(Duration::from_secs(8), http_body_util::BodyExt::collect(response.into_parts().2))
                .await
                .expect("an idle revoked stream must terminate")
                .expect("stream ends cleanly");
        }
    });
}

#[tokio::test]
async fn build_listen_notification_response_sets_event_stream_headers() {
    let uri: Uri = "/demo-bucket?events=s3:ObjectCreated:Put&ping=1"
        .parse()
        .expect("uri should parse");

    let authorization = ListenNotificationAuthorization {
        envelope: TestRequest::new(Method::GET, uri.clone()).build().into_envelope(),
        action: Action::S3Action(S3Action::ListenBucketNotificationAction),
        bucket_incarnation: None,
        keystone_credentials: None,
        principal: "listener-header-test".to_owned(),
        refresh_at: tokio::time::Instant::now(),
    };
    let resp = build_listen_notification_response(&uri, Some("demo-bucket"), authorization)
        .await
        .expect("response should build");

    let (status, headers, _) = resp.into_parts();
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get(CONTENT_TYPE).and_then(|v| v.to_str().ok()), Some("text/event-stream"));
    assert_eq!(headers.get(CACHE_CONTROL).and_then(|v| v.to_str().ok()), Some("no-cache"));
    assert_eq!(headers.get("x-accel-buffering").and_then(|v| v.to_str().ok()), Some("no"));
}

static LISTENER_ADMISSION_TEST: ListenNotificationAdmission = ListenNotificationAdmission::const_new(2, 1);
static LISTENER_SATURATED_TEST: ListenNotificationAdmission = ListenNotificationAdmission::const_new(1, 1);
static LISTENER_RELEASE_TEST: ListenNotificationAdmission = ListenNotificationAdmission::const_new(1, 1);

#[test]
#[serial_test::serial]
fn listen_notification_admission_enforces_per_principal_and_node_caps() {
    {
        let alice = LISTENER_ADMISSION_TEST
            .try_acquire("alice")
            .expect("first principal listener");
        let error = LISTENER_ADMISSION_TEST
            .try_acquire("alice")
            .expect_err("per-principal listener cap");
        assert_eq!(error.code(), &S3ErrorCode::SlowDown);
        let bob = LISTENER_ADMISSION_TEST.try_acquire("bob").expect("second principal listener");
        let error = LISTENER_ADMISSION_TEST.try_acquire("carol").expect_err("node listener cap");
        assert_eq!(error.code(), &S3ErrorCode::SlowDown);
        assert_eq!(LISTENER_ADMISSION_TEST.active_total(), 2);
        assert_eq!(LISTENER_ADMISSION_TEST.active_for_principal("alice"), 1);
        drop(alice);
        assert_eq!(LISTENER_ADMISSION_TEST.active_for_principal("alice"), 0);
        let alice_again = LISTENER_ADMISSION_TEST.try_acquire("alice").expect("released principal slot");
        assert_eq!(LISTENER_ADMISSION_TEST.active_total(), 2);
        drop(bob);
        drop(alice_again);
    }
    assert_eq!(LISTENER_ADMISSION_TEST.active_total(), 0);
}

#[tokio::test]
#[serial_test::serial]
async fn build_listen_notification_response_rejects_saturated_node() {
    let uri: Uri = "/demo-bucket?events=s3:ObjectCreated:Put&ping=1"
        .parse()
        .expect("uri should parse");
    let authorization = || ListenNotificationAuthorization {
        envelope: TestRequest::new(Method::GET, uri.clone()).build().into_envelope(),
        action: Action::S3Action(S3Action::ListenBucketNotificationAction),
        bucket_incarnation: None,
        keystone_credentials: None,
        principal: "saturated-listener".to_owned(),
        refresh_at: tokio::time::Instant::now(),
    };
    let first =
        build_listen_notification_response_with_admission(&uri, Some("demo-bucket"), authorization(), &LISTENER_SATURATED_TEST)
            .await
            .expect("first listener admitted");
    let error = match build_listen_notification_response_with_admission(
        &uri,
        Some("demo-bucket"),
        authorization(),
        &LISTENER_SATURATED_TEST,
    )
    .await
    {
        Err(error) => error,
        Ok(_) => panic!("saturated listener must be rejected"),
    };
    assert_eq!(error.code(), &S3ErrorCode::SlowDown);
    drop(first);
}

#[tokio::test]
#[serial_test::serial]
async fn build_listen_notification_response_releases_permit_when_body_is_dropped() {
    crate::app::gating_test_env::run_large_stack_test("listen-permit-release", || async {
        use crate::admin::runtime_sources::{AppContext, IamInterface};
        use rustfs_iam::store::Store as _;
        use rustfs_iam::store::object::ObjectStore;
        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version":1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("IAM");
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let context = Arc::new(AppContext::new(store.clone(), Arc::new(ReadyIam(iam)), ambient.kms()));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "listen-test-root".into(),
            secret_key: "listen-root-secret".into(),
            status: "on".into(),
            ..Default::default()
        }));
        let slot = ServerContextSlot::new();
        assert!(slot.install(context));
        let uri: Uri = "/?events=s3:ObjectCreated:*&ping=1".parse().expect("uri should parse");
        let envelope = TestRequest::new(Method::GET, uri.clone())
            .extension(Arc::clone(&slot))
            .extension(ReqInfo::default())
            .credentials("listen-test-root", "listen-root-secret", None)
            .build()
            .into_envelope();
        let mut authorization =
            ListenNotificationAuthorization::capture(envelope, None, Action::S3Action(S3Action::ListenNotificationAction))
                .await
                .expect("capture listener authorization");
        assert!(authorization.still_allowed().await, "root listener must stay authorized");
        let response = build_listen_notification_response_with_admission(&uri, None, authorization, &LISTENER_RELEASE_TEST)
            .await
            .expect("listener admitted");
        assert_eq!(LISTENER_RELEASE_TEST.active_total(), 1, "response must hold the admission permit");
        let (_status, _headers, body) = response.into_parts();
        drop(body);
        let released = tokio::time::timeout(Duration::from_secs(5), async {
            while LISTENER_RELEASE_TEST.active_total() != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(released.is_ok(), "dropping the response body must release the listener permit");
        let permit = LISTENER_RELEASE_TEST
            .try_acquire("release-listener")
            .expect("slot must be reusable after release");
        drop(permit);
    });
}
