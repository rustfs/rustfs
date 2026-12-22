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

use super::NodeService;
use bytes::Bytes;
use futures::future::BoxFuture;
use rustfs_notify::{NotificationSystem, notification_system};
use rustfs_protos::proto_gen::node_service::*;
use std::sync::Arc;
use tonic::{Request, Response, Status};

impl NodeService {
    pub(super) fn handle_get_live_events<'a>(
        &'a self,
        request: Request<GetLiveEventsRequest>,
    ) -> BoxFuture<'a, Result<Response<GetLiveEventsResponse>, Status>> {
        Box::pin(async move {
            let response = build_get_live_events_response(request.into_inner(), notification_system()).await;
            Ok(Response::new(response))
        })
    }
}

async fn build_get_live_events_response(
    request: GetLiveEventsRequest,
    system: Option<Arc<NotificationSystem>>,
) -> GetLiveEventsResponse {
    let limit = usize::try_from(request.limit).unwrap_or(0).clamp(1, 256);
    let after_sequence = request.after_sequence;
    let Some(system) = system else {
        return GetLiveEventsResponse {
            success: true,
            events: Bytes::new(),
            next_sequence: if request.head_only { 0 } else { after_sequence },
            truncated: false,
            error_info: None,
            gap: false,
            incarnation_id: rustfs_notify::live_event_incarnation_id().to_owned(),
            supports_reset_replay: true,
        };
    };

    if request.head_only {
        let head = system.live_event_head().await;
        return GetLiveEventsResponse {
            success: true,
            events: Bytes::new(),
            next_sequence: head.next_sequence,
            truncated: false,
            error_info: None,
            gap: false,
            incarnation_id: head.incarnation_id,
            supports_reset_replay: true,
        };
    }

    let expected_incarnation_id = (!request.incarnation_id.is_empty()).then_some(request.incarnation_id.as_str());
    let batch = system
        .recent_live_events_since(after_sequence, limit, request.supports_reset_replay, expected_incarnation_id)
        .await;
    let next_sequence = batch.next_sequence;
    let truncated = batch.truncated;
    let gap = batch.gap;
    let incarnation_id = batch.incarnation_id;
    let events = batch.events.into_iter().map(|event| (*event).clone()).collect::<Vec<_>>();

    let payload = match serde_json::to_vec(&events) {
        Ok(payload) => payload,
        Err(err) => {
            return GetLiveEventsResponse {
                success: false,
                events: Bytes::new(),
                next_sequence: after_sequence,
                truncated: false,
                error_info: Some(format!("failed to serialize live events: {err}")),
                gap: false,
                incarnation_id,
                supports_reset_replay: true,
            };
        }
    };

    GetLiveEventsResponse {
        success: true,
        events: payload.into(),
        next_sequence,
        truncated,
        error_info: None,
        gap,
        incarnation_id,
        supports_reset_replay: true,
    }
}

#[cfg(test)]
mod tests {
    use super::build_get_live_events_response;
    use rustfs_config::server_config::Config;
    use rustfs_notify::{Event, NotificationSystem};
    use rustfs_protos::proto_gen::node_service::{GetLiveEventsRequest, GetLiveEventsResponse};
    use rustfs_s3_types::EventName;
    use std::sync::Arc;

    async fn test_system(event_count: usize) -> Arc<NotificationSystem> {
        let system = Arc::new(NotificationSystem::new(Config::default()));
        for index in 0..event_count {
            system
                .send_event(Arc::new(Event::new_test_event(
                    "demo-bucket",
                    &format!("object-{index}"),
                    EventName::ObjectCreatedPut,
                )))
                .await;
        }
        system
    }

    fn live_events_request(
        after_sequence: u64,
        limit: u32,
        supports_reset_replay: bool,
        incarnation_id: &str,
        head_only: bool,
    ) -> GetLiveEventsRequest {
        GetLiveEventsRequest {
            after_sequence,
            limit,
            supports_reset_replay,
            incarnation_id: incarnation_id.to_string(),
            head_only,
        }
    }

    fn decoded_events(response: &GetLiveEventsResponse) -> Vec<serde_json::Value> {
        serde_json::from_slice(&response.events).expect("live events payload should be a JSON array")
    }

    #[tokio::test]
    async fn pre_change_listener_cursor_ahead_gets_no_reset_replay_or_truncation() {
        let system = test_system(130).await;
        let response =
            build_get_live_events_response(live_events_request(500, 128, false, "", false), Some(system.clone())).await;

        assert!(response.success);
        assert!(response.supports_reset_replay);
        assert_eq!(response.incarnation_id, system.live_event_head().await.incarnation_id);
        assert!(response.gap, "a cursor ahead of the restarted history reports a gap");
        assert!(decoded_events(&response).is_empty(), "pre-change listener must not receive reset replay");
        assert_eq!(response.next_sequence, 500, "pre-change listener keeps its monotonic cursor");
        assert!(!response.truncated, "pre-change listener must not see truncated reset pages and spin");
    }

    #[tokio::test]
    async fn reset_replay_listener_replays_current_history_when_cursor_is_ahead() {
        let system = test_system(130).await;
        let head = system.live_event_head().await;
        let response = build_get_live_events_response(live_events_request(500, 128, true, "", false), Some(system.clone())).await;

        assert!(response.success);
        assert!(response.supports_reset_replay);
        assert!(response.gap);
        assert!(response.truncated);
        assert_eq!(response.next_sequence, 128);
        assert_eq!(decoded_events(&response).len(), 128);
        assert_eq!(response.incarnation_id, head.incarnation_id);
    }

    #[tokio::test]
    async fn head_prime_starts_a_fresh_stream_at_the_current_head_without_gap_or_replay() {
        let system = test_system(130).await;
        let head = system.live_event_head().await;

        let prime = build_get_live_events_response(live_events_request(0, 128, true, "", true), Some(system.clone())).await;
        assert!(prime.success);
        assert!(prime.supports_reset_replay);
        assert!(prime.events.is_empty());
        assert_eq!(prime.next_sequence, head.next_sequence);
        assert!(!prime.truncated);
        assert!(!prime.gap);
        assert_eq!(prime.incarnation_id, head.incarnation_id);

        let poll = build_get_live_events_response(
            live_events_request(head.next_sequence, 128, true, &head.incarnation_id, false),
            Some(system),
        )
        .await;
        assert!(poll.success);
        assert!(!poll.gap, "priming at the head must not report a pre-subscription gap");
        assert!(!poll.truncated);
        assert!(decoded_events(&poll).is_empty(), "no pre-subscription history is replayed");
        assert_eq!(poll.next_sequence, head.next_sequence);
    }

    #[tokio::test]
    async fn incarnation_change_with_new_head_past_old_cursor_resets_and_replays() {
        let system = test_system(10).await;
        let head = system.live_event_head().await;

        let reset = build_get_live_events_response(
            live_events_request(5, 128, true, "previous-incarnation", false),
            Some(system.clone()),
        )
        .await;
        assert!(reset.success);
        assert!(reset.gap, "incarnation mismatch reports a gap");
        assert!(!reset.truncated);
        assert_eq!(reset.next_sequence, 10);
        assert_eq!(reset.incarnation_id, head.incarnation_id);
        assert_eq!(
            decoded_events(&reset).len(),
            10,
            "new history replays from sequence 1 even though new head 10 >= old cursor 5"
        );

        let matching =
            build_get_live_events_response(live_events_request(5, 128, true, &head.incarnation_id, false), Some(system)).await;
        assert!(matching.success);
        assert!(!matching.gap, "a matching incarnation resumes at the cursor");
        assert_eq!(matching.next_sequence, 10);
        assert_eq!(decoded_events(&matching).len(), 5);
    }

    #[tokio::test]
    async fn missing_notification_system_answers_capability_head_and_cursor() {
        let prime = build_get_live_events_response(live_events_request(0, 128, true, "", true), None).await;
        assert!(prime.success);
        assert!(prime.supports_reset_replay);
        assert!(prime.events.is_empty());
        assert_eq!(prime.next_sequence, 0);
        assert!(!prime.truncated);
        assert!(!prime.gap);
        assert_eq!(prime.incarnation_id, rustfs_notify::live_event_incarnation_id());

        let poll = build_get_live_events_response(live_events_request(7, 128, true, "", false), None).await;
        assert!(poll.success);
        assert!(poll.supports_reset_replay);
        assert!(poll.events.is_empty());
        assert_eq!(poll.next_sequence, 7);
        assert!(!poll.truncated);
        assert!(!poll.gap);
        assert_eq!(poll.incarnation_id, rustfs_notify::live_event_incarnation_id());
    }
}
