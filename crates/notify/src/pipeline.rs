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

use crate::{
    Event,
    integration::{LiveEventBatch, LiveEventFilter},
    notifier::EventNotifier,
};
use std::collections::VecDeque;
use std::sync::{Arc, LazyLock};
use tokio::sync::{RwLock, broadcast};

const MAX_RECENT_LIVE_EVENTS: usize = 1024;

/// Process-wide identity of the live-event sequence space. A process restart
/// creates a new history whose sequence numbers restart at zero; exchanging
/// this identity lets peers detect that reset even when the new head has
/// already caught up past the caller's old cursor. The history is a process
/// singleton in production, so generating it once per process matches its
/// lifecycle.
static LIVE_EVENT_INCARNATION_ID: LazyLock<String> = LazyLock::new(|| uuid::Uuid::new_v4().to_string());

/// Returns the per-process live-event history incarnation id.
pub fn live_event_incarnation_id() -> &'static str {
    LIVE_EVENT_INCARNATION_ID.as_str()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveEventHead {
    pub next_sequence: u64,
    pub incarnation_id: String,
}

pub struct LiveEventHistory {
    incarnation_id: String,
    next_sequence: u64,
    events: VecDeque<(u64, Arc<Event>)>,
}

impl Default for LiveEventHistory {
    fn default() -> Self {
        Self::with_incarnation_id(live_event_incarnation_id())
    }
}

impl LiveEventHistory {
    /// Creates an empty history with an explicit incarnation. The default
    /// history uses the process-wide [`live_event_incarnation_id`]; an explicit
    /// value exists so tests can model a restarted producer.
    pub fn with_incarnation_id(incarnation_id: impl Into<String>) -> Self {
        Self {
            incarnation_id: incarnation_id.into(),
            next_sequence: 0,
            events: VecDeque::new(),
        }
    }

    pub fn incarnation_id(&self) -> &str {
        &self.incarnation_id
    }

    pub fn head(&self) -> LiveEventHead {
        LiveEventHead {
            next_sequence: self.next_sequence,
            incarnation_id: self.incarnation_id.clone(),
        }
    }

    pub fn record(&mut self, event: Arc<Event>) {
        self.next_sequence = self.next_sequence.saturating_add(1);
        self.events.push_back((self.next_sequence, event));
        while self.events.len() > MAX_RECENT_LIVE_EVENTS {
            self.events.pop_front();
        }
    }

    /// Snapshots events after `after_sequence`.
    ///
    /// `supports_reset_replay` is the caller's negotiated capability. A
    /// pre-change listener only advances a monotonic cursor, so without this
    /// flag a cursor ahead of the head or from another incarnation is never
    /// reset to the beginning: the response keeps `after_sequence`, returns no
    /// events, and stays untruncated so the old listener cannot enter a reset
    /// replay loop. A reset-aware listener receives the new history from the
    /// start with `gap = true` and a `next_sequence` describing the returned
    /// batch (zero when the restarted history is empty).
    ///
    /// A gap is also reported when the cursor predates the oldest retained
    /// event: the events in between were evicted and can never be delivered.
    pub fn snapshot_since(
        &self,
        after_sequence: u64,
        limit: usize,
        supports_reset_replay: bool,
        expected_incarnation_id: Option<&str>,
    ) -> LiveEventBatch {
        self.snapshot_since_filtered(after_sequence, limit, supports_reset_replay, expected_incarnation_id, None)
    }

    pub fn snapshot_since_filtered(
        &self,
        after_sequence: u64,
        limit: usize,
        supports_reset_replay: bool,
        expected_incarnation_id: Option<&str>,
        filter: Option<&LiveEventFilter>,
    ) -> LiveEventBatch {
        let mut events = Vec::new();
        let expected_incarnation_id = expected_incarnation_id.filter(|incarnation| !incarnation.is_empty());
        let incarnation_changed = expected_incarnation_id.is_some_and(|expected| expected != self.incarnation_id.as_str());
        let cursor_ahead = after_sequence > self.next_sequence;
        // A cursor ahead of the head cannot belong to this history, and neither
        // can a cursor stamped with another process incarnation. Only a caller
        // that negotiated reset replay may have its cursor moved back to zero;
        // pre-change listeners keep their monotonic cursor and receive no
        // events until their own restart/eviction path advances it.
        let restart = cursor_ahead || incarnation_changed;
        let reset = restart && supports_reset_replay;
        let effective_after = if reset { 0 } else { after_sequence };
        let mut next_sequence = effective_after;
        let mut truncated = false;

        let gap = restart
            || match self.events.front() {
                Some((oldest, _)) => effective_after.saturating_add(1) < *oldest,
                None => false,
            };

        for (sequence, event) in self.events.iter() {
            if *sequence <= effective_after {
                continue;
            }
            if let Some(filter) = filter
                && !filter.matches(event)
            {
                next_sequence = *sequence;
                continue;
            }
            if events.len() >= limit {
                truncated = true;
                break;
            }
            next_sequence = *sequence;
            events.push(event.clone());
        }

        LiveEventBatch {
            events,
            next_sequence,
            truncated,
            gap,
            incarnation_id: self.incarnation_id.clone(),
        }
    }
}

#[derive(Clone)]
pub struct NotifyPipeline {
    notifier: Arc<EventNotifier>,
    live_event_sender: broadcast::Sender<Arc<Event>>,
    live_event_history: Arc<RwLock<LiveEventHistory>>,
}

impl NotifyPipeline {
    pub fn new(
        notifier: Arc<EventNotifier>,
        live_event_sender: broadcast::Sender<Arc<Event>>,
        live_event_history: Arc<RwLock<LiveEventHistory>>,
    ) -> Self {
        Self {
            notifier,
            live_event_sender,
            live_event_history,
        }
    }

    pub fn has_live_listeners(&self) -> bool {
        self.live_event_sender.receiver_count() > 0
    }

    pub fn subscribe_live_events(&self) -> broadcast::Receiver<Arc<Event>> {
        self.live_event_sender.subscribe()
    }

    pub async fn recent_live_events_since(
        &self,
        after_sequence: u64,
        limit: usize,
        supports_reset_replay: bool,
        expected_incarnation_id: Option<&str>,
    ) -> LiveEventBatch {
        let history = self.live_event_history.read().await;
        history.snapshot_since(after_sequence, limit.max(1), supports_reset_replay, expected_incarnation_id)
    }

    pub async fn recent_live_events_since_filtered(
        &self,
        after_sequence: u64,
        limit: usize,
        supports_reset_replay: bool,
        expected_incarnation_id: Option<&str>,
        filter: Option<&LiveEventFilter>,
    ) -> LiveEventBatch {
        let history = self.live_event_history.read().await;
        history.snapshot_since_filtered(after_sequence, limit.max(1), supports_reset_replay, expected_incarnation_id, filter)
    }

    pub async fn live_event_head(&self) -> LiveEventHead {
        self.live_event_history.read().await.head()
    }

    pub async fn send_event(&self, event: Arc<Event>) {
        // Assign the history sequence number and publish to live subscribers under
        // the *same* critical section. `record` allocates a monotonically increasing
        // sequence and `broadcast::Sender::send` is synchronous, so holding the write
        // guard across both guarantees the broadcast order matches the recorded
        // sequence order. Otherwise two concurrent senders could record seq 1 then 2
        // but broadcast 2 then 1, so a cursor-based consumer would observe events out
        // of order relative to the replayable history (backlog#984 / #969).
        {
            let mut history = self.live_event_history.write().await;
            history.record(event.clone());
            let _ = self.live_event_sender.send(event.clone());
        }
        self.notifier.send(event).await;
    }
}

pub type NotifyEventBridge = NotifyPipeline;

#[cfg(test)]
mod tests {
    use super::{LiveEventHistory, MAX_RECENT_LIVE_EVENTS, NotifyPipeline};
    use crate::{Event, integration::NotificationMetrics, notifier::EventNotifier, rule_engine::NotifyRuleEngine};
    use rustfs_s3_types::EventName;
    use std::sync::Arc;
    use tokio::sync::{RwLock, broadcast};

    fn build_pipeline() -> NotifyPipeline {
        let metrics = Arc::new(NotificationMetrics::new());
        let notifier = Arc::new(EventNotifier::new(metrics, NotifyRuleEngine::new()));
        let (live_event_sender, _) = broadcast::channel(16);
        NotifyPipeline::new(notifier, live_event_sender, Arc::new(RwLock::new(LiveEventHistory::default())))
    }

    #[tokio::test]
    async fn pipeline_reports_live_listener_subscription_state() {
        let pipeline = build_pipeline();
        assert!(!pipeline.has_live_listeners());

        let _rx = pipeline.subscribe_live_events();
        assert!(pipeline.has_live_listeners());
    }

    #[tokio::test]
    async fn pipeline_records_recent_live_events() {
        let pipeline = build_pipeline();
        let event = Arc::new(Event::new_test_event("bucket", "one", EventName::ObjectCreatedPut));

        pipeline.send_event(event).await;

        let batch = pipeline.recent_live_events_since(0, 16, false, None).await;
        assert_eq!(batch.next_sequence, 1);
        assert!(!batch.truncated);
        assert!(!batch.gap);
        assert_eq!(batch.events.len(), 1);
        assert_eq!(batch.events[0].s3.object.key, "one");
        assert_eq!(batch.incarnation_id, pipeline.live_event_head().await.incarnation_id);
    }

    #[test]
    fn pre_change_listener_cursor_ahead_never_resets_or_replays() {
        let mut history = LiveEventHistory::default();
        for i in 1..=300 {
            history.record(Arc::new(Event::new_test_event("bucket", &i.to_string(), EventName::ObjectCreatedPut)));
        }

        // A pre-change listener computes `next_sequence.max(cursor)` and loops
        // without backoff while `truncated` is true. The response must keep its
        // cursor, return no reset replay, and stay untruncated so it cannot
        // tight-loop against the restarted history.
        let batch = history.snapshot_since(500, 128, false, None);
        assert!(batch.gap, "a cursor ahead of the current head still reports a gap");
        assert_eq!(batch.next_sequence, 500, "pre-change listener keeps its monotonic cursor");
        assert!(!batch.truncated, "old listener must not see truncated reset pages");
        assert!(batch.events.is_empty(), "old listener must not receive reset replay");

        let after_restart = LiveEventHistory::default();
        let reset = after_restart.snapshot_since(500, 128, false, None);
        assert!(reset.gap, "a cursor ahead of an empty restarted history reports a gap");
        assert_eq!(reset.next_sequence, 500);
        assert!(!reset.truncated);
        assert!(reset.events.is_empty());
        assert!(
            !history.snapshot_since(300, 128, false, None).gap,
            "a caught-up cursor does not report a gap"
        );
    }

    #[test]
    fn reset_replay_listener_replays_current_history_when_cursor_is_ahead() {
        let mut history = LiveEventHistory::default();
        history.record(Arc::new(Event::new_test_event("bucket", "one", EventName::ObjectCreatedPut)));
        history.record(Arc::new(Event::new_test_event("bucket", "two", EventName::ObjectCreatedPut)));

        let batch = history.snapshot_since(500, 16, true, None);
        assert!(batch.gap, "a cursor ahead of the current head indicates a reset");
        assert_eq!(batch.next_sequence, 2);
        assert!(!batch.truncated);
        assert_eq!(batch.events.len(), 2, "events from the new history must be replayed");
        assert_eq!(batch.events[0].s3.object.key, "one");
        assert_eq!(batch.events[1].s3.object.key, "two");

        let after_restart = LiveEventHistory::default();
        let reset = after_restart.snapshot_since(500, 16, true, None);
        assert!(reset.gap, "a cursor ahead of an empty restarted history reports a gap");
        assert_eq!(reset.next_sequence, 0, "the cursor resets to the new history head");
        assert!(reset.events.is_empty());
    }

    #[test]
    fn reset_replay_paginates_the_new_history_once() {
        let mut history = LiveEventHistory::default();
        for i in 1..=300 {
            history.record(Arc::new(Event::new_test_event("bucket", &i.to_string(), EventName::ObjectCreatedPut)));
        }
        let incarnation_id = history.incarnation_id().to_owned();

        let first = history.snapshot_since(500, 128, true, Some(incarnation_id.as_str()));
        assert!(first.gap);
        assert!(first.truncated);
        assert_eq!(first.next_sequence, 128);
        assert_eq!(first.events.len(), 128);
        assert_eq!(first.events[0].s3.object.key, "1");

        let second = history.snapshot_since(first.next_sequence, 128, true, Some(incarnation_id.as_str()));
        assert!(!second.gap, "subsequent replay pages are contiguous");
        assert!(second.truncated);
        assert_eq!(second.next_sequence, 256);
        assert_eq!(second.events.len(), 128);
        assert_eq!(second.events[0].s3.object.key, "129");

        let third = history.snapshot_since(second.next_sequence, 128, true, Some(incarnation_id.as_str()));
        assert!(!third.gap);
        assert!(!third.truncated);
        assert_eq!(third.next_sequence, 300);
        assert_eq!(third.events.len(), 44);
        assert_eq!(third.events[0].s3.object.key, "257");
        assert_eq!(third.events.last().expect("last replayed event").s3.object.key, "300");
    }

    #[test]
    fn incarnation_change_detects_restart_when_new_head_passes_old_cursor() {
        let mut history = LiveEventHistory::with_incarnation_id("incarnation-b");
        for i in 1..=10 {
            history.record(Arc::new(Event::new_test_event("bucket", &i.to_string(), EventName::ObjectCreatedPut)));
        }

        // Old cursor 5 is behind the new head 10, so a head-only comparison
        // would miss the restart; the incarnation change forces a reset replay.
        let batch = history.snapshot_since(5, 128, true, Some("incarnation-a"));
        assert!(batch.gap, "incarnation mismatch reports a gap");
        assert!(!batch.truncated);
        assert_eq!(batch.next_sequence, 10);
        assert_eq!(
            batch.events.len(),
            10,
            "new history replays from sequence 1 even though head 10 >= old cursor 5"
        );
        assert_eq!(batch.events[0].s3.object.key, "1");
        assert_eq!(batch.events[9].s3.object.key, "10");
        assert_eq!(batch.incarnation_id, "incarnation-b");

        let matching = history.snapshot_since(5, 128, true, Some("incarnation-b"));
        assert!(!matching.gap, "a matching incarnation resumes at the cursor");
        assert_eq!(matching.next_sequence, 10);
        assert_eq!(matching.events.len(), 5);
        assert_eq!(matching.events[0].s3.object.key, "6");

        let uncapable = history.snapshot_since(5, 128, false, Some("incarnation-a"));
        assert!(uncapable.gap, "an incarnation mismatch still reports a gap to a pre-change listener");
        assert_eq!(uncapable.next_sequence, 10, "a pre-change listener is never reset to zero");
        assert_eq!(uncapable.events.len(), 5);
        assert_eq!(uncapable.events[0].s3.object.key, "6");
    }

    #[test]
    fn primed_cursor_at_head_has_no_gap_or_pre_subscription_replay_after_eviction() {
        let mut history = LiveEventHistory::default();
        let total = MAX_RECENT_LIVE_EVENTS + 128;
        for i in 1..=total {
            history.record(Arc::new(Event::new_test_event("bucket", &i.to_string(), EventName::ObjectCreatedPut)));
        }
        let head = history.head();
        assert_eq!(head.next_sequence, total as u64);

        // A fresh listener primes its cursor at the current head instead of
        // starting at sequence 0, so evicted history does not look like a gap.
        let batch = history.snapshot_since(head.next_sequence, 128, true, Some(head.incarnation_id.as_str()));
        assert!(!batch.gap, "fresh cursor primed at the head must not report a pre-subscription gap");
        assert!(!batch.truncated);
        assert!(batch.events.is_empty(), "no retained pre-subscription history is replayed");
        assert_eq!(batch.next_sequence, total as u64);

        history.record(Arc::new(Event::new_test_event("bucket", "new", EventName::ObjectCreatedPut)));
        let after = history.snapshot_since(head.next_sequence, 128, true, Some(head.incarnation_id.as_str()));
        assert!(!after.gap);
        assert!(!after.truncated);
        assert_eq!(after.next_sequence, total as u64 + 1);
        assert_eq!(after.events.len(), 1);
        assert_eq!(after.events[0].s3.object.key, "new");
    }

    #[test]
    fn snapshot_reports_gap_when_cursor_predates_evicted_history() {
        let mut history = LiveEventHistory::default();
        // Fill past the ring-buffer capacity so the oldest events are evicted.
        let total = MAX_RECENT_LIVE_EVENTS + 128;
        for i in 1..=total {
            history.record(Arc::new(Event::new_test_event("bucket", &i.to_string(), EventName::ObjectCreatedPut)));
        }

        let oldest_retained = (total - MAX_RECENT_LIVE_EVENTS + 1) as u64;

        // A consumer whose cursor sits inside the evicted range must be told a
        // gap exists instead of silently resuming from the oldest available.
        let batch = history.snapshot_since(10, 4096, false, None);
        assert!(batch.gap, "cursor predating evicted history must report a gap");
        assert_eq!(batch.events.first().unwrap().s3.object.key, oldest_retained.to_string());

        // A cursor contiguous with the oldest retained event must not report a gap.
        let contiguous = history.snapshot_since(oldest_retained - 1, 4096, false, None);
        assert!(!contiguous.gap, "cursor contiguous with retained history must not report a gap");

        // A caught-up cursor must not report a gap either.
        let caught_up = history.snapshot_since(total as u64, 4096, true, None);
        assert!(!caught_up.gap);
        assert!(caught_up.events.is_empty());
    }
}
