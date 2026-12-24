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

//! The live notification stream: `GET /?events=…` (every bucket) and
//! `GET /{bucket}?events=…`, answered with an open `text/event-stream` that
//! carries matching events from this node and its peers.
//!
//! Responsible for: the route handler, query validation and filtering, and the
//! stream task, which re-authorizes the subscriber while it runs and ends when
//! the client goes away or loses access.
//!
//! Not responsible for: recognising or admitting the request (`super`), nor
//! producing events (`rustfs_notify`).

#[cfg(test)]
mod tests;

use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{EVENT_ADMIN_ROUTER_STATE, LOG_COMPONENT_ADMIN};
use crate::admin::runtime_sources::{app_context_from_envelope, current_notification_system, object_store_from_envelope};
use crate::admin::storage_api::access::{authorize_owned_request, spawn_traced};
use crate::admin::storage_api::runtime::{PeerLiveEventsFilter, PeerRestClient};
use crate::admin::utils::{query_value_exact, query_values_exact};
use crate::app::RequestEnvelope;
use crate::auth::get_session_token;
use crate::error::ApiError;
use bytes::Bytes;
use futures::future::{BoxFuture, join_all};
use http::header::{CACHE_CONTROL, CONTENT_TYPE};
use http::{HeaderMap, HeaderValue, StatusCode, Uri};
use matchit::Params;
use rustfs_notify::{Event as NotificationEvent, notification_system};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{Body, EventName, S3Error, S3ErrorCode, S3Result, StdError, s3_error};
use std::collections::BTreeMap;
use std::sync::Mutex;
use tokio::sync::{broadcast, mpsc};
use tokio::time::Duration;
use tokio_stream::wrappers::ReceiverStream;
use tracing::warn;

const LOG_SUBSYSTEM_LIVE_EVENTS: &str = "live_events";

/// The listen route; the bucket parameter is absent on the service-level route.
pub(super) struct ListenNotification;

#[async_trait::async_trait]
impl Operation for ListenNotification {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket");
        let action = Action::S3Action(if bucket.is_some() {
            S3Action::ListenBucketNotificationAction
        } else {
            S3Action::ListenNotificationAction
        });
        super::authorize(&mut req, bucket, action).await?;
        validate_listen_notification_query(req.uri())?;
        if let Some(bucket) = bucket {
            super::ensure_bucket_exists(bucket).await?;
        }
        let uri = req.uri().clone();
        let authorization = ListenNotificationAuthorization::capture(req.into_envelope(), bucket, action).await?;
        build_listen_notification_response(&uri, bucket, authorization).await
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ListenNotificationFilter {
    bucket: Option<String>,
    event_mask: u128,
    prefix: Option<String>,
    suffix: Option<String>,
}

fn is_valid_filter_rule_value(value: &str) -> bool {
    if value.len() > 1024 || value.contains('\\') {
        return false;
    }
    !value.split('/').any(|segment| segment == "." || segment == "..")
}

fn validate_listen_notification_query(uri: &Uri) -> S3Result<()> {
    let events = query_values_exact(uri, "events");
    if events.is_empty() {
        return Err(S3Error::with_message(S3ErrorCode::InvalidArgument, "events query parameter is required"));
    }

    for event in events {
        EventName::parse(&event)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "invalid event in events query parameter"))?;
    }

    let prefixes = query_values_exact(uri, "prefix");
    if prefixes.len() > 1 {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "prefix query parameter must not be repeated",
        ));
    }
    if let Some(prefix) = prefixes.first()
        && !is_valid_filter_rule_value(prefix)
    {
        return Err(S3Error::with_message(S3ErrorCode::InvalidArgument, "invalid prefix filter value"));
    }

    let suffixes = query_values_exact(uri, "suffix");
    if suffixes.len() > 1 {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "suffix query parameter must not be repeated",
        ));
    }
    if let Some(suffix) = suffixes.first()
        && !is_valid_filter_rule_value(suffix)
    {
        return Err(S3Error::with_message(S3ErrorCode::InvalidArgument, "invalid suffix filter value"));
    }

    let pings = query_values_exact(uri, "ping");
    if pings.len() > 1 {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "ping query parameter must not be repeated",
        ));
    }
    if let Some(ping) = pings.first() {
        let ping_interval = ping.parse::<u64>().map_err(|_| {
            S3Error::with_message(S3ErrorCode::InvalidArgument, "ping query parameter must be a positive integer")
        })?;
        if ping_interval == 0 {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                "ping query parameter must be greater than zero",
            ));
        }
    }

    Ok(())
}

fn parse_listen_notification_filter(uri: &Uri, bucket: Option<&str>) -> S3Result<ListenNotificationFilter> {
    let mut event_mask = 0_u128;
    for event in query_values_exact(uri, "events") {
        event_mask |= EventName::parse(&event)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "invalid event in events query parameter"))?
            .mask();
    }

    Ok(ListenNotificationFilter {
        bucket: bucket.map(str::to_string),
        event_mask,
        prefix: query_value_exact(uri, "prefix").filter(|value| !value.is_empty()),
        suffix: query_value_exact(uri, "suffix").filter(|value| !value.is_empty()),
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PeerLiveEventsQuery {
    after_sequence: u64,
    limit: u32,
    supports_reset_replay: bool,
    incarnation_id: String,
    head_only: bool,
    filter: PeerLiveEventsFilter,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RemoteLiveEventBatch {
    events: Vec<u8>,
    next_sequence: u64,
    truncated: bool,
    gap: bool,
    incarnation_id: String,
    supports_reset_replay: bool,
}

trait RemoteLiveEventSource: Send + Sync {
    fn peer_label(&self) -> String;
    fn fetch_live_events<'a>(&'a self, query: PeerLiveEventsQuery) -> BoxFuture<'a, Result<RemoteLiveEventBatch, String>>;
}

impl RemoteLiveEventSource for PeerRestClient {
    fn peer_label(&self) -> String {
        self.host.to_string()
    }

    fn fetch_live_events<'a>(&'a self, query: PeerLiveEventsQuery) -> BoxFuture<'a, Result<RemoteLiveEventBatch, String>> {
        Box::pin(async move {
            let batch = self
                .get_live_events(
                    query.after_sequence,
                    query.limit,
                    query.supports_reset_replay,
                    query.incarnation_id,
                    query.head_only,
                    query.filter,
                )
                .await
                .map_err(|err| err.to_string())?;
            Ok(RemoteLiveEventBatch {
                events: batch.events,
                next_sequence: batch.next_sequence,
                truncated: batch.truncated,
                gap: batch.gap,
                incarnation_id: batch.incarnation_id,
                supports_reset_replay: batch.supports_reset_replay,
            })
        })
    }
}

trait ListenNotificationSink: Send {
    fn sink_allowed(&mut self) -> BoxFuture<'_, bool>;
    fn sink_send<'a>(&'a mut self, tx: &'a mpsc::Sender<Result<Bytes, StdError>>, bytes: Bytes) -> BoxFuture<'a, bool>;
}

impl ListenNotificationSink for ListenNotificationAuthorization {
    fn sink_allowed(&mut self) -> BoxFuture<'_, bool> {
        ListenNotificationAuthorization::still_allowed(self)
    }

    fn sink_send<'a>(&'a mut self, tx: &'a mpsc::Sender<Result<Bytes, StdError>>, bytes: Bytes) -> BoxFuture<'a, bool> {
        ListenNotificationAuthorization::send(self, tx, bytes)
    }
}

struct PeerLiveEventCursor<P: RemoteLiveEventSource> {
    client: P,
    state: PeerLiveEventCursorState,
}

#[derive(Debug, Default)]
struct PeerLiveEventCursorState {
    next_sequence: u64,
    incarnation_id: Option<String>,
    primed: bool,
    deferred_prime_gap_pending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PeerBatchOutcome {
    emit_gap: bool,
    reset: bool,
    deliver_events: bool,
    retry_from_start: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PeerPrimeOutcome {
    Primed,
    Continue,
    Stalled,
}

const LISTEN_NOTIFICATION_PEER_BATCH_LIMIT: u32 = 128;

const LISTEN_NOTIFICATION_PEER_PRIME_LIMIT: u32 = 256;

const LISTEN_NOTIFICATION_PEER_PRIME_MAX_PAGES: usize = 8;

const LISTEN_NOTIFICATION_PEER_MAX_RESET_RETRIES: u8 = 2;

const LISTEN_NOTIFICATION_PEER_MAX_PAGES_PER_TICK: usize = 8;

const LISTEN_NOTIFICATION_PEER_RPC_TIMEOUT: Duration = Duration::from_secs(2);

const LISTEN_NOTIFICATION_PEER_POLL_INTERVAL: Duration = Duration::from_millis(250);

/// Maximum number of concurrent live-event streams per node.
const LISTEN_NOTIFICATION_MAX_CONCURRENCY: usize = 128;

/// Maximum number of concurrent live-event streams per authenticated principal.
const LISTEN_NOTIFICATION_MAX_CONCURRENCY_PER_PRINCIPAL: usize = 16;

static LISTEN_NOTIFICATION_ADMISSION: ListenNotificationAdmission = ListenNotificationAdmission::const_new(
    LISTEN_NOTIFICATION_MAX_CONCURRENCY,
    LISTEN_NOTIFICATION_MAX_CONCURRENCY_PER_PRINCIPAL,
);

#[derive(Debug)]
struct ListenNotificationAdmissionState {
    active_total: usize,
    active_by_principal: BTreeMap<String, usize>,
}

#[derive(Debug)]
struct ListenNotificationAdmission {
    max_global: usize,
    max_per_principal: usize,
    state: Mutex<ListenNotificationAdmissionState>,
}

#[derive(Debug)]
struct ListenNotificationPermit {
    admission: &'static ListenNotificationAdmission,
    principal: String,
}

impl ListenNotificationAdmission {
    const fn const_new(max_global: usize, max_per_principal: usize) -> Self {
        Self {
            max_global,
            max_per_principal,
            state: Mutex::new(ListenNotificationAdmissionState {
                active_total: 0,
                active_by_principal: BTreeMap::new(),
            }),
        }
    }

    fn try_acquire(&'static self, principal: &str) -> S3Result<ListenNotificationPermit> {
        let mut state = self.state.lock().unwrap_or_else(|err| err.into_inner());
        let principal_active = state.active_by_principal.get(principal).copied().unwrap_or(0);
        if principal_active >= self.max_per_principal {
            return Err(s3_error!(
                SlowDown,
                "live event listener per-principal concurrency limit of {} is exhausted",
                self.max_per_principal
            ));
        }
        if state.active_total >= self.max_global {
            return Err(s3_error!(
                SlowDown,
                "live event listener concurrency limit of {} is exhausted",
                self.max_global
            ));
        }
        state.active_total += 1;
        *state.active_by_principal.entry(principal.to_owned()).or_insert(0) += 1;
        Ok(ListenNotificationPermit {
            admission: self,
            principal: principal.to_owned(),
        })
    }

    #[cfg(test)]
    fn active_total(&self) -> usize {
        self.state.lock().unwrap_or_else(|err| err.into_inner()).active_total
    }

    #[cfg(test)]
    fn active_for_principal(&self, principal: &str) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .active_by_principal
            .get(principal)
            .copied()
            .unwrap_or(0)
    }
}

impl Drop for ListenNotificationPermit {
    fn drop(&mut self) {
        let mut state = self.admission.state.lock().unwrap_or_else(|err| err.into_inner());
        state.active_total = state.active_total.saturating_sub(1);
        if let Some(count) = state.active_by_principal.get_mut(&self.principal) {
            if *count <= 1 {
                state.active_by_principal.remove(&self.principal);
            } else {
                *count -= 1;
            }
        }
    }
}

impl PeerLiveEventCursorState {
    fn take_deferred_prime_gap(&mut self) -> bool {
        if self.primed && self.deferred_prime_gap_pending {
            self.deferred_prime_gap_pending = false;
            true
        } else {
            false
        }
    }

    fn prime_query(&self) -> PeerLiveEventsQuery {
        PeerLiveEventsQuery {
            after_sequence: self.next_sequence,
            limit: LISTEN_NOTIFICATION_PEER_PRIME_LIMIT,
            supports_reset_replay: true,
            incarnation_id: self.incarnation_id.clone().unwrap_or_default(),
            head_only: true,
            filter: PeerLiveEventsFilter::default(),
        }
    }

    fn poll_query(&self, filter: &ListenNotificationFilter) -> PeerLiveEventsQuery {
        let event_mask_lo = u64::try_from(filter.event_mask & u128::from(u64::MAX)).unwrap_or_default();
        let event_mask_hi = u64::try_from(filter.event_mask >> 64).unwrap_or_default();
        PeerLiveEventsQuery {
            after_sequence: self.next_sequence,
            limit: LISTEN_NOTIFICATION_PEER_BATCH_LIMIT,
            supports_reset_replay: true,
            incarnation_id: self.incarnation_id.clone().unwrap_or_default(),
            head_only: false,
            filter: PeerLiveEventsFilter {
                bucket: filter.bucket.clone().unwrap_or_default(),
                prefix: filter.prefix.clone().unwrap_or_default(),
                suffix: filter.suffix.clone().unwrap_or_default(),
                event_mask_lo,
                event_mask_hi,
            },
        }
    }

    fn apply_prime_batch(&mut self, batch: &RemoteLiveEventBatch) -> PeerPrimeOutcome {
        let reset_replay_supported = batch.supports_reset_replay && !batch.incarnation_id.is_empty();
        if reset_replay_supported && batch.events.is_empty() {
            self.next_sequence = batch.next_sequence;
            self.incarnation_id = Some(batch.incarnation_id.clone());
            self.primed = true;
            return PeerPrimeOutcome::Primed;
        }

        // A pre-change peer ignores head_only and returns retained events from
        // after_sequence. Discard them and page the legacy cursor to its head so
        // a fresh stream never emits pre-subscription history or a false gap.
        let previous_sequence = self.next_sequence;
        self.next_sequence = batch.next_sequence.max(previous_sequence);
        self.incarnation_id = None;
        if !batch.truncated {
            self.primed = true;
            return PeerPrimeOutcome::Primed;
        }
        if self.next_sequence == previous_sequence {
            return PeerPrimeOutcome::Stalled;
        }
        PeerPrimeOutcome::Continue
    }

    fn apply_batch(&mut self, batch: &RemoteLiveEventBatch) -> PeerBatchOutcome {
        let previous_sequence = self.next_sequence;
        if !batch.supports_reset_replay || batch.incarnation_id.is_empty() {
            if self.incarnation_id.is_some() {
                // The responder changed to a pre-change process that cannot
                // negotiate reset replay. Signal one gap and resume polling
                // from the retained history instead of trusting the old cursor.
                self.incarnation_id = None;
                self.next_sequence = 0;
                return PeerBatchOutcome {
                    emit_gap: true,
                    reset: true,
                    deliver_events: false,
                    retry_from_start: true,
                };
            }
            // Legacy cursor semantics: never move backwards and ignore reset/gap
            // fields the pre-change responder does not implement.
            self.next_sequence = batch.next_sequence.max(previous_sequence);
            return PeerBatchOutcome {
                emit_gap: false,
                reset: false,
                deliver_events: true,
                retry_from_start: false,
            };
        }

        let Some(previous_incarnation) = self.incarnation_id.as_deref() else {
            // First reset-aware response after a legacy one: the peer restarted
            // with the new protocol, so its sequence space no longer matches the
            // old cursor. Replay from the retained history after reporting a gap.
            self.incarnation_id = Some(batch.incarnation_id.clone());
            self.next_sequence = 0;
            return PeerBatchOutcome {
                emit_gap: true,
                reset: true,
                deliver_events: false,
                retry_from_start: true,
            };
        };

        let incarnation_changed = previous_incarnation != batch.incarnation_id.as_str();
        let sequence_reset = batch.next_sequence < previous_sequence;
        let reset = incarnation_changed || sequence_reset;
        if incarnation_changed {
            self.incarnation_id = Some(batch.incarnation_id.clone());
            if !batch.gap {
                // The responder changed process but did not replay from the
                // start. Discard the partial page and request sequence zero
                // under the new incarnation so the new history's prefix is not
                // silently skipped.
                self.next_sequence = 0;
                return PeerBatchOutcome {
                    emit_gap: true,
                    reset: true,
                    deliver_events: false,
                    retry_from_start: true,
                };
            }
        }
        self.next_sequence = batch.next_sequence;
        PeerBatchOutcome {
            emit_gap: batch.gap || reset,
            reset,
            deliver_events: true,
            retry_from_start: false,
        }
    }
}

fn listen_notification_keepalive_plan(uri: &Uri) -> S3Result<(Duration, Bytes)> {
    if let Some(ping_raw) = query_value_exact(uri, "ping") {
        let ping_seconds = ping_raw.parse::<u64>().map_err(|_| {
            S3Error::with_message(S3ErrorCode::InvalidArgument, "ping query parameter must be a positive integer")
        })?;
        let duration = Duration::from_secs(ping_seconds);
        if duration.is_zero() {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                "ping query parameter must be greater than zero",
            ));
        }
        return Ok((duration, Bytes::from_static(b"{\"Records\":[]}\n")));
    }

    Ok((Duration::from_millis(500), Bytes::from_static(b" ")))
}

fn event_matches_listen_notification(event: &NotificationEvent, filter: &ListenNotificationFilter) -> bool {
    if let Some(bucket) = &filter.bucket
        && event.s3.bucket.name != *bucket
    {
        return false;
    }

    if filter.event_mask != 0 && event.event_name.mask() & filter.event_mask == 0 {
        return false;
    }

    let object_key = urlencoding::decode(&event.s3.object.key)
        .map(|decoded| decoded.into_owned())
        .unwrap_or_else(|_| event.s3.object.key.clone());

    if let Some(prefix) = &filter.prefix
        && !object_key.starts_with(prefix)
    {
        return false;
    }

    if let Some(suffix) = &filter.suffix
        && !object_key.ends_with(suffix)
    {
        return false;
    }

    true
}

fn serialize_listen_notification_gap(skipped: Option<u64>) -> Bytes {
    let mut value = serde_json::json!({"Records": [], "gap": true});
    if let Some(skipped) = skipped {
        value["skipped"] = serde_json::Value::from(skipped);
    }
    let mut payload = serde_json::to_vec(&value).expect("gap document serializes");
    payload.push(b'\n');
    Bytes::from(payload)
}

fn serialize_listen_notification_event(event: &NotificationEvent) -> S3Result<Bytes> {
    #[derive(serde::Serialize)]
    struct ListenNotificationEnvelope<'a> {
        #[serde(rename = "Records")]
        records: [&'a NotificationEvent; 1],
    }

    serde_json::to_vec(&ListenNotificationEnvelope { records: [event] })
        .map(|mut payload| {
            payload.push(b'\n');
            Bytes::from(payload)
        })
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to serialize notification event: {e}")))
}

fn list_remote_live_event_peers() -> Vec<PeerLiveEventCursor<PeerRestClient>> {
    current_notification_system()
        .map(|system| {
            system
                .peer_clients
                .iter()
                .flatten()
                .cloned()
                .map(|client| PeerLiveEventCursor {
                    client,
                    state: PeerLiveEventCursorState::default(),
                })
                .collect()
        })
        .unwrap_or_default()
}

fn deserialize_peer_live_events(payload: &[u8]) -> Result<Vec<NotificationEvent>, serde_json::Error> {
    serde_json::from_slice(payload)
}

const LISTEN_AUTH_REFRESH_INTERVAL: Duration = Duration::from_secs(1);

const LISTEN_AUTH_TIMEOUT: Duration = Duration::from_secs(5);

// No Debug implementation: the admitted request retains its signing credentials.
struct ListenNotificationAuthorization {
    envelope: RequestEnvelope,
    action: Action,
    bucket_incarnation: Option<(String, uuid::Uuid)>,
    keystone_credentials: Option<rustfs_credentials::Credentials>,
    principal: String,
    refresh_at: tokio::time::Instant,
}

impl ListenNotificationAuthorization {
    fn capture(envelope: RequestEnvelope, bucket: Option<&str>, action: Action) -> BoxFuture<'_, S3Result<Self>> {
        let bucket = bucket.map(str::to_owned);
        Box::pin(async move {
            let bucket_incarnation = if let Some(bucket) = bucket {
                let store = object_store_from_envelope(&envelope)
                    .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Object store is unavailable"))?;
                let incarnation = store.bucket_incarnation_id_from_disk(&bucket).await.map_err(ApiError::from)?;
                Some((bucket, incarnation))
            } else {
                None
            };
            let keystone_credentials = rustfs_keystone::KEYSTONE_CREDENTIALS.try_with(Clone::clone).ok().flatten();
            let principal = envelope
                .credentials()
                .map(|credentials| credentials.access_key().to_owned())
                .or_else(|| {
                    keystone_credentials
                        .as_ref()
                        .map(|credentials| credentials.access_key.clone())
                })
                .filter(|principal| !principal.is_empty())
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::AccessDenied, "listener identity is unavailable"))?;
            Ok(Self {
                envelope,
                action,
                bucket_incarnation,
                keystone_credentials,
                principal,
                refresh_at: tokio::time::Instant::now(),
            })
        })
    }

    fn still_allowed(&mut self) -> BoxFuture<'_, bool> {
        Box::pin(async move { matches!(tokio::time::timeout(LISTEN_AUTH_TIMEOUT, self.reauthorize()).await, Ok(Ok(()))) })
    }

    fn reauthorize(&mut self) -> BoxFuture<'_, S3Result<()>> {
        Box::pin(async move {
            let now = tokio::time::Instant::now();
            if now >= self.refresh_at {
                if let Some(credentials) = &self.keystone_credentials {
                    let provider =
                        crate::auth_keystone::get_keystone_auth().ok_or_else(|| S3Error::new(S3ErrorCode::AccessDenied))?;
                    let token = self
                        .envelope
                        .headers()
                        .get("x-auth-token")
                        .and_then(|v| v.to_str().ok())
                        .or_else(|| self.envelope.headers().get("x-storage-token").and_then(|v| v.to_str().ok()))
                        .ok_or_else(|| S3Error::new(S3ErrorCode::AccessDenied))?;
                    let current = provider
                        .revalidate_subscription_token(token)
                        .await
                        .map_err(|_| S3Error::new(S3ErrorCode::AccessDenied))?;
                    if current.access_key != credentials.access_key {
                        return Err(S3Error::new(S3ErrorCode::AccessDenied));
                    }
                    self.keystone_credentials = Some(current);
                }
                if let Some((bucket, expected)) = &self.bucket_incarnation {
                    let store =
                        object_store_from_envelope(&self.envelope).ok_or_else(|| S3Error::new(S3ErrorCode::AccessDenied))?;
                    let actual = store.bucket_incarnation_id_from_disk(bucket).await.map_err(ApiError::from)?;
                    if actual != *expected {
                        return Err(S3Error::new(S3ErrorCode::AccessDenied));
                    }
                }
                self.refresh_at = now + LISTEN_AUTH_REFRESH_INTERVAL;
            }
            if self
                .keystone_credentials
                .as_ref()
                .and_then(|cred| cred.expiration)
                .is_some_and(|expiry| expiry <= time::OffsetDateTime::now_utc())
            {
                return Err(S3Error::new(S3ErrorCode::AccessDenied));
            }
            let context = app_context_from_envelope(&self.envelope);
            if context.is_none() && self.envelope.server_context().is_some() {
                return Err(S3Error::new(S3ErrorCode::AccessDenied));
            }
            let keystone = self.keystone_credentials.clone();
            let access_key = self
                .envelope
                .credentials()
                .map(|credentials| credentials.access_key().to_owned())
                .or_else(|| keystone.as_ref().map(|credentials| credentials.access_key.clone()))
                .ok_or_else(|| S3Error::new(S3ErrorCode::AccessDenied))?;
            rustfs_keystone::KEYSTONE_CREDENTIALS
                .scope(keystone, async {
                    let (cred, is_owner) = crate::admin::auth::check_admin_key_valid_with_context(
                        get_session_token(self.envelope.uri(), self.envelope.headers()).unwrap_or_default(),
                        &access_key,
                        context.as_deref(),
                    )
                    .await?;
                    if self.keystone_credentials.is_none()
                        && !self
                            .envelope
                            .credentials()
                            .is_some_and(|credentials| credentials.secret_key_matches(&cred.secret_key))
                    {
                        return Err(S3Error::new(S3ErrorCode::AccessDenied));
                    }
                    let info = self
                        .envelope
                        .req_info_mut()
                        .ok_or_else(|| S3Error::new(S3ErrorCode::AccessDenied))?;
                    info.cred = Some(cred);
                    info.is_owner = is_owner;
                    authorize_owned_request(&mut self.envelope, self.action, None).await
                })
                .await
        })
    }

    fn still_allowed_until_closed<'a>(&'a mut self, tx: &'a mpsc::Sender<Result<Bytes, StdError>>) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            tokio::select! {
                biased;
                _ = tx.closed() => false,
                allowed = self.still_allowed() => allowed,
            }
        })
    }

    fn send<'a>(&'a mut self, tx: &'a mpsc::Sender<Result<Bytes, StdError>>, bytes: Bytes) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            loop {
                tokio::select! {
                    permit = tx.reserve() => {
                        let Ok(permit) = permit else { return false; };
                        if !self.still_allowed_until_closed(tx).await { return false; }
                        permit.send(Ok(bytes));
                        return true;
                    }
                    _ = tokio::time::sleep(LISTEN_AUTH_REFRESH_INTERVAL) => {
                        if !self.still_allowed_until_closed(tx).await { return false; }
                    }
                }
            }
        })
    }
}

async fn prime_remote_live_event_peer<P>(peer: &mut PeerLiveEventCursor<P>)
where
    P: RemoteLiveEventSource,
{
    for _ in 0..LISTEN_NOTIFICATION_PEER_PRIME_MAX_PAGES {
        let batch = match tokio::time::timeout(
            LISTEN_NOTIFICATION_PEER_RPC_TIMEOUT,
            peer.client.fetch_live_events(peer.state.prime_query()),
        )
        .await
        {
            Ok(Ok(batch)) => batch,
            Ok(Err(err)) => {
                peer.state.deferred_prime_gap_pending = true;
                warn!(
                    event = EVENT_ADMIN_ROUTER_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                    peer = %peer.client.peer_label(),
                    result = "peer_prime_failed",
                    error = %err,
                    "admin router state"
                );
                return;
            }
            Err(_) => {
                peer.state.deferred_prime_gap_pending = true;
                warn!(
                    event = EVENT_ADMIN_ROUTER_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                    peer = %peer.client.peer_label(),
                    result = "peer_prime_timeout",
                    error = "timeout",
                    "admin router state"
                );
                return;
            }
        };
        match peer.state.apply_prime_batch(&batch) {
            PeerPrimeOutcome::Primed => return,
            PeerPrimeOutcome::Stalled => {
                peer.state.deferred_prime_gap_pending = true;
                warn!(
                    event = EVENT_ADMIN_ROUTER_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                    peer = %peer.client.peer_label(),
                    previous_sequence = peer.state.next_sequence,
                    result = "peer_prime_stalled",
                    "admin router state"
                );
                return;
            }
            PeerPrimeOutcome::Continue => {}
        }
    }
    // A pre-change peer under sustained production can still be truncated
    // after the drain budget. The cursor has moved past more than a full ring
    // (8 * 256 > 1024), so retained events after it are newer than the
    // subscription window; switch to polling from that cursor instead of
    // starving the fresh stream. Prime RPC failures above leave the cursor
    // unprimed and retry on the next poll tick with the established backoff.
    peer.state.primed = true;
    warn!(
        event = EVENT_ADMIN_ROUTER_STATE,
        component = LOG_COMPONENT_ADMIN,
        subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
        peer = %peer.client.peer_label(),
        previous_sequence = peer.state.next_sequence,
        result = "peer_prime_incomplete",
        "admin router state"
    );
}

async fn prime_remote_live_event_peers_concurrently<P>(peers: &mut [PeerLiveEventCursor<P>])
where
    P: RemoteLiveEventSource,
{
    join_all(peers.iter_mut().map(|peer| async move {
        if !peer.state.primed {
            prime_remote_live_event_peer(peer).await;
        }
    }))
    .await;
}

fn fan_in_remote_live_events<'a, P, S>(
    peers: &'a mut [PeerLiveEventCursor<P>],
    filter: &'a ListenNotificationFilter,
    tx: &'a mpsc::Sender<Result<Bytes, StdError>>,
    sink: &'a mut S,
) -> BoxFuture<'a, bool>
where
    P: RemoteLiveEventSource,
    S: ListenNotificationSink,
{
    Box::pin(async move {
        // Retry cursors whose initial subscription prime failed, concurrently so one
        // slow peer does not stall local draining or the other peers, and report one
        // gap when the deferred prime completes.
        if peers.iter().any(|peer| !peer.state.primed) {
            if !sink.sink_allowed().await {
                return false;
            }
            prime_remote_live_event_peers_concurrently(peers).await;
            for peer in peers.iter_mut() {
                if peer.state.take_deferred_prime_gap() {
                    warn!(
                        event = EVENT_ADMIN_ROUTER_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                        source = "remote_peer",
                        peer = %peer.client.peer_label(),
                        previous_sequence = peer.state.next_sequence,
                        result = "peer_prime_resumed_gap",
                        "admin router state"
                    );
                    if !sink.sink_send(tx, serialize_listen_notification_gap(None)).await {
                        return false;
                    }
                }
            }
        }

        for peer in peers.iter_mut() {
            if !peer.state.primed {
                continue;
            }
            let mut reset_retries = 0_u8;
            let mut fetched_pages = 0_usize;
            loop {
                if !sink.sink_allowed().await {
                    return false;
                }
                if fetched_pages >= LISTEN_NOTIFICATION_PEER_MAX_PAGES_PER_TICK {
                    warn!(
                        event = EVENT_ADMIN_ROUTER_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                        source = "remote_peer",
                        peer = %peer.client.peer_label(),
                        previous_sequence = peer.state.next_sequence,
                        fetched_pages,
                        result = "peer_tick_page_limit",
                        "admin router state"
                    );
                    break;
                }
                fetched_pages += 1;
                let batch = match tokio::time::timeout(
                    LISTEN_NOTIFICATION_PEER_RPC_TIMEOUT,
                    peer.client.fetch_live_events(peer.state.poll_query(filter)),
                )
                .await
                {
                    Ok(Ok(batch)) => batch,
                    Ok(Err(err)) => {
                        warn!(
                            event = EVENT_ADMIN_ROUTER_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                            peer = %peer.client.peer_label(),
                            result = "peer_fetch_failed",
                            error = %err,
                            "admin router state"
                        );
                        break;
                    }
                    Err(_) => {
                        warn!(
                            event = EVENT_ADMIN_ROUTER_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                            peer = %peer.client.peer_label(),
                            result = "peer_fetch_timeout",
                            error = "timeout",
                            "admin router state"
                        );
                        break;
                    }
                };

                let previous_sequence = peer.state.next_sequence;
                let outcome = peer.state.apply_batch(&batch);
                if outcome.emit_gap {
                    warn!(
                        event = EVENT_ADMIN_ROUTER_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                        source = "remote_peer",
                        peer = %peer.client.peer_label(),
                        previous_sequence,
                        next_sequence = peer.state.next_sequence,
                        reset = outcome.reset,
                        result = "peer_history_gap",
                        "admin router state"
                    );
                    if !sink.sink_send(tx, serialize_listen_notification_gap(None)).await {
                        return false;
                    }
                }

                if outcome.deliver_events && !batch.events.is_empty() {
                    match deserialize_peer_live_events(&batch.events) {
                        Ok(events) => {
                            for event in events {
                                if !event_matches_listen_notification(&event, filter) {
                                    continue;
                                }
                                match serialize_listen_notification_event(&event) {
                                    Ok(serialized) => {
                                        if !sink.sink_send(tx, serialized).await {
                                            return false;
                                        }
                                    }
                                    Err(err) => {
                                        warn!(
                                            event = EVENT_ADMIN_ROUTER_STATE,
                                            component = LOG_COMPONENT_ADMIN,
                                            subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                                            source = "remote_peer",
                                            peer = %peer.client.peer_label(),
                                            result = "event_serialize_failed",
                                            error = %err,
                                            "admin router state"
                                        );
                                    }
                                }
                            }
                        }
                        Err(err) => {
                            warn!(
                                event = EVENT_ADMIN_ROUTER_STATE,
                                component = LOG_COMPONENT_ADMIN,
                                subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                                peer = %peer.client.peer_label(),
                                result = "peer_decode_failed",
                                error = %err,
                                "admin router state"
                            );
                        }
                    }
                }

                if outcome.reset {
                    reset_retries = reset_retries.saturating_add(1);
                    if reset_retries > LISTEN_NOTIFICATION_PEER_MAX_RESET_RETRIES {
                        warn!(
                            event = EVENT_ADMIN_ROUTER_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                            source = "remote_peer",
                            peer = %peer.client.peer_label(),
                            previous_sequence,
                            occurrences = reset_retries,
                            result = "peer_reset_limit",
                            "admin router state"
                        );
                        break;
                    }
                }
                if outcome.retry_from_start {
                    continue;
                }

                if !batch.truncated {
                    break;
                }
                if !outcome.reset && peer.state.next_sequence == previous_sequence {
                    warn!(
                        event = EVENT_ADMIN_ROUTER_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                        peer = %peer.client.peer_label(),
                        previous_sequence,
                        result = "peer_history_stalled",
                        "admin router state"
                    );
                    break;
                }
            }
        }

        true
    })
}

async fn build_listen_notification_response(
    uri: &Uri,
    bucket: Option<&str>,
    authorization: ListenNotificationAuthorization,
) -> S3Result<AdminResponse> {
    build_listen_notification_response_with_admission(uri, bucket, authorization, &LISTEN_NOTIFICATION_ADMISSION).await
}

async fn build_listen_notification_response_with_admission(
    uri: &Uri,
    bucket: Option<&str>,
    mut authorization: ListenNotificationAuthorization,
    admission: &'static ListenNotificationAdmission,
) -> S3Result<AdminResponse> {
    let (interval_duration, payload) = listen_notification_keepalive_plan(uri)?;
    if interval_duration.is_zero() {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "ping query parameter must be greater than zero",
        ));
    }
    let filter = parse_listen_notification_filter(uri, bucket)?;
    let listener_permit = admission.try_acquire(&authorization.principal)?;
    let mut live_events = notification_system().map(|system| system.subscribe_live_events());
    let mut peer_live_events = list_remote_live_event_peers();

    // Prime every remote peer concurrently before returning 200 OK so a write
    // that arrives immediately after the response is never swallowed by a later
    // head-only prime adopting a post-subscription cursor.
    if !peer_live_events.is_empty() {
        if !authorization.still_allowed().await {
            return Err(S3Error::with_message(S3ErrorCode::AccessDenied, "subscription authorization revoked"));
        }
        prime_remote_live_event_peers_concurrently(&mut peer_live_events).await;
    }

    let (tx, rx) = mpsc::channel(16);
    let body = Body::from_stream(ReceiverStream::new(rx));

    spawn_traced(async move {
        let _listener_permit = listener_permit;
        let mut authorization_ticker = tokio::time::interval(LISTEN_AUTH_REFRESH_INTERVAL);
        let mut ticker = tokio::time::interval(interval_duration);
        let mut peer_ticker = tokio::time::interval(LISTEN_NOTIFICATION_PEER_POLL_INTERVAL);
        // Skip the immediate first tick so behavior starts after interval duration.
        ticker.tick().await;
        peer_ticker.tick().await;
        if !peer_live_events.is_empty() {
            // The peers were primed before the response was returned; poll any
            // unprimed peer (deferred prime after a failure) and the primed peers
            // immediately so the first event tick does not wait for peer_ticker.
            let primed = tokio::select! {
                biased;
                _ = tx.closed() => false,
                result = fan_in_remote_live_events(&mut peer_live_events, &filter, &tx, &mut authorization) => result,
            };
            if !primed {
                return;
            }
        }
        loop {
            if let Some(events_rx) = live_events.as_mut() {
                tokio::select! {
                    _ = tx.closed() => break,
                    _ = authorization_ticker.tick() => {
                        if !authorization.still_allowed_until_closed(&tx).await { break; }
                    },
                    _ = ticker.tick() => {
                        if !authorization.send(&tx, payload.clone()).await {
                            break;
                        }
                    }
                    event = events_rx.recv() => {
                        match event {
                            Ok(event) => {
                                if !event_matches_listen_notification(&event, &filter) {
                                    continue;
                                }
                                match serialize_listen_notification_event(&event) {
                                    Ok(serialized) => {
                                        if !authorization.send(&tx, serialized).await {
                                            break;
                                        }
                                    }
                                    Err(err) => {
                                        warn!(
                                            event = EVENT_ADMIN_ROUTER_STATE,
                                            component = LOG_COMPONENT_ADMIN,
                                            subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                                            source = "local_stream",
                                            result = "event_serialize_failed",
                                            error = %err,
                                            "admin router state"
                                        );
                                    }
                                }
                            }
                            Err(broadcast::error::RecvError::Lagged(skipped)) => {
                                warn!(
                                    event = EVENT_ADMIN_ROUTER_STATE,
                                    component = LOG_COMPONENT_ADMIN,
                                    subsystem = LOG_SUBSYSTEM_LIVE_EVENTS,
                                    result = "stream_lagged",
                                    skipped,
                                    "admin router state"
                                );
                                if !authorization.send(&tx, serialize_listen_notification_gap(Some(skipped))).await {
                                    break;
                                }
                            }
                            Err(broadcast::error::RecvError::Closed) => break,
                        }
                    }
                    _ = peer_ticker.tick(), if !peer_live_events.is_empty() => {
                        if !tokio::select! {
                            biased;
                            _ = tx.closed() => false,
                            result = fan_in_remote_live_events(&mut peer_live_events, &filter, &tx, &mut authorization) => result,
                        } {
                            break;
                        }
                    }
                }
            } else {
                tokio::select! {
                    _ = tx.closed() => break,
                    _ = authorization_ticker.tick() => {
                        if !authorization.still_allowed_until_closed(&tx).await { break; }
                    },
                    _ = ticker.tick() => {
                        if !authorization.send(&tx, payload.clone()).await {
                            break;
                        }
                    }
                    _ = peer_ticker.tick(), if !peer_live_events.is_empty() => {
                        if !tokio::select! {
                            biased;
                            _ = tx.closed() => false,
                            result = fan_in_remote_live_events(&mut peer_live_events, &filter, &tx, &mut authorization) => result,
                        } {
                            break;
                        }
                    }
                }
            }
        }
    });

    let mut headers = HeaderMap::new();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("text/event-stream"));
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers.insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(AdminResponse::with_headers(StatusCode::OK, body, headers))
}
