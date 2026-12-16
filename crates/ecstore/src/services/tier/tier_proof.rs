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

use std::{
    collections::HashMap,
    sync::{Arc, LazyLock, Mutex, Weak},
    time::Duration,
};

use futures::FutureExt;
use http::StatusCode;
use rustfs_s3_client::admin_handler_utils::AdminError;
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep_until};
use uuid::Uuid;

use super::tier_mutation_intent::{TierMutationIntent, TierMutationIntentKind};
use crate::{
    config::com::{read_config_with_metadata, save_config_with_opts_quiet},
    disk::RUSTFS_META_BUCKET,
    error::{Error, Result},
    object_api::{ObjectOptions, WriteCompletion},
    storage_api_contracts::{
        list::ListOperations,
        object::{EcstoreObjectIO, HTTPPreconditions, ObjectOperations},
    },
};

const CONTROL_PREFIX: &str = "tier/controls/";
const IDLE_TIMEOUT: Duration = Duration::from_secs(15 * 60);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum ProofState {
    Scanning,
    Cancelling,
    TimingOut,
    Committing,
    Aborting,
    CancelCleanupPending,
    TimeoutCleanupPending,
    Cancelled,
    TimedOut,
    Committed,
    Aborted,
}

impl ProofState {
    pub(super) fn active(self) -> bool {
        !matches!(self, Self::Cancelled | Self::TimedOut | Self::Committed | Self::Aborted)
    }

    pub(super) fn exit_error(self, id: Uuid) -> AdminError {
        match self {
            Self::Cancelled => AdminError::new("TierMutationCancelled", "Tier mutation was cancelled", StatusCode::CONFLICT),
            Self::TimedOut => AdminError::new(
                "TierProofStalled",
                "Tier reference scan made no progress for 15 minutes",
                StatusCode::GATEWAY_TIMEOUT,
            ),
            _ => AdminError::new(
                "TierMutationCleanupPending",
                &format!("Tier mutation {id} requires recovery"),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        }
    }

    pub(super) fn abort_terminal(self) -> Self {
        match self {
            Self::Cancelling | Self::CancelCleanupPending => Self::Cancelled,
            Self::TimingOut | Self::TimeoutCleanupPending => Self::TimedOut,
            _ => Self::Aborted,
        }
    }

    pub(super) fn cleanup_pending(self) -> Option<Self> {
        match self {
            Self::Cancelling => Some(Self::CancelCleanupPending),
            Self::TimingOut => Some(Self::TimeoutCleanupPending),
            _ => None,
        }
    }

    pub(super) fn abort_requested(self) -> bool {
        matches!(
            self,
            Self::Cancelling | Self::TimingOut | Self::Aborting | Self::CancelCleanupPending | Self::TimeoutCleanupPending
        )
    }
}

/// Administrative view of one reference proof and its durable decision.
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TierProofStatus {
    mutation_id: Uuid,
    tier: String,
    kind: TierMutationIntentKind,
    state: ProofState,
    progress_seq: u64,
    idle_millis: u64,
}

impl TierProofStatus {
    /// Returns whether cancellation has been accepted and is still being processed.
    pub fn is_cancelling(&self) -> bool {
        matches!(self.state, ProofState::Cancelling | ProofState::CancelCleanupPending)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProofControl {
    intent: TierMutationIntent,
    pub(super) state: ProofState,
    seq: u64,
    idle_ms: u64,
    finished_at: Option<i64>,
}

impl ProofControl {
    pub(super) fn new(intent: &TierMutationIntent) -> Self {
        Self {
            intent: intent.clone(),
            state: ProofState::Scanning,
            seq: 0,
            idle_ms: 0,
            finished_at: None,
        }
    }

    pub(super) fn matches(&self, intent: &TierMutationIntent) -> bool {
        self.intent.same_identity_as(intent)
    }

    pub(super) fn has_tier(&self, tier: &str) -> bool {
        self.intent.affected_targets.iter().any(|target| target.tier_name == tier)
    }

    pub(super) fn status(&self, tier: &str) -> TierProofStatus {
        let (progress_seq, idle_millis) = if self.state == ProofState::Scanning {
            let registered = LIVE_PROGRESS
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .get(&self.intent.mutation_id)
                .and_then(Weak::upgrade);
            registered.map_or((self.seq, self.idle_ms), |progress| progress.snapshot())
        } else {
            (self.seq, self.idle_ms)
        };
        TierProofStatus {
            mutation_id: self.intent.mutation_id,
            tier: tier.to_owned(),
            kind: self.intent.kind,
            state: self.state,
            progress_seq,
            idle_millis,
        }
    }

    pub(super) fn set_snapshot(&mut self, (seq, idle_ms): (u64, u64)) {
        self.seq = seq;
        self.idle_ms = idle_ms;
    }

    fn path(id: Uuid) -> String {
        format!("{CONTROL_PREFIX}{id}.json")
    }

    pub(super) async fn read<S: EcstoreObjectIO>(api: Arc<S>, id: Uuid) -> Result<Option<(Self, String)>> {
        let (data, info) = match read_config_with_metadata(api, &Self::path(id), &ObjectOptions::default()).await {
            Ok(current) => current,
            Err(Error::ConfigNotFound) => return Ok(None),
            Err(error) => return Err(error),
        };
        let record: Self = serde_json::from_slice(&data).map_err(|err| Error::other(err.to_string()))?;
        record.intent.validate().map_err(|err| Error::other(err.to_string()))?;
        if record.intent.mutation_id != id || record.finished_at.is_some() == record.state.active() {
            return Err(Error::other("invalid tier proof control record"));
        }
        let etag = info
            .etag
            .filter(|etag| !etag.is_empty())
            .ok_or_else(|| Error::other("tier proof control record lacks an ETag"))?;
        Ok(Some((record, etag)))
    }

    pub(super) async fn save<S: EcstoreObjectIO>(&self, api: Arc<S>, etag: Option<String>) -> Result<()> {
        let http_preconditions = if let Some(etag) = etag {
            HTTPPreconditions {
                if_match: Some(etag),
                ..Default::default()
            }
        } else {
            HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            }
        };
        save_config_with_opts_quiet(
            api,
            &Self::path(self.intent.mutation_id),
            serde_json::to_vec(self).map_err(|err| Error::other(err.to_string()))?,
            &ObjectOptions {
                max_parity: true,
                write_completion: WriteCompletion::TailDrained,
                http_preconditions: Some(http_preconditions),
                ..Default::default()
            },
        )
        .await
    }

    // All three decisions compete on the same record and ETag.
    pub(super) fn change<'a, S: EcstoreObjectIO>(
        api: Arc<S>,
        id: Uuid,
        decide: impl Fn(&Self) -> Option<ProofState> + Send + 'a,
        snapshot: Option<(u64, u64)>,
    ) -> futures::future::BoxFuture<'a, Result<Option<Self>>> {
        async move {
            for _ in 0..8 {
                let Some((mut record, etag)) = Self::read(api.clone(), id).await? else {
                    return Ok(None);
                };
                let Some(state) = decide(&record) else {
                    return Ok(Some(record));
                };
                record.state = state;
                if let Some((seq, idle_ms)) = snapshot {
                    record.seq = seq;
                    record.idle_ms = idle_ms;
                }
                record.finished_at = (!state.active()).then(|| time::OffsetDateTime::now_utc().unix_timestamp());
                match record.save(api.clone(), Some(etag)).await {
                    Ok(()) => return Ok(Some(record)),
                    Err(Error::PreconditionFailed) => continue,
                    Err(error) => return Err(error),
                }
            }
            Err(Error::PreconditionFailed)
        }
        .boxed()
    }
}

static LIVE_PROGRESS: LazyLock<Mutex<HashMap<Uuid, Weak<TierProofProgress>>>> = LazyLock::new(Default::default);

pub(super) struct TierProofProgress {
    id: Uuid,
    #[cfg(all(debug_assertions, feature = "e2e-test-hooks"))]
    kind: TierMutationIntentKind,
    clock: Mutex<ProofClock>,
}

struct ProofClock {
    last_progress: Instant,
    seq: u64,
    sealed_at: Option<Instant>,
}

impl TierProofProgress {
    pub(super) fn start(intent: &TierMutationIntent) -> Arc<Self> {
        let clock = ProofClock {
            last_progress: Instant::now(),
            seq: 0,
            sealed_at: None,
        };
        let progress = Arc::new(Self {
            id: intent.mutation_id,
            #[cfg(all(debug_assertions, feature = "e2e-test-hooks"))]
            kind: intent.kind,
            clock: Mutex::new(clock),
        });
        LIVE_PROGRESS
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .insert(intent.mutation_id, Arc::downgrade(&progress));
        progress
    }

    pub(super) fn advance(&self) {
        let mut clock = self.clock.lock().unwrap_or_else(|err| err.into_inner());
        let now = Instant::now();
        if clock.sealed_at.is_none() && now < clock.last_progress + IDLE_TIMEOUT {
            clock.last_progress = now;
            clock.seq += 1;
        }
    }

    fn deadline(&self) -> Instant {
        self.clock.lock().unwrap_or_else(|err| err.into_inner()).last_progress + IDLE_TIMEOUT
    }

    pub(super) fn seal(&self) -> bool {
        let mut clock = self.clock.lock().unwrap_or_else(|err| err.into_inner());
        let now = *clock.sealed_at.get_or_insert_with(Instant::now);
        now >= clock.last_progress + IDLE_TIMEOUT
    }

    pub(super) async fn stalled(&self) {
        loop {
            sleep_until(self.deadline()).await;
            let mut clock = self.clock.lock().unwrap_or_else(|err| err.into_inner());
            let now = Instant::now();
            if now >= clock.last_progress + IDLE_TIMEOUT {
                clock.sealed_at = Some(now);
                return;
            }
        }
    }

    pub(super) fn snapshot(&self) -> (u64, u64) {
        let clock = self.clock.lock().unwrap_or_else(|err| err.into_inner());
        let idle = clock
            .sealed_at
            .unwrap_or_else(Instant::now)
            .duration_since(clock.last_progress);
        (clock.seq, u64::try_from(idle.as_millis()).unwrap_or(u64::MAX))
    }

    #[cfg(all(debug_assertions, feature = "e2e-test-hooks"))]
    pub(super) fn sequence(&self) -> u64 {
        self.snapshot().0
    }

    #[cfg(all(debug_assertions, feature = "e2e-test-hooks"))]
    pub(super) fn mutation_id(&self) -> Uuid {
        self.id
    }

    #[cfg(all(debug_assertions, feature = "e2e-test-hooks"))]
    pub(super) fn kind(&self) -> TierMutationIntentKind {
        self.kind
    }
}

impl Drop for TierProofProgress {
    fn drop(&mut self) {
        LIVE_PROGRESS.lock().unwrap_or_else(|err| err.into_inner()).remove(&self.id);
    }
}

pub(super) async fn collect_terminal_proofs(api: Arc<crate::store::ECStore>, marker: Option<String>) -> Result<Option<String>> {
    const PAGE_SIZE: i32 = 128;
    let cutoff = time::OffsetDateTime::now_utc().unix_timestamp().saturating_sub(20 * 60);
    let list = api
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, CONTROL_PREFIX, marker, None, PAGE_SIZE, false, None, false)
        .await?;
    for object in list.objects {
        let Some(id) = object
            .name
            .strip_prefix(CONTROL_PREFIX)
            .and_then(|name| name.strip_suffix(".json"))
            .and_then(|name| Uuid::parse_str(name).ok())
        else {
            continue;
        };
        let Some((record, etag)) = ProofControl::read(api.clone(), id).await? else {
            continue;
        };
        if record.finished_at.is_none_or(|at| at > cutoff) {
            continue;
        }
        let result = api
            .delete_object(
                RUSTFS_META_BUCKET,
                &ProofControl::path(id),
                ObjectOptions {
                    http_preconditions: Some(HTTPPreconditions {
                        if_match: Some(etag),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await;
        match result {
            Ok(_) | Err(Error::PreconditionFailed | Error::FileNotFound | Error::ObjectNotFound(_, _)) => {}
            Err(error) => return Err(error),
        }
    }
    Ok(list.next_continuation_token)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn progress() -> TierProofProgress {
        TierProofProgress {
            id: Uuid::new_v4(),
            #[cfg(all(debug_assertions, feature = "e2e-test-hooks"))]
            kind: TierMutationIntentKind::Remove,
            clock: Mutex::new(ProofClock {
                last_progress: Instant::now(),
                seq: 0,
                sealed_at: None,
            }),
        }
    }

    #[tokio::test(start_paused = true)]
    async fn tier_proof_progress_restarts_idle_budget() {
        let proof = progress();
        tokio::time::advance(Duration::from_secs(899)).await;
        proof.advance();
        assert_eq!(proof.snapshot(), (1, 0));
        tokio::time::advance(Duration::from_secs(899)).await;
        assert_eq!(proof.snapshot(), (1, 899_000));
        assert!(futures::poll!(Box::pin(proof.stalled())).is_pending());

        tokio::time::advance(Duration::from_secs(1)).await;
        proof.stalled().await;
        assert_eq!(proof.snapshot(), (1, 900_000));
        proof.advance();
        assert_eq!(proof.snapshot(), (1, 900_000));
    }

    #[tokio::test(start_paused = true)]
    async fn tier_proof_cannot_complete_at_the_idle_deadline() {
        let proof = progress();
        tokio::time::advance(IDLE_TIMEOUT).await;
        proof.advance();
        assert!(proof.seal());
        assert_eq!(proof.snapshot(), (0, 900_000));
    }
}
