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
use rustfs_utils::http::metadata_compat;
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep_until};
use tracing::warn;
use uuid::Uuid;

use super::tier_mutation_intent::{
    TierMutationIntent, TierMutationIntentKind, tier_coordinator_mutation_intent_record_object_name,
};
use crate::{
    config::com::{read_config_preserve_empty_with_metadata_opts, save_config_with_opts_quiet},
    disk::RUSTFS_META_BUCKET,
    error::{Error, Result},
    object_api::{ObjectInfo, ObjectOptions, WriteCompletion},
    storage_api_contracts::{
        list::{ListOperations, StorageListObjectsV2Info},
        object::{EcstoreObjectIO, EcstoreObjectOperations, HTTPPreconditions},
    },
};

const CONTROL_PREFIX: &str = "tier/controls/";
const CONTROL_PAGE_SIZE: i32 = 128;
const CONFIG_REVISION: &str = "tier-proof-config-revision";
const IDLE_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const CONTROL_RETENTION_NANOS: i64 = 20 * 60 * 1_000_000_000;
const EVENT_TIER_PROOF_STATUS_RETENTION: &str = "tier_proof_status_retention";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_TIER: &str = "tier";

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
    /// Stable identity of the reference check, including after the tier is removed.
    pub fn mutation_id(&self) -> Uuid {
        self.mutation_id
    }

    /// Durable phase, independent of transient scan counters and idle time.
    pub fn phase(&self) -> &'static str {
        match self.state {
            ProofState::Scanning => "SCANNING",
            ProofState::Cancelling => "CANCELLING",
            ProofState::TimingOut => "TIMING_OUT",
            ProofState::Committing => "COMMITTING",
            ProofState::Aborting => "ABORTING",
            ProofState::CancelCleanupPending => "CANCEL_CLEANUP_PENDING",
            ProofState::TimeoutCleanupPending => "TIMEOUT_CLEANUP_PENDING",
            ProofState::Cancelled => "CANCELLED",
            ProofState::TimedOut => "TIMED_OUT",
            ProofState::Committed => "COMMITTED",
            ProofState::Aborted => "ABORTED",
        }
    }

    /// The intent and observed counters are diagnostic only, not a decision revision.
    pub fn scan_progress(&self) -> (&'static str, u64, u64) {
        let kind = match self.kind {
            TierMutationIntentKind::Add => "ADD",
            TierMutationIntentKind::Edit => "EDIT",
            TierMutationIntentKind::Remove => "REMOVE",
            TierMutationIntentKind::Clear => "CLEAR",
        };
        (kind, self.progress_seq, self.idle_millis)
    }

    /// Returns whether cancellation has been accepted and is still being processed.
    pub fn is_cancelling(&self) -> bool {
        matches!(self.state, ProofState::Cancelling | ProofState::CancelCleanupPending)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ProofControl {
    intent: TierMutationIntent,
    // Stored atomically in object metadata. Existing nodes strictly decode
    // this JSON and may drop the metadata when they update a control.
    #[serde(skip)]
    pub(super) config_revision: Option<[u8; 32]>,
    pub(super) state: ProofState,
    seq: u64,
    idle_ms: u64,
    finished_at: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cleanup_confirmed_at_unix_nanos: Option<i64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct CleanupTarget<'a> {
    pub tier: &'a str,
    pub etag: &'a str,
    pub revision: [u8; 32],
    pub backend: [u8; 32],
}

fn config_revision(metadata: &HashMap<String, String>) -> Option<[u8; 32]> {
    let encoded = metadata_compat::get_consistent_str(metadata, CONFIG_REVISION)?;
    if encoded.len() != 64
        || ![
            metadata_compat::RUSTFS_INTERNAL_PREFIX,
            metadata_compat::MINIO_INTERNAL_PREFIX,
        ]
        .into_iter()
        .all(|prefix| metadata.keys().any(|key| key.strip_prefix(prefix) == Some(CONFIG_REVISION)))
    {
        return None;
    }
    let mut revision = [0; 32];
    faster_hex::hex_decode(encoded.as_bytes(), &mut revision).ok()?;
    Some(revision)
}

impl ProofControl {
    pub(super) fn new(intent: &TierMutationIntent) -> Self {
        Self {
            intent: intent.clone(),
            config_revision: None,
            state: ProofState::Scanning,
            seq: 0,
            idle_ms: 0,
            finished_at: None,
            cleanup_confirmed_at_unix_nanos: None,
        }
    }

    pub(super) fn matches(&self, intent: &TierMutationIntent) -> bool {
        self.intent.same_identity_as(intent)
    }

    pub(super) fn has_tier(&self, tier: &str) -> bool {
        self.intent.affected_targets.iter().any(|target| target.tier_name == tier)
    }

    pub(super) fn failed_target<'a>(&'a self, tier: &'a str) -> Option<CleanupTarget<'a>> {
        if !matches!(self.status_state(), ProofState::Aborted | ProofState::TimedOut) {
            return None;
        }
        let target = self.intent.affected_targets.iter().find(|target| target.tier_name == tier)?;
        Some(CleanupTarget {
            tier,
            etag: self.intent.old_config_etag.as_deref()?,
            revision: self.config_revision?,
            backend: target.old_backend_identity?,
        })
    }

    /// Only a complete, unambiguous page can identify a retry. UUID ordering
    /// is not a chronology, and a partial page cannot establish uniqueness.
    pub(super) async fn find_cleanup<S>(api: Arc<S>, target: CleanupTarget<'_>) -> Option<TierProofStatus>
    where
        S: EcstoreObjectIO + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        let list = api
            .clone()
            .list_objects_v2(RUSTFS_META_BUCKET, CONTROL_PREFIX, None, None, CONTROL_PAGE_SIZE, false, None, false)
            .await
            .ok()?;
        if list.is_truncated
            || list.next_continuation_token.is_some()
            || !list.prefixes.is_empty()
            || list.objects.len() > CONTROL_PAGE_SIZE as usize
        {
            return None;
        }
        let mut selected = None;
        for object in list.objects {
            let id = Uuid::parse_str(object.name.strip_prefix(CONTROL_PREFIX)?.strip_suffix(".json")?).ok()?;
            if object.name != Self::path(id) {
                return None;
            }
            let (record, _) = Self::read(api.clone(), id).await.ok()??;
            if !record.has_tier(target.tier) {
                continue;
            }
            let state = record.status_state();
            if state.active() {
                return None;
            }
            if matches!(state, ProofState::Aborted | ProofState::TimedOut) && record.failed_target(target.tier)? == target {
                if selected.is_some() {
                    return None;
                }
                selected = Some(record.status(target.tier));
            }
        }
        selected
    }

    pub(super) fn status_state(&self) -> ProofState {
        match (self.state, self.cleanup_confirmed_at_unix_nanos) {
            (ProofState::Cancelled, None) => ProofState::CancelCleanupPending,
            (ProofState::TimedOut, None) => ProofState::TimeoutCleanupPending,
            (ProofState::Aborted, None) => ProofState::Aborting,
            (state, _) => state,
        }
    }

    pub(super) fn status(&self, tier: &str) -> TierProofStatus {
        let state = self.status_state();
        let (progress_seq, idle_millis) = if state.active() {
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
            state,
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
        let (data, info) =
            match read_config_preserve_empty_with_metadata_opts(api, &Self::path(id), &ObjectOptions::default()).await {
                Ok(current) => current,
                Err(Error::ConfigNotFound) => return Ok(None),
                Err(error) => return Err(error),
            };
        let mut record: Self = serde_json::from_slice(&data).map_err(|err| Error::other(err.to_string()))?;
        record.config_revision = config_revision(&info.user_defined);
        record.intent.validate().map_err(|err| Error::other(err.to_string()))?;
        if record.intent.mutation_id != id
            || record.finished_at.is_some() == record.state.active()
            || record.cleanup_confirmed_at_unix_nanos.is_some_and(|at| {
                record.state.active()
                    || at <= 0
                    || record
                        .finished_at
                        .is_some_and(|finished| at < finished.saturating_mul(1_000_000_000))
            })
        {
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
        let mut user_defined = HashMap::new();
        if let Some(revision) = self.config_revision {
            metadata_compat::insert_str(&mut user_defined, CONFIG_REVISION, faster_hex::hex_string(&revision));
        }
        save_config_with_opts_quiet(
            api,
            &Self::path(self.intent.mutation_id),
            serde_json::to_vec(self).map_err(|err| Error::other(err.to_string()))?,
            &ObjectOptions {
                max_parity: true,
                user_defined,
                write_completion: WriteCompletion::TailDrained,
                http_preconditions: Some(http_preconditions),
                ..Default::default()
            },
        )
        .await
    }

    /// Records the start of retention after coordinator cleanup is visible.
    /// The collector retries the observation if the owner crashes after deleting
    /// the coordinator or cannot persist the confirmation.
    pub(super) async fn record_coordinator_cleanup<S>(api: Arc<S>, intent: &TierMutationIntent) -> Result<()>
    where
        S: EcstoreObjectIO + EcstoreObjectOperations,
    {
        if let Some((record, etag)) = Self::read(api.clone(), intent.mutation_id).await?
            && record.matches(intent)
            && !record.state.active()
            && record.cleanup_confirmed_at_unix_nanos.is_none()
        {
            record.confirm_coordinator_cleanup(api, etag, utc_now_unix_nanos).await?;
        }
        Ok(())
    }

    async fn confirm_coordinator_cleanup<S>(mut self, api: Arc<S>, etag: String, clock: impl FnOnce() -> i64 + Send) -> Result<()>
    where
        S: EcstoreObjectIO + EcstoreObjectOperations,
    {
        let Some(finished_at) = self.finished_at else {
            return Ok(());
        };
        let name = tier_coordinator_mutation_intent_record_object_name(self.intent.mutation_id)
            .map_err(|err| Error::other(err.to_string()))?;
        // Stat distinguishes an absent coordinator from an empty or malformed
        // coordinator payload. A quorum error cannot prove cleanup.
        match api
            .get_object_info(RUSTFS_META_BUCKET, &name, &ObjectOptions::default())
            .await
        {
            Ok(_) => return Ok(()),
            Err(Error::FileNotFound | Error::ObjectNotFound(_, _)) => {}
            Err(err) => return Err(err),
        }
        self.cleanup_confirmed_at_unix_nanos = Some(clock().max(finished_at.saturating_mul(1_000_000_000)));
        match self.save(api, Some(etag)).await {
            Ok(()) | Err(Error::PreconditionFailed) => Ok(()),
            Err(err) => Err(err),
        }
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
                record.cleanup_confirmed_at_unix_nanos = None;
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

fn utc_now_unix_nanos() -> i64 {
    i64::try_from(time::OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(i64::MAX)
}

pub(super) async fn collect_terminal_proofs<S>(api: Arc<S>, marker: Option<String>) -> Result<Option<String>>
where
    S: EcstoreObjectIO
        + EcstoreObjectOperations
        + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
{
    collect_terminal_proofs_with_clock(api, marker, utc_now_unix_nanos).await
}

pub(super) async fn collect_terminal_proofs_with_clock<S>(
    api: Arc<S>,
    marker: Option<String>,
    clock: impl Fn() -> i64 + Copy + Send,
) -> Result<Option<String>>
where
    S: EcstoreObjectIO
        + EcstoreObjectOperations
        + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
{
    let list = api
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, CONTROL_PREFIX, marker, None, CONTROL_PAGE_SIZE, false, None, false)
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
        if collect_terminal_proof(api.clone(), id, clock).await.is_err() {
            warn!(
                event = EVENT_TIER_PROOF_STATUS_RETENTION,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_TIER,
                result = "entry_failed",
                mutation_id = %id,
                "Tier proof status collection entry failed"
            );
        }
    }
    Ok(list.next_continuation_token)
}

async fn collect_terminal_proof<S>(api: Arc<S>, id: Uuid, clock: impl Fn() -> i64 + Send) -> Result<()>
where
    S: EcstoreObjectIO + EcstoreObjectOperations,
{
    let Some((record, etag)) = ProofControl::read(api.clone(), id).await? else {
        return Ok(());
    };
    if record.state.active() {
        return Ok(());
    }
    let Some(cleaned_at) = record.cleanup_confirmed_at_unix_nanos else {
        return record.confirm_coordinator_cleanup(api, etag, clock).await;
    };
    if cleaned_at > clock().saturating_sub(CONTROL_RETENTION_NANOS) {
        return Ok(());
    }
    match api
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
        .await
    {
        Ok(_) | Err(Error::PreconditionFailed | Error::FileNotFound | Error::ObjectNotFound(_, _)) => Ok(()),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    proptest::proptest! {
        #[test]
        fn tier_cleanup_requires_both_valid_config_revision_aliases(
            encoded in proptest::prop_oneof!["[0-9a-f]{64}", "[0-9a-f]{63,65}", ".{0,96}"]
        ) {
            let mut metadata = HashMap::new();
            metadata_compat::insert_str(&mut metadata, CONFIG_REVISION, encoded.clone());
            let expected = encoded.len() == 64 && encoded.bytes().all(|b| b.is_ascii_hexdigit());
            proptest::prop_assert_eq!(config_revision(&metadata).is_some(), expected);
            let canonical = metadata_compat::internal_key_rustfs(CONFIG_REVISION);
            metadata.remove(&canonical);
            proptest::prop_assert!(config_revision(&metadata).is_none());
            metadata.insert(canonical, if encoded == "0".repeat(64) { "1".repeat(64) } else { "0".repeat(64) });
            proptest::prop_assert!(config_revision(&metadata).is_none());
        }
    }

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
