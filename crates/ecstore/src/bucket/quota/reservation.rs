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

use super::QUOTA_RESERVATION_PROTOCOL_V2;
use crate::bucket::metadata_sys;
use crate::config::com::{CONFIG_PREFIX, read_config_no_lock, save_config_with_opts};
use crate::disk::RUSTFS_META_BUCKET;
use crate::disk::{DiskAPI, error::DiskError};
use crate::error::{Result, StorageError, is_err_object_not_found, is_err_version_not_found};
use crate::object_api::{ObjectInfo, ObjectLockConfigSnapshot, ObjectOptions, QuotaAdmission};
use crate::set_disk::{SetDisks, get_lock_acquire_timeout};
use crate::storage_api_contracts::list::{AuthoritativeListOperations as _, StorageWalkOptions};
use crate::storage_api_contracts::namespace::NamespaceLocking;
use crate::storage_api_contracts::{list::ListOperations as _, object::ObjectOperations};
use crate::store::ECStore;
use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt, stream};
use rustfs_lock::{LockType, NamespaceLockGuard};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, hash_map::Entry};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tracing::{Instrument, Span, warn};
use uuid::Uuid;

type ReapedV1Ledger = (Arc<NamespaceLockGuard>, Option<QuotaLedger>);

const QUOTA_LEDGER_FORMAT_VERSION: u8 = 1;
const RECONCILE_RETRY_SECONDS: i64 = 30;
const EVENT_QUOTA_RECONCILIATION: &str = "quota_reconciliation";
const MAX_ORPHANS_REAPED_PER_WRITE: usize = 64;
const MAX_ORPHAN_PROBES_PER_WRITE: usize = 128;
const ORPHAN_PROBE_CONCURRENCY: usize = 32;
const MAX_V1_LEDGER_BATCH: usize = 64;
const EVENT_QUOTA_LEDGER_SETTLEMENT: &str = "quota_ledger_settlement";
const EVENT_QUOTA_ADMISSION: &str = "quota_admission";
const EVENT_QUOTA_REPLICA_REPAIR: &str = "quota_replica_repair";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_QUOTA: &str = "quota";

const SHARDED_LEDGER_FORMAT_VERSION: u8 = 1;
const SHARDED_LEDGER_COUNT: u16 = 16;
const SHARD_CREDIT_LOOKAHEAD: usize = 4;
const SHARDED_BOOTSTRAP_GENERATION: u64 = 1;

#[cfg(any(test, feature = "test-util"))]
static FAIL_NEXT_LEDGER_SAVE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

// Lock order: caller-held destination object/upload, bucket metadata
// transaction (read), operation reservation, then quota ledger. Protocol v2
// uses allocator(read) -> shard(write); credit refill retains the operation
// guard and releases shard and allocator(read) before taking allocator(write). Orphan probes never
// hold allocator/shard guards while acquiring an operation lock.
// When Object Lock already holds the metadata transaction read lock, reuse
// that guard: reacquiring it behind a waiting metadata writer would deadlock.

#[cfg(not(any(test, feature = "test-util")))]
const ORPHAN_MIN_AGE_SECONDS: i64 = 30;
#[cfg(any(test, feature = "test-util"))]
const ORPHAN_MIN_AGE_SECONDS: i64 = 0;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedReservation {
    object: String,
    old_size: u64,
    new_size: u64,
    created_at: i64,
    #[serde(default)]
    pool_index: Option<usize>,
    #[serde(default)]
    set_index: Option<usize>,
    #[serde(default)]
    commit_started: bool,
}

impl PersistedReservation {
    fn growth(&self) -> u64 {
        self.new_size.saturating_sub(self.old_size)
    }

    fn is_aged(&self, now: i64) -> bool {
        self.created_at > now || now.saturating_sub(self.created_at) >= ORPHAN_MIN_AGE_SECONDS
    }

    fn target(&self) -> Option<(usize, usize)> {
        self.pool_index.zip(self.set_index)
    }

    fn matches_expected(&self, expected: &Self) -> bool {
        self.object == expected.object && self.old_size == expected.old_size && self.new_size == expected.new_size
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct QuotaLedger {
    version: u8,
    bucket_incarnation: Uuid,
    quota_revision_unix_nanos: i128,
    /// Changes on every durable write, including zero-growth reservations.
    /// Missing on an older writer's output, which invalidates a concurrent scan.
    #[serde(default)]
    writer_revision: Uuid,
    accounted_usage: u64,
    reservations: BTreeMap<Uuid, PersistedReservation>,
    #[serde(default)]
    reconcile_required: bool,
    #[serde(default)]
    reap_cursor: Option<Uuid>,
    /// Set while a recount that tolerates concurrent writes walks the bucket.
    /// An older writer drops it on save, which refuses that recount's result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    scan_seed: Option<Uuid>,
}

impl QuotaLedger {
    fn new(bucket_incarnation: Uuid, quota_revision: OffsetDateTime, accounted_usage: u64) -> Self {
        Self {
            version: QUOTA_LEDGER_FORMAT_VERSION,
            bucket_incarnation,
            quota_revision_unix_nanos: quota_revision.unix_timestamp_nanos(),
            writer_revision: Uuid::nil(),
            accounted_usage,
            reservations: BTreeMap::new(),
            reconcile_required: false,
            reap_cursor: None,
            scan_seed: None,
        }
    }

    fn matches(&self, bucket_incarnation: Uuid, quota_revision: OffsetDateTime) -> bool {
        self.bucket_incarnation == bucket_incarnation && self.quota_revision_unix_nanos == quota_revision.unix_timestamp_nanos()
    }

    fn pending_growth(&self) -> Result<u64> {
        self.reservations.values().try_fold(0_u64, |total, reservation| {
            total
                .checked_add(reservation.growth())
                .ok_or(StorageError::PartMissingOrCorrupt)
        })
    }

    fn settled_usage(&self) -> Result<u64> {
        self.accounted_usage
            .checked_sub(self.pending_growth()?)
            .ok_or(StorageError::PartMissingOrCorrupt)
    }

    fn admitted_usage(&self) -> Result<u64> {
        self.settled_usage()?;
        Ok(self.accounted_usage)
    }

    fn reserve(&mut self, operation_id: Uuid, reservation: PersistedReservation) -> Result<()> {
        self.accounted_usage = self
            .accounted_usage
            .checked_add(reservation.growth())
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        self.reservations.insert(operation_id, reservation);
        Ok(())
    }

    fn commit(&mut self, operation_id: Uuid, expected: &PersistedReservation) -> Result<()> {
        let Some(reservation) = self.reservations.get(&operation_id) else {
            return Err(StorageError::PartMissingOrCorrupt);
        };
        if !reservation.matches_expected(expected) {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        if reservation.new_size < reservation.old_size {
            self.reconcile_required = true;
        }
        self.reservations.remove(&operation_id);
        Ok(())
    }

    fn abort(&mut self, operation_id: Uuid, expected: &PersistedReservation) -> Result<()> {
        let Some(reservation) = self.reservations.get(&operation_id) else {
            return Ok(());
        };
        if !reservation.matches_expected(expected) {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        self.accounted_usage = self
            .accounted_usage
            .checked_sub(reservation.growth())
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        self.reservations.remove(&operation_id);
        Ok(())
    }

    fn mark_commit_started(&mut self, operation_id: Uuid, expected: &PersistedReservation) -> Result<()> {
        let reservation = self
            .reservations
            .get_mut(&operation_id)
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        if !reservation.matches_expected(expected) {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        reservation.commit_started = true;
        Ok(())
    }

    fn reap_candidates(&self, now: i64) -> (Vec<Uuid>, Option<Uuid>) {
        reap_candidates(&self.reservations, self.reap_cursor, now)
    }
}

fn reap_candidates(
    reservations: &BTreeMap<Uuid, PersistedReservation>,
    cursor: Option<Uuid>,
    now: i64,
) -> (Vec<Uuid>, Option<Uuid>) {
    use std::ops::Bound::{Excluded, Unbounded};

    // Start strictly after the last probe, even if the cursor was reaped.
    // Wrap once so a short batch never visits a reservation twice.
    let suffix = reservations.range((cursor.map_or(Unbounded, Excluded), Unbounded));
    let prefix = cursor.into_iter().flat_map(|id| reservations.range(..=id));
    let candidates = suffix
        .chain(prefix)
        .filter(|(_, reservation)| reservation.is_aged(now))
        .take(MAX_ORPHAN_PROBES_PER_WRITE)
        .map(|(id, _)| *id)
        .collect::<Vec<_>>();
    let next_cursor = candidates.last().copied();
    (candidates, next_cursor)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct AllocatorGrant {
    shard_index: u16,
    amount: u64,
    #[serde(default)]
    initial_usage: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct QuotaAllocatorLedger {
    version: u8,
    bucket_incarnation: Uuid,
    quota_revision_unix_nanos: i128,
    quota_limit: u64,
    generation: u64,
    grants: BTreeMap<Uuid, AllocatorGrant>,
}

impl QuotaAllocatorLedger {
    fn new(bucket_incarnation: Uuid, quota_revision: OffsetDateTime, quota_limit: u64) -> Self {
        Self {
            version: SHARDED_LEDGER_FORMAT_VERSION,
            bucket_incarnation,
            quota_revision_unix_nanos: quota_revision.unix_timestamp_nanos(),
            quota_limit,
            generation: 0,
            grants: BTreeMap::new(),
        }
    }

    fn matches(&self, bucket_incarnation: Uuid, quota_revision: OffsetDateTime, quota_limit: u64) -> bool {
        self.bucket_incarnation == bucket_incarnation
            && self.quota_revision_unix_nanos == quota_revision.unix_timestamp_nanos()
            && self.quota_limit == quota_limit
    }

    fn grant_amounts(&self, shortfall: u64, amount: u64, available: u64) -> Vec<u64> {
        // Another shard can spend today's headroom before a large object shrinks.
        // Make above-quantum grants returnable without staging a replacement.
        // Keep the compact layout for ordinary refills.
        let quantum = self.quota_limit.div_ceil(u64::from(SHARDED_LEDGER_COUNT));
        let budget = if shortfall > quantum { amount } else { available };
        split_issued_grant_amounts(shortfall, amount, budget)
    }

    fn clear_initial_usage(&mut self, shard_index: u16) -> bool {
        let mut changed = false;
        for grant in self.grants.values_mut().filter(|grant| grant.shard_index == shard_index) {
            changed |= grant.initial_usage != 0;
            grant.initial_usage = 0;
        }
        changed
    }

    fn issued_bytes(&self) -> Result<u64> {
        self.grants.values().try_fold(0_u64, |total, grant| {
            total.checked_add(grant.amount).ok_or(StorageError::PartMissingOrCorrupt)
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
struct QuotaShardLedger {
    version: u8,
    bucket_incarnation: Uuid,
    quota_revision_unix_nanos: i128,
    shard_index: u16,
    allocator_generation: u64,
    accounted_usage: u64,
    // Changes even when an admission settles before a concurrent scan publishes.
    #[serde(default)]
    admission_revision: Uuid,
    grants: BTreeMap<Uuid, u64>,
    reservations: BTreeMap<Uuid, PersistedReservation>,
    #[serde(default)]
    reconcile_required: bool,
    #[serde(default)]
    reap_cursor: Option<Uuid>,
}

impl QuotaShardLedger {
    fn new(bucket_incarnation: Uuid, quota_revision: OffsetDateTime, shard_index: u16) -> Self {
        Self {
            version: SHARDED_LEDGER_FORMAT_VERSION,
            bucket_incarnation,
            quota_revision_unix_nanos: quota_revision.unix_timestamp_nanos(),
            shard_index,
            allocator_generation: 0,
            accounted_usage: 0,
            admission_revision: Uuid::nil(),
            grants: BTreeMap::new(),
            reservations: BTreeMap::new(),
            reconcile_required: false,
            reap_cursor: None,
        }
    }

    fn matches(&self, bucket_incarnation: Uuid, quota_revision: OffsetDateTime, shard_index: u16) -> bool {
        self.bucket_incarnation == bucket_incarnation
            && self.quota_revision_unix_nanos == quota_revision.unix_timestamp_nanos()
            && self.shard_index == shard_index
    }

    fn credit_limit(&self) -> Result<u64> {
        self.grants.values().try_fold(0_u64, |total, amount| {
            total.checked_add(*amount).ok_or(StorageError::PartMissingOrCorrupt)
        })
    }

    fn available_credit(&self) -> Result<u64> {
        self.credit_limit()?
            .checked_sub(self.accounted_usage)
            .ok_or(StorageError::PartMissingOrCorrupt)
    }

    fn adopt_grants(&mut self, allocator: &QuotaAllocatorLedger) -> Result<()> {
        for (grant_id, amount) in &self.grants {
            if allocator
                .grants
                .get(grant_id)
                .is_none_or(|grant| grant.shard_index != self.shard_index || grant.amount != *amount)
            {
                return Err(StorageError::PartMissingOrCorrupt);
            }
        }
        let expected = allocator
            .grants
            .iter()
            .filter(|(_, grant)| grant.shard_index == self.shard_index);
        if self.grants.is_empty() && self.accounted_usage == 0 {
            self.accounted_usage = expected.clone().try_fold(0_u64, |total, (_, grant)| {
                total
                    .checked_add(grant.initial_usage)
                    .ok_or(StorageError::PartMissingOrCorrupt)
            })?;
        }
        self.grants
            .extend(expected.map(|(&grant_id, grant)| (grant_id, grant.amount)));
        self.credit_limit()?
            .checked_sub(self.accounted_usage)
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        self.allocator_generation = allocator.generation;
        Ok(())
    }

    fn reserve(&mut self, operation_id: Uuid, reservation: PersistedReservation) -> Result<()> {
        self.accounted_usage = self
            .accounted_usage
            .checked_add(reservation.growth())
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        if self.accounted_usage > self.credit_limit()? {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        self.admission_revision = operation_id;
        self.reservations.insert(operation_id, reservation);
        Ok(())
    }

    fn commit(&mut self, operation_id: Uuid, expected: &PersistedReservation) -> Result<()> {
        let Some(reservation) = self.reservations.remove(&operation_id) else {
            return Err(StorageError::PartMissingOrCorrupt);
        };
        if !reservation.matches_expected(expected) {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        if reservation.new_size < reservation.old_size {
            self.reconcile_required = true;
        }
        Ok(())
    }

    fn abort(&mut self, operation_id: Uuid, expected: &PersistedReservation) -> Result<()> {
        let Some(reservation) = self.reservations.remove(&operation_id) else {
            return Ok(());
        };
        if !reservation.matches_expected(expected) {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        self.accounted_usage = self
            .accounted_usage
            .checked_sub(reservation.growth())
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        Ok(())
    }

    fn mark_commit_started(&mut self, operation_id: Uuid, expected: &PersistedReservation) -> Result<()> {
        let reservation = self
            .reservations
            .get_mut(&operation_id)
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        if !reservation.matches_expected(expected) {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        reservation.commit_started = true;
        Ok(())
    }

    fn reap_orphans<'a>(
        &'a mut self,
        store: &'a Arc<ECStore>,
        bucket: &'a str,
        guards: &'a [(Uuid, NamespaceLockGuard)],
        cursor: Option<Uuid>,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let mut removed = false;
            for (operation_id, guard) in guards {
                if guard.is_lock_lost() {
                    continue;
                }
                let Some(reservation) = self.reservations.get(operation_id).cloned() else {
                    continue;
                };
                if reservation.commit_started {
                    // Drain the old publication before a recount can release its credit.
                    fence_namespace_mutations(store, bucket, &reservation.object, reservation.target()).await?;
                    if guard.is_lock_lost() {
                        continue;
                    }
                    self.reservations.remove(operation_id);
                    self.reconcile_required = true;
                } else {
                    self.abort(*operation_id, &reservation)?;
                }
                removed = true;
            }
            let cursor_changed = cursor.is_some() && self.reap_cursor != cursor;
            if cursor.is_some() {
                self.reap_cursor = cursor;
            }
            Ok(removed || cursor_changed)
        })
    }

    fn reap_candidates(&self, now: i64) -> (Vec<Uuid>, Option<Uuid>) {
        reap_candidates(&self.reservations, self.reap_cursor, now)
    }
}

pub(crate) struct QuotaContext {
    store: Option<Arc<ECStore>>,
    bucket: String,
    object: String,
    ledger_object: String,
    bucket_incarnation: Option<Uuid>,
    quota_revision: Option<OffsetDateTime>,
    quota_limit: Option<u64>,
    reservation_protocol: Option<u32>,
    snapshot_admission: Option<QuotaAdmission>,
    legacy_data_movement: bool,
    plain_overwrite: bool,
    metadata_guard: Option<Arc<NamespaceLockGuard>>,
    pool_index: Option<usize>,
    set_index: Option<usize>,
}

impl QuotaContext {
    pub(crate) fn is_enforced(&self) -> bool {
        self.quota_limit.is_some()
    }

    pub(crate) fn reserve(self, old_size: u64, new_size: u64) -> BoxFuture<'static, Result<QuotaReservation>> {
        Box::pin(async move {
            let Some(quota_limit) = self.quota_limit else {
                return Ok(QuotaReservation::unlimited(self.metadata_guard));
            };
            if let Some(admission) = self.snapshot_admission {
                let growth = new_size.saturating_sub(old_size);
                if growth > admission.remaining() {
                    return Err(StorageError::QuotaExceeded {
                        current: admission.current_usage(),
                        limit: admission.quota_limit(),
                    });
                }
                return Ok(QuotaReservation::unlimited(self.metadata_guard));
            }
            if self.legacy_data_movement {
                if new_size > old_size {
                    return Err(StorageError::PartMissingOrCorrupt);
                }
                return Ok(QuotaReservation::unlimited(self.metadata_guard));
            }
            if self.reservation_protocol == Some(QUOTA_RESERVATION_PROTOCOL_V2) {
                return reserve_sharded(self, old_size, new_size).await;
            }
            // A same-size v1 write cannot change accounted usage. Admission,
            // the commit marker and settlement would each take the bucket's
            // single ledger lock for a write that adds no bytes; a
            // zero-growth overwrite can skip the ledger entirely.
            if new_size == old_size {
                return Ok(QuotaReservation::unlimited(self.metadata_guard));
            }
            let store = self.store.ok_or(StorageError::PartMissingOrCorrupt)?;
            let bucket_incarnation = self.bucket_incarnation.ok_or(StorageError::PartMissingOrCorrupt)?;
            let quota_revision = self.quota_revision.ok_or(StorageError::PartMissingOrCorrupt)?;
            let operation_id = Uuid::new_v4();
            let operation_lock_object = operation_lock_object(&self.ledger_object, operation_id);
            let operation_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &operation_lock_object).await?;
            let operation_guard = operation_lock.get_write_lock(get_lock_acquire_timeout()).await?;
            let reservation = PersistedReservation {
                object: self.object,
                old_size,
                new_size,
                created_at: OffsetDateTime::now_utc().unix_timestamp(),
                pool_index: self.pool_index,
                set_index: self.set_index,
                commit_started: false,
            };
            let data = Arc::new(LedgerReservationData {
                store,
                bucket: self.bucket,
                ledger_object: self.ledger_object,
                operation_id,
                reservation,
                diagnostic_span: quota_diagnostic_span(),
                operation_guard,
            });
            let (reply, receiver) = oneshot::channel();
            enqueue_v1_ledger_request(
                data,
                V1LedgerCommand::Admit {
                    quota_limit,
                    bucket_incarnation,
                    quota_revision,
                    reply,
                },
                self.metadata_guard,
                get_lock_acquire_timeout(),
            );
            receiver
                .await
                .map_err(|err| StorageError::other_with_context("quota ledger reservation task failed", err))?
        })
    }
}

// Marker and settlement tasks can run outside the original request.
fn quota_diagnostic_span() -> Span {
    if crate::set_disk::is_object_lock_diag_enabled() {
        Span::current()
    } else {
        Span::none()
    }
}

fn reserve_sharded(context: QuotaContext, old_size: u64, new_size: u64) -> BoxFuture<'static, Result<QuotaReservation>> {
    Box::pin(async move {
        let quota_limit = context.quota_limit.ok_or(StorageError::PartMissingOrCorrupt)?;
        let store = context.store.ok_or(StorageError::PartMissingOrCorrupt)?;
        let bucket_incarnation = context.bucket_incarnation.ok_or(StorageError::PartMissingOrCorrupt)?;
        let quota_revision = context.quota_revision.ok_or(StorageError::PartMissingOrCorrupt)?;
        let operation_id = Uuid::new_v4();
        let shard_index = shard_index(&context.object);
        let allocator_object = allocator_object(&context.ledger_object, bucket_incarnation, quota_revision);
        let shard_object = shard_object(&context.ledger_object, shard_index, bucket_incarnation, quota_revision);
        let growth = new_size.saturating_sub(old_size);
        let reservation = PersistedReservation {
            object: context.object,
            old_size,
            new_size,
            created_at: now_unix(),
            pool_index: context.pool_index,
            set_index: context.set_index,
            commit_started: false,
        };
        let metadata_guard = context.metadata_guard;
        let mut data = ShardedReservationData {
            diagnostic_span: quota_diagnostic_span(),
            ledger_unchanged: false,
            store: Arc::clone(&store),
            bucket: context.bucket,
            ledger_object: context.ledger_object,
            allocator_object,
            shard_object,
            shard_index,
            bucket_incarnation,
            quota_revision,
            quota_limit,
            operation_id,
            reservation,
        };
        let operation_lock_object = operation_lock_object(&data.shard_object, operation_id);
        let operation_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &operation_lock_object).await?;
        let timeout = get_lock_acquire_timeout();
        let operation_guard = operation_lock.get_write_lock(timeout).await?;

        // The operation lock stays held across the shared-to-exclusive allocator retry.
        let mut exclusive = false;
        let mut retried = false;
        let mut orphan_probe = None::<(Vec<_>, Option<_>)>;
        loop {
            let kind = if exclusive { LockType::Exclusive } else { LockType::Shared };
            let allocator_guard =
                Arc::new(lock_ledger(&store, &data.allocator_object, "quota_allocator_admission", kind, timeout).await?);
            check_allocator_lock(&allocator_guard, &data.allocator_object)?;
            let check_guards = |shard_guard: &NamespaceLockGuard| {
                if operation_guard.is_lock_lost()
                    || allocator_guard.is_lock_lost()
                    || shard_guard.is_lock_lost()
                    || metadata_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
                {
                    return Err(StorageError::namespace_lock_unavailable(
                        "quota_sharded_reservation",
                        &data.bucket,
                        &data.shard_object,
                    ));
                }
                Ok(())
            };
            if exclusive {
                fence_namespace_mutations(&store, RUSTFS_META_BUCKET, &data.allocator_object, None).await?;
            }
            let (mut allocator, missing) = match load_allocator_locked(Arc::clone(&store), &data.allocator_object).await {
                Ok(allocator) if allocator.matches(bucket_incarnation, quota_revision, quota_limit) => {
                    (allocator, MissingShard::Recover(&data.bucket))
                }
                Ok(allocator) if !allocator.grants.is_empty() => return Err(StorageError::PartMissingOrCorrupt),
                Ok(_) | Err(StorageError::ConfigNotFound) if exclusive => {
                    (bootstrap_sharded_allocator(&data, &allocator_guard).await?, MissingShard::FreshBootstrap)
                }
                Ok(_) | Err(StorageError::ConfigNotFound) => {
                    exclusive = true;
                    continue;
                }
                Err(err) => return Err(err),
            };
            let shard_guard =
                Arc::new(lock_ledger(&store, &data.shard_object, "quota_shard_admission", LockType::Exclusive, timeout).await?);
            check_guards(&shard_guard)?;
            let reaping = orphan_probe.is_some();
            if exclusive || reaping {
                fence_namespace_mutations(&store, RUSTFS_META_BUCKET, &data.shard_object, None).await?;
            }
            let (mut shard, shard_created) = load_current_shard_locked(
                Arc::clone(&store),
                &data.shard_object,
                bucket_incarnation,
                quota_revision,
                data.shard_index,
                missing,
                &allocator,
            )
            .await?;
            let mut reaped = false;
            if let Some((guards, cursor)) = &orphan_probe {
                reaped = shard.reap_orphans(&store, &data.bucket, guards, *cursor).await?;
                if reaped && shard.reservations.is_empty() && shard.reconcile_required {
                    reconcile_shard_exact(&store, &data.bucket, &mut shard).await?;
                }
            }
            let shortfall = growth.saturating_sub(shard.available_credit()?);
            if shortfall != 0 && !exclusive {
                if reaped {
                    check_guards(&shard_guard)?;
                    save_shard_locked(Arc::clone(&store), &data.shard_object, &shard, &shard_guard, &allocator_guard).await?;
                } else if !reaping {
                    let (candidates, cursor) = shard.reap_candidates(now_unix());
                    drop(shard_guard);
                    drop(allocator_guard);
                    #[cfg(test)]
                    tests::pause_before_allocator_refill(&data.bucket, &data.reservation.object).await;
                    if !candidates.is_empty() {
                        let guards =
                            probe_quota_operations(&store, &data.shard_object, candidates, Duration::from_millis(50)).await?;
                        orphan_probe = Some((guards, cursor));
                        continue;
                    }
                }
                orphan_probe = None;
                exclusive = true;
                continue;
            }

            if shortfall != 0 {
                if let Err(error) = refill_sharded_credit(
                    &data,
                    &mut allocator,
                    &mut shard,
                    shortfall,
                    shard_created,
                    &shard_guard,
                    &allocator_guard,
                )
                .boxed()
                .await
                {
                    if let StorageError::QuotaExceeded { current, .. } = error
                        && !retried
                        && growth <= quota_limit
                        && current > quota_limit - growth
                    {
                        // A denied write may see deleted bytes still charged. Keep its operation
                        // lock, but release the allocator and shard before requesting a recount.
                        drop(shard_guard);
                        drop(allocator_guard);
                        let (refunded, mut retry) = tokio::sync::watch::channel(());
                        let mut job =
                            ReconcileJob::new(Arc::clone(&store), data.bucket.clone(), bucket_incarnation, quota_revision);
                        job.sharded = Some(ShardedRecount {
                            limit: quota_limit,
                            metadata_guard: metadata_guard.as_ref().map(Arc::downgrade).unwrap_or_default(),
                            refunded,
                        });
                        job.schedule();
                        // A slow walk can finish independently. Retry at most once, always
                        // reloading the durable allocator and requester under fresh guards.
                        if matches!(tokio::time::timeout(get_lock_acquire_timeout(), retry.changed()).await, Ok(Ok(()))) {
                            retried = true;
                            continue;
                        }
                    }
                    return Err(error);
                }
                shard.adopt_grants(&allocator)?;
            }
            // Refill and reservation share the exclusive allocator and shard
            // guards, so a competing writer cannot spend the new grant first.
            if !exclusive && !reaping {
                fence_namespace_mutations(&store, RUSTFS_META_BUCKET, &data.shard_object, None).await?;
            }
            check_guards(&shard_guard)?;
            // A locked replacement of a live, unversioned key at the same logical
            // size leaves both its shard and every recount unchanged, even on abort.
            // Keep the operation and metadata guards and recheck before publication.
            data.ledger_unchanged = context.plain_overwrite
                && old_size != 0
                && old_size == new_size
                && !exclusive
                && !shard_created
                && !shard.admission_revision.is_nil()
                && !shard.reconcile_required
                && shard.reservations.is_empty()
                && shard.accounted_usage >= old_size;
            if !data.ledger_unchanged {
                shard.reserve(data.operation_id, data.reservation.clone())?;
                save_shard_locked(Arc::clone(&store), &data.shard_object, &shard, &shard_guard, &allocator_guard).await?;
            }
            return Ok(QuotaReservation {
                ledger: Some(ReservationLedgerData::Sharded(Arc::new(data))),
                shard_operation_guard: Some(operation_guard),
                metadata_guard,
                state: ReservationState::Pending,
            });
        }
    })
}

struct LedgerReservationData {
    store: Arc<ECStore>,
    bucket: String,
    ledger_object: String,
    operation_id: Uuid,
    reservation: PersistedReservation,
    diagnostic_span: Span,
    operation_guard: NamespaceLockGuard,
}

enum ReservationLedgerData {
    Single(Arc<LedgerReservationData>),
    Sharded(Arc<ShardedReservationData>),
}

struct ShardedReservationData {
    diagnostic_span: Span,
    ledger_unchanged: bool,
    store: Arc<ECStore>,
    bucket: String,
    ledger_object: String,
    allocator_object: String,
    shard_object: String,
    shard_index: u16,
    bucket_incarnation: Uuid,
    quota_revision: OffsetDateTime,
    quota_limit: u64,
    operation_id: Uuid,
    reservation: PersistedReservation,
}

impl ReservationLedgerData {
    fn bucket(&self) -> &str {
        match self {
            Self::Single(data) => &data.bucket,
            Self::Sharded(data) => &data.bucket,
        }
    }
}

pub(crate) struct QuotaReservation {
    ledger: Option<ReservationLedgerData>,
    shard_operation_guard: Option<NamespaceLockGuard>,
    metadata_guard: Option<Arc<NamespaceLockGuard>>,
    state: ReservationState,
}

#[derive(Clone, Copy)]
enum ReservationState {
    Pending,
    CommitStarted,
    Committed,
    FenceReleaseUncertain,
}

impl QuotaReservation {
    fn unlimited(metadata_guard: Option<Arc<NamespaceLockGuard>>) -> Self {
        Self {
            ledger: None,
            shard_operation_guard: None,
            metadata_guard,
            state: ReservationState::Pending,
        }
    }

    pub(crate) fn is_lock_lost(&self) -> bool {
        matches!(self.ledger.as_ref(), Some(ReservationLedgerData::Single(data)) if data.operation_guard.is_lock_lost())
            || self
                .shard_operation_guard
                .as_ref()
                .is_some_and(NamespaceLockGuard::is_lock_lost)
            || self.metadata_guard.as_ref().is_some_and(|guard| guard.is_lock_lost())
    }

    pub(crate) fn mark_commit_started(&mut self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            match self.ledger.as_ref() {
                Some(ReservationLedgerData::Single(data)) => {
                    v1_ledger_update(data, LedgerUpdateKind::MarkCommitStarted, self.metadata_guard.as_ref()).await?;
                }
                Some(ReservationLedgerData::Sharded(data)) => update_sharded(data, LedgerUpdateKind::MarkCommitStarted).await?,
                None => {}
            }
            self.state = ReservationState::CommitStarted;
            Ok(())
        })
    }

    /// Complete the reservation after object publication. V1 growth is
    /// already charged, so its terminal record can drain in the background.
    /// Shrinking writes settle inline so they can signal the recount promptly.
    pub(crate) fn commit(mut self) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            self.state = ReservationState::Committed;
            let Some(ledger) = self.ledger.as_ref() else {
                return;
            };
            crate::store::list_objects::observe_scanner_namespace_mutations(ledger.bucket(), 1);
            if let ReservationLedgerData::Single(data) = ledger
                && data.reservation.new_size >= data.reservation.old_size
                && let Ok(slot) = Arc::clone(&data.store.ctx.v1_quota_settlement_slots).try_acquire_owned()
            {
                let ctx = Arc::clone(&data.store.ctx);
                drop(ctx.spawn_detached_mutation(async move {
                    let _slot = slot;
                    self.finish_commit().await;
                    if let Some(ledger) = self.ledger.take() {
                        retry_settlement(&ledger, true, self.metadata_guard.as_ref()).await;
                    }
                }));
                return;
            }
            self.finish_commit().await;
        })
    }

    fn finish_commit(&mut self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(ledger) = self.ledger.as_ref() else {
                return;
            };
            match settle(ledger, true, self.metadata_guard.as_ref()).await {
                Ok(()) => self.ledger = None,
                Err(err) => log_deferred_settlement(ledger, "commit_deferred", &err),
            }
        })
    }

    pub(crate) fn abort(mut self) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            let Some(ledger) = self.ledger.as_ref() else {
                return;
            };
            match settle(ledger, false, self.metadata_guard.as_ref()).await {
                Ok(()) => {
                    let _ = self.ledger.take();
                }
                Err(err) => log_deferred_settlement(ledger, "abort_deferred", &err),
            }
        })
    }

    pub(crate) fn defer_after_fence(mut self) {
        self.state = ReservationState::FenceReleaseUncertain;
    }
}

fn should_settle_on_drop(state: ReservationState) -> bool {
    !matches!(state, ReservationState::CommitStarted | ReservationState::FenceReleaseUncertain)
}

impl Drop for QuotaReservation {
    fn drop(&mut self) {
        let Some(ledger) = self.ledger.take() else {
            return;
        };
        if !should_settle_on_drop(self.state) {
            return;
        }
        let committed = matches!(self.state, ReservationState::Committed);
        let shard_operation_guard = self.shard_operation_guard.take();
        let metadata_guard = self.metadata_guard.take();
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            let _shard_operation_guard = shard_operation_guard;
            retry_settlement(&ledger, committed, metadata_guard.as_ref()).await;
        });
    }
}

fn retry_settlement<'a>(
    ledger: &'a ReservationLedgerData,
    committed: bool,
    metadata_guard: Option<&'a Arc<NamespaceLockGuard>>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if let Err(err) = settle(ledger, committed, metadata_guard).await {
            log_deferred_settlement(ledger, "background_retry_failed", &err);
        }
    })
}

pub(crate) fn begin<'a>(
    ctx: &'a crate::runtime::instance::InstanceContext,
    bucket: &'a str,
    object: &'a str,
    opts: &'a ObjectOptions,
    pool_index: usize,
    set_index: usize,
) -> BoxFuture<'a, Result<QuotaContext>> {
    Box::pin(async move {
        let snapshot_admission = opts.quota_admission;
        let data_movement = opts.data_movement;
        // A lockless cache PUT is only taken when the bucket has no quota, so it
        // reserves nothing and needs no metadata-transaction lock.
        let lockless_cache = opts.is_lockless_cache_write() && snapshot_admission.is_none();
        let meta_bucket = crate::bucket::utils::is_meta_bucketname(bucket);
        if lockless_cache || meta_bucket || crate::bucket::metadata::is_vector_pagination_session(bucket, object) {
            if meta_bucket && !lockless_cache {
                let meta_bucket_fast_path_started = rustfs_io_metrics::put_stage_timer();
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_META_BUCKET_FAST_PATH,
                    meta_bucket_fast_path_started,
                );
            }
            return Ok(QuotaContext {
                store: None,
                bucket: bucket.to_string(),
                object: object.to_string(),
                ledger_object: ledger_object(bucket),
                bucket_incarnation: None,
                quota_revision: None,
                quota_limit: None,
                reservation_protocol: None,
                snapshot_admission: None,
                legacy_data_movement: false,
                plain_overwrite: false,
                metadata_guard: None,
                pool_index: None,
                set_index: None,
            });
        }
        #[cfg(test)]
        if let Some(snapshot_admission) = snapshot_admission {
            return Ok(QuotaContext {
                store: None,
                bucket: bucket.to_string(),
                object: object.to_string(),
                ledger_object: ledger_object(bucket),
                bucket_incarnation: None,
                quota_revision: None,
                quota_limit: Some(snapshot_admission.quota_limit()),
                reservation_protocol: None,
                snapshot_admission: Some(snapshot_admission),
                legacy_data_movement: false,
                plain_overwrite: false,
                metadata_guard: None,
                pool_index: Some(pool_index),
                set_index: Some(set_index),
            });
        }
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if ctx.bucket_metadata_sys().is_none() {
            return Ok(QuotaContext {
                store: None,
                bucket: bucket.to_string(),
                object: object.to_string(),
                ledger_object: ledger_object(bucket),
                bucket_incarnation: None,
                quota_revision: None,
                quota_limit: None,
                reservation_protocol: None,
                snapshot_admission: None,
                legacy_data_movement: false,
                plain_overwrite: false,
                metadata_guard: None,
                pool_index: None,
                set_index: None,
            });
        }

        let metadata_lock_started = rustfs_io_metrics::put_stage_timer();
        let metadata_guard = metadata_sys::acquire_bucket_metadata_transaction_read_lock_for_options_in(
            ctx,
            bucket,
            opts,
            "quota_context_metadata_read",
        )
        .await?;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_METADATA_LOCK,
            metadata_lock_started,
        );
        let cache_lookup_started = rustfs_io_metrics::put_stage_timer();
        let cached_quota_snapshot = if rustfs_io_metrics::put_stage_metrics_enabled() {
            match metadata_sys::get_cached_quota_config_and_incarnation_in(ctx, bucket).await {
                Ok(Some(snapshot)) => {
                    rustfs_io_metrics::record_put_object_quota_cache_decision(
                        "candidate",
                        quota_cache_reason(snapshot.quota.as_ref()),
                    );
                    Some(snapshot)
                }
                Ok(None) => {
                    rustfs_io_metrics::record_put_object_quota_cache_decision("miss", "no_authoritative_cache");
                    None
                }
                Err(_) => {
                    rustfs_io_metrics::record_put_object_quota_cache_decision("miss", "invalid_cached_quota");
                    None
                }
            }
        } else {
            None
        };
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CACHE_LOOKUP,
            cache_lookup_started,
        );
        let config_read_started = rustfs_io_metrics::put_stage_timer();
        let (quota, bucket_incarnation, quota_revision) =
            metadata_sys::get_quota_config_and_incarnation_from_disk_for_options_in(ctx, bucket, opts, &metadata_guard).await?;
        if let Some(cached) = cached_quota_snapshot.as_ref() {
            let reason = quota_cache_reason(quota.as_ref());
            if cached.quota == quota && cached.bucket_incarnation == bucket_incarnation && cached.quota_revision == quota_revision
            {
                rustfs_io_metrics::record_put_object_quota_cache_decision("authoritative_match", reason);
            } else {
                rustfs_io_metrics::record_put_object_quota_cache_decision("authoritative_mismatch", reason);
                if cached.quota != quota {
                    rustfs_io_metrics::record_put_object_quota_cache_decision("authoritative_mismatch_field", "quota");
                }
                if cached.bucket_incarnation != bucket_incarnation {
                    rustfs_io_metrics::record_put_object_quota_cache_decision(
                        "authoritative_mismatch_field",
                        "bucket_incarnation",
                    );
                }
                if cached.quota_revision != quota_revision {
                    rustfs_io_metrics::record_put_object_quota_cache_decision("authoritative_mismatch_field", "quota_revision");
                }
            }
        }
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CONFIG_READ,
            config_read_started,
        );
        let lock_lost_check_started = rustfs_io_metrics::put_stage_timer();
        if metadata_guard.is_lock_lost() {
            return Err(StorageError::namespace_lock_unavailable("quota_config", bucket, ledger_object(bucket)));
        }
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_LOCK_LOST_CHECK,
            lock_lost_check_started,
        );
        let policy_evaluate_started = rustfs_io_metrics::put_stage_timer();
        if quota
            .as_ref()
            .is_some_and(|quota| quota.has_unsupported_reservation_protocol())
        {
            log_admission_rejected(bucket, object, "unsupported_reservation_protocol");
            return Err(StorageError::PartMissingOrCorrupt);
        }
        let durable_quota = quota.as_ref().filter(|quota| quota.uses_durable_reservations());
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_POLICY_EVALUATE,
            policy_evaluate_started,
        );
        // Durable writes are fenced by a write quorum of participating disks that
        // enforce the configured topology. Fleet-wide proof remains a configuration gate;
        // losing an unrelated peer must not revoke an admitted object write.
        let durable_quota_limit = durable_quota.and_then(|quota| quota.quota);
        let snapshot_admission_started = rustfs_io_metrics::put_stage_timer();
        let reservation_protocol = durable_quota.and_then(|quota| quota.reservation_protocol);
        let snapshot_admission = match quota.as_ref().filter(|quota| !quota.uses_durable_reservations()) {
            Some(quota) => match (quota.quota, snapshot_admission) {
                (Some(limit), Some(admission)) if admission.quota_limit() == limit => Some(admission),
                (Some(_), None) if data_movement => None,
                (Some(_), _) => {
                    // A snapshot-protocol quota requires the request handler's
                    // admission on every write. Missing or mismatched admission
                    // means a caller rebuilt `ObjectOptions` without carrying it
                    // over (rustfs/rustfs#7674 lost it on CopyObject); fail closed
                    // but leave a diagnosable trace, because the storage error is
                    // the generic `PartMissingOrCorrupt`.
                    log_admission_rejected(bucket, object, "snapshot_quota_admission_missing");
                    return Err(StorageError::PartMissingOrCorrupt);
                }
                (None, _) => None,
            },
            None => None,
        };
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_SNAPSHOT_ADMISSION,
            snapshot_admission_started,
        );
        let legacy_data_movement = durable_quota_limit.is_none()
            && quota.as_ref().and_then(|quota| quota.quota).is_some()
            && snapshot_admission.is_none()
            && data_movement;
        let quota_limit = durable_quota_limit
            .or_else(|| snapshot_admission.map(QuotaAdmission::quota_limit))
            .or_else(|| {
                legacy_data_movement
                    .then(|| quota.as_ref().and_then(|quota| quota.quota))
                    .flatten()
            });
        let object_store_lookup_started = rustfs_io_metrics::put_stage_timer();
        let store = if durable_quota_limit.is_some() {
            Some(metadata_sys::object_store_in(ctx).await?)
        } else {
            None
        };
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_OBJECT_STORE_LOOKUP,
            object_store_lookup_started,
        );
        let context_build_started = rustfs_io_metrics::put_stage_timer();
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CONTEXT_BUILD,
            context_build_started,
        );
        Ok(QuotaContext {
            store,
            bucket: bucket.to_string(),
            object: object.to_string(),
            ledger_object: ledger_object(bucket),
            bucket_incarnation: Some(bucket_incarnation),
            quota_revision: Some(quota_revision),
            quota_limit,
            reservation_protocol,
            snapshot_admission,
            legacy_data_movement,
            plain_overwrite: !data_movement
                && !opts.replication_request
                && !opts.versioned
                && !opts.version_suspended
                && opts.version_id.is_none()
                && !opts.delete_marker,
            metadata_guard: Some(metadata_guard),
            pool_index: Some(pool_index),
            set_index: Some(set_index),
        })
    })
}

fn quota_cache_reason(quota: Option<&crate::bucket::quota::BucketQuota>) -> &'static str {
    match quota {
        None => "no_quota",
        Some(quota) if quota.uses_durable_reservations() => "durable_quota",
        Some(quota) if quota.quota.is_some() => "snapshot_quota",
        Some(_) => "quota_without_limit",
    }
}

pub(crate) fn replaced_logical_size<'a>(
    set_disks: &'a SetDisks,
    bucket: &'a str,
    object: &'a str,
    opts: &'a ObjectOptions,
) -> BoxFuture<'a, Result<u64>> {
    Box::pin(async move {
        let Some(version_id) = opts.replaced_version_id()? else {
            return Ok(0);
        };
        let lookup_opts = ObjectOptions {
            version_id: Some(version_id.to_string()),
            no_lock: true,
            metadata_cache_safe: false,
            versioned: opts.versioned,
            version_suspended: opts.version_suspended,
            ..Default::default()
        };
        match set_disks.get_object_info(bucket, object, &lookup_opts).await {
            Ok(info) if info.delete_marker => Ok(0),
            Ok(info) => logical_object_size(&info),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => Ok(0),
            Err(err) => Err(err),
        }
    })
}

fn logical_object_size(info: &ObjectInfo) -> Result<u64> {
    crate::data_usage::quota_object_size(info)
}

fn settle<'a>(
    ledger: &'a ReservationLedgerData,
    committed: bool,
    metadata_guard: Option<&'a Arc<NamespaceLockGuard>>,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        match ledger {
            ReservationLedgerData::Sharded(data) => update_sharded(data, LedgerUpdateKind::Settle { committed }).await,
            ReservationLedgerData::Single(data) => {
                // Settlement must never revoke the object's tokens: a deferred
                // retry may run after a later writer has acquired its own tokens.
                v1_ledger_update(data, LedgerUpdateKind::Settle { committed }, metadata_guard).await
            }
        }
    })
}

#[derive(Clone, Copy)]
enum LedgerUpdateKind {
    MarkCommitStarted,
    Settle { committed: bool },
}

enum V1LedgerCommand {
    Admit {
        quota_limit: u64,
        bucket_incarnation: Uuid,
        quota_revision: OffsetDateTime,
        reply: oneshot::Sender<Result<QuotaReservation>>,
    },
    Update {
        kind: LedgerUpdateKind,
        reply: oneshot::Sender<Result<()>>,
    },
}

impl V1LedgerCommand {
    fn diagnostic_operation(&self) -> &'static str {
        match self {
            Self::Admit { .. } => "quota_ledger_admission",
            Self::Update {
                kind: LedgerUpdateKind::MarkCommitStarted,
                ..
            } => "quota_ledger_mark_commit_started",
            Self::Update {
                kind: LedgerUpdateKind::Settle { .. },
                ..
            } => "quota_ledger_settlement",
        }
    }
}

struct V1LedgerRequest {
    data: Arc<LedgerReservationData>,
    metadata_guard: Option<Arc<NamespaceLockGuard>>,
    command: V1LedgerCommand,
    submitted_at: Instant,
    timeout: Duration,
}

impl V1LedgerRequest {
    fn is_admission(&self) -> bool {
        matches!(self.command, V1LedgerCommand::Admit { .. })
    }

    fn lock(&self) -> BoxFuture<'_, Result<Arc<NamespaceLockGuard>>> {
        Box::pin(async move {
            let object = self.data.ledger_object.as_str();
            let remaining = self.timeout.saturating_sub(self.submitted_at.elapsed());
            if remaining.is_zero() && !self.timeout.is_zero() {
                let key = rustfs_lock::ObjectKey::new(RUSTFS_META_BUCKET, object);
                return Err(rustfs_lock::error::LockError::timeout(key.to_string(), self.timeout).into());
            }
            lock_v1_ledger(&self.data.store, object, self.command.diagnostic_operation(), remaining)
                .instrument(self.data.diagnostic_span.clone())
                .await
        })
    }

    fn apply(&self, ledger: &mut Option<QuotaLedger>) -> Result<()> {
        let data = &self.data;
        match &self.command {
            V1LedgerCommand::Admit {
                quota_limit,
                bucket_incarnation,
                quota_revision,
                reply,
            } => {
                // Drop a cancelled request before charging it. If it cancels
                // during persistence, complete() drops the reservation owner.
                if reply.is_closed() {
                    return Err(StorageError::OperationCanceled);
                }
                if data.operation_guard.is_lock_lost() || self.metadata_guard.as_ref().is_some_and(|guard| guard.is_lock_lost()) {
                    return Err(StorageError::namespace_lock_unavailable(
                        "quota_reservation",
                        &data.bucket,
                        &data.ledger_object,
                    ));
                }
                let reconcile = |pressure| {
                    let mut job =
                        ReconcileJob::new(Arc::clone(&data.store), data.bucket.clone(), *bucket_incarnation, *quota_revision);
                    job.v1_pressure = pressure;
                    job.schedule();
                };
                let Some(ledger) = current_v1_ledger(ledger.as_mut(), *bucket_incarnation, *quota_revision)? else {
                    reconcile(None);
                    return Err(StorageError::SlowDown);
                };
                // Loading the ledger validates the pending reservations.
                // Each accepted request then advances the guarded balance.
                let current = ledger.accounted_usage;
                let growth = data.reservation.growth();
                // Compare wide: a stale balance near u64::MAX is a denial, not corruption.
                let expected = u128::from(current) + u128::from(growth);
                let limit = u128::from(*quota_limit);
                let denied = growth > 0 && expected > limit;
                // A strict recount cannot seed over pending reservations, so it
                // would only consume the retry interval. See scan_and_publish.
                let recount_can_seed = data.store.single_pool() || ledger.reservations.is_empty();
                let crosses = |percent: u128| u128::from(current) * 100 < limit * percent && expected * 100 >= limit * percent;
                // Start the walk with headroom for small writes. If another PUT of
                // this size would itself cross 90%, leave the walk to that crossing.
                let early = crosses(75) && (expected + u128::from(growth)) * 10 < limit * 9;
                let pressure = recount_can_seed && ((denied && growth <= *quota_limit) || (!denied && (early || crosses(90))));
                if ledger.reconcile_required || pressure {
                    // A cancelled or unresolved PUT is not evidence of new settled growth.
                    let settled = ledger.settled_usage()?;
                    reconcile(pressure.then(|| V1Pressure {
                        settled,
                        limit: *quota_limit,
                        // A queued request must still have a reason to retry after
                        // a different node has published a lower balance.
                        retry_usage: if early {
                            None
                        } else if denied {
                            Some(*quota_limit - growth + 1)
                        } else {
                            Some(*quota_limit - *quota_limit / 10)
                        },
                    }));
                }
                if denied {
                    return Err(StorageError::QuotaExceeded {
                        current,
                        limit: *quota_limit,
                    });
                }
                ledger.reserve(data.operation_id, data.reservation.clone())
            }
            V1LedgerCommand::Update { kind, .. } => {
                let ledger = ledger.as_mut().ok_or(StorageError::ConfigNotFound)?;
                match kind {
                    LedgerUpdateKind::MarkCommitStarted => ledger.mark_commit_started(data.operation_id, &data.reservation),
                    LedgerUpdateKind::Settle { committed: true } => ledger.commit(data.operation_id, &data.reservation),
                    LedgerUpdateKind::Settle { committed: false } => ledger.abort(data.operation_id, &data.reservation),
                }
            }
        }
    }

    fn complete(self, result: Result<()>, saved: &Result<()>) {
        // A denial can depend on earlier reservations in this batch. If the
        // save failed, report that failure instead of a speculative balance.
        let result = match result {
            Err(StorageError::QuotaExceeded { .. }) if saved.is_err() => saved.clone(),
            result => result.and(saved.clone()),
        };
        match self.command {
            V1LedgerCommand::Admit { reply, .. } => {
                let _ = reply.send(result.map(|()| QuotaReservation {
                    ledger: Some(ReservationLedgerData::Single(self.data)),
                    shard_operation_guard: None,
                    metadata_guard: self.metadata_guard,
                    state: ReservationState::Pending,
                }));
            }
            V1LedgerCommand::Update { reply, .. } => {
                let _ = reply.send(result);
            }
        }
    }
}

// Reload keeps the deployment ID but can replace the first pool that
// coordinates ledger locks. Keep a weak reference so its address cannot
// be reused while a batch or a recount is still registered.
#[derive(Clone)]
struct V1LedgerKey {
    store: std::sync::Weak<ECStore>,
    object: String,
}

impl V1LedgerKey {
    fn new(store: &Arc<ECStore>, object: String) -> Self {
        Self {
            store: Arc::downgrade(store),
            object,
        }
    }
}

impl PartialEq for V1LedgerKey {
    fn eq(&self, other: &Self) -> bool {
        self.store.ptr_eq(&other.store) && self.object == other.object
    }
}

impl Eq for V1LedgerKey {}

impl std::hash::Hash for V1LedgerKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::ptr::hash(self.store.as_ptr(), state);
        self.object.hash(state);
    }
}

#[derive(Default)]
struct V1LedgerLanes {
    waiting: HashMap<V1LedgerKey, Vec<V1LedgerRequest>>,
    recounts: HashMap<V1LedgerKey, Option<oneshot::Sender<Arc<NamespaceLockGuard>>>>,
}

struct V1RecountWaiter(V1LedgerKey);

impl V1RecountWaiter {
    fn register(key: V1LedgerKey) -> Option<(Self, oneshot::Receiver<Arc<NamespaceLockGuard>>)> {
        let mut lanes = v1_ledger_lanes();
        let Entry::Vacant(slot) = lanes.recounts.entry(key.clone()) else {
            return None;
        };
        let (sender, receiver) = oneshot::channel();
        slot.insert(Some(sender));
        Some((Self(key), receiver))
    }
}

impl Drop for V1RecountWaiter {
    fn drop(&mut self) {
        v1_ledger_lanes().recounts.remove(&self.0);
    }
}

// A hot bucket can keep the recount queued behind local commits until its
// deadline. Accept the next finished batch's exclusive guard or acquire a
// fresh one, whichever is ready first. Neither path extends the lock budget.
async fn lock_v1_recount(store: &Arc<ECStore>, object: &str) -> Result<Arc<NamespaceLockGuard>> {
    let lock = store.new_ns_lock(RUSTFS_META_BUCKET, object).await?;
    let key = V1LedgerKey::new(store, object.to_owned());
    let Some((_waiter, receive)) = V1RecountWaiter::register(key) else {
        return Ok(Arc::new(lock.get_write_lock(get_lock_acquire_timeout()).await?));
    };
    tokio::select! {
        Ok(guard) = receive => {
            if !lock.still_holds_write_guard(&guard) {
                return Err(StorageError::SlowDown);
            }
            Ok(guard)
        }
        acquired = lock.get_write_lock(get_lock_acquire_timeout()) => Ok(Arc::new(acquired?)),
    }
}

fn release_v1_batch_guard(store: &Arc<ECStore>, object: &str, guard: Arc<NamespaceLockGuard>) {
    if guard.is_lock_lost() || guard.is_released() {
        return;
    }
    let sender = {
        let mut lanes = v1_ledger_lanes();
        if lanes.recounts.is_empty() {
            return;
        }
        let key = V1LedgerKey::new(store, object.to_owned());
        // Leave the slot occupied until this waiter drops. A cancelled
        // acquisition must not unregister a newer waiter for the same key.
        lanes.recounts.get_mut(&key).and_then(Option::take)
    };
    if let Some(sender) = sender {
        let _ = sender.send(guard);
    }
}

fn v1_ledger_lanes() -> std::sync::MutexGuard<'static, V1LedgerLanes> {
    static LANES: OnceLock<Mutex<V1LedgerLanes>> = OnceLock::new();
    LANES
        .get_or_init(Mutex::default)
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
}

enum V1LedgerFollowers {
    Queued(V1LedgerLane),
    Detached(Vec<V1LedgerRequest>),
}

struct V1LedgerLane(Option<V1LedgerKey>);

impl V1LedgerLane {
    fn drain(mut self) -> Vec<V1LedgerRequest> {
        self.0
            .take()
            .and_then(|key| v1_ledger_lanes().waiting.remove(&key))
            .unwrap_or_default()
    }
}

impl Drop for V1LedgerLane {
    fn drop(&mut self) {
        if let Some(key) = self.0.as_ref() {
            let _pending = v1_ledger_lanes().waiting.remove(key);
        }
    }
}

fn v1_ledger_update<'a>(
    data: &'a Arc<LedgerReservationData>,
    kind: LedgerUpdateKind,
    metadata_guard: Option<&'a Arc<NamespaceLockGuard>>,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        enqueue_v1_ledger_update(data, kind, metadata_guard, get_lock_acquire_timeout())
            .await
            .map_err(|err| StorageError::other_with_context("quota ledger update task failed", err))?
    })
}

fn enqueue_v1_ledger_update(
    data: &Arc<LedgerReservationData>,
    kind: LedgerUpdateKind,
    metadata_guard: Option<&Arc<NamespaceLockGuard>>,
    timeout: Duration,
) -> oneshot::Receiver<Result<()>> {
    let (reply, receiver) = oneshot::channel();
    enqueue_v1_ledger_request(
        Arc::clone(data),
        V1LedgerCommand::Update { kind, reply },
        metadata_guard.cloned(),
        timeout,
    );
    receiver
}

fn enqueue_v1_ledger_request(
    data: Arc<LedgerReservationData>,
    command: V1LedgerCommand,
    metadata_guard: Option<Arc<NamespaceLockGuard>>,
    timeout: Duration,
) {
    // All phases serialize on the same durable ledger. Share a save when
    // they are already queued together; separate owner probes below.
    let key = V1LedgerKey::new(&data.store, data.ledger_object.clone());
    let mut lanes = v1_ledger_lanes();
    let request = V1LedgerRequest {
        data,
        command,
        metadata_guard,
        submitted_at: Instant::now(),
        timeout,
    };
    let followers = match lanes.waiting.entry(key) {
        Entry::Occupied(mut lane) if lane.get().len() < MAX_V1_LEDGER_BATCH - 1 => {
            lane.get_mut().push(request);
            return;
        }
        Entry::Occupied(_) => V1LedgerFollowers::Detached(Vec::new()),
        Entry::Vacant(lane) => {
            let key = lane.key().clone();
            lane.insert(Vec::new());
            V1LedgerFollowers::Queued(V1LedgerLane(Some(key)))
        }
    };
    drop(lanes);
    tokio::spawn(flush_v1_ledger(request, followers));
}

fn flush_v1_ledger(leader: V1LedgerRequest, followers: V1LedgerFollowers) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let mut leader = leader;

        // Join only operations already waiting on the ledger.
        let mut acquired = leader.lock().await;
        let mut followers = match followers {
            V1LedgerFollowers::Queued(lane) => lane.drain(),
            V1LedgerFollowers::Detached(waiting) => waiting,
        }
        .into_iter();
        let guard = loop {
            match acquired {
                Err(err @ StorageError::Lock(rustfs_lock::error::LockError::Timeout { .. })) => {
                    leader.complete(Err(err), &Ok(()));
                    let Some(next) = followers.next() else {
                        return;
                    };
                    leader = next;
                    acquired = leader.lock().await;
                }
                other => break other,
            }
        };
        let data = Arc::clone(&leader.data);
        let store = &data.store;
        let object = &data.ledger_object;
        let batch = std::iter::once(&leader).chain(followers.as_slice());
        let admissions_only = batch.clone().all(V1LedgerRequest::is_admission);
        let mixed = !admissions_only && batch.clone().any(V1LedgerRequest::is_admission);
        let authority = async {
            let guard = guard?;
            if admissions_only {
                return reap_v1_ledger_locked(store, &data.bucket, object, guard, || {
                    // Recovery has a bounded quota per request. Preserve that
                    // recovery opportunity for each writer instead of charging
                    // the whole group against a single orphan sweep.
                    for request in followers.by_ref() {
                        tokio::spawn(flush_v1_ledger(request, V1LedgerFollowers::Detached(Vec::new())));
                    }
                })
                .await;
            }
            let ledger = load_v1_ledger_if_present(store, object).await?;
            Ok((guard, ledger))
        }
        .instrument(data.diagnostic_span.clone())
        .await;
        let (guard, mut ledger) = match authority {
            Ok(authority) => authority,
            Err(err) => {
                for request in std::iter::once(leader).chain(followers) {
                    request.complete(Err(err.clone()), &Ok(()));
                }
                return;
            }
        };

        // Recovery must release the ledger lock before probing another
        // operation. Finish updates under this lock and pass the admissions
        // to normal recovery with their original deadlines.
        if mixed
            && ledger.as_ref().is_some_and(|ledger| {
                ledger.reap_candidates(now_unix()).0.into_iter().any(|id| {
                    !std::iter::once(&leader)
                        .chain(followers.as_slice())
                        .any(|request| request.data.operation_id == id && !request.data.operation_guard.is_lock_lost())
                })
            })
        {
            let (mut admissions, mut updates): (Vec<_>, Vec<_>) = std::iter::once(leader)
                .chain(followers)
                .partition(V1LedgerRequest::is_admission);
            // An aged reservation may still have a live owner. Keep the
            // admissions together until recovery actually finds an orphan
            // or consumes its probe budget.
            let first_admission = admissions.remove(0);
            tokio::spawn(flush_v1_ledger(first_admission, V1LedgerFollowers::Detached(admissions)));
            leader = updates.remove(0);
            followers = updates.into_iter();
        }

        let first_result = leader.apply(&mut ledger);
        let outcomes: Vec<_> = followers
            .as_slice()
            .iter()
            .map(|request| request.apply(&mut ledger))
            .collect();
        let saved = match ledger.as_mut() {
            Some(ledger) if first_result.is_ok() || outcomes.iter().any(Result::is_ok) => {
                save_ledger_locked(Arc::clone(store), object, ledger, &guard)
                    .instrument(data.diagnostic_span.clone())
                    .await
            }
            _ => Ok(()),
        };
        // TailDrained has finished the write. Never hand over a failed
        // mutation, and do not use the guard again after passing it on.
        if saved.is_ok() {
            release_v1_batch_guard(store, object, guard);
        } else {
            drop(guard);
        }
        leader.complete(first_result, &saved);
        for (request, result) in followers.zip(outcomes) {
            request.complete(result, &saved);
        }
    })
}

fn current_v1_ledger(
    ledger: Option<&mut QuotaLedger>,
    bucket_incarnation: Uuid,
    quota_revision: OffsetDateTime,
) -> Result<Option<&mut QuotaLedger>> {
    match ledger {
        Some(ledger) if ledger.matches(bucket_incarnation, quota_revision) => Ok(Some(ledger)),
        Some(ledger) if !ledger.reservations.is_empty() => Err(StorageError::PartMissingOrCorrupt),
        _ => Ok(None),
    }
}

/// Remove reservation state after durable bucket retirement. Lock order:
/// bucket lifecycle, V1 ledger, then one exact child key at a time. The
/// lifecycle writer excludes live quota owners, but the mover can still
/// publish or remove a child under its own object fence.
pub(crate) fn cleanup_retired_bucket_ledger(store: Arc<ECStore>, bucket: &str, incarnation: Uuid) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        let object = ledger_object(bucket);
        let ledger_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
        let guard = ledger_lock.get_write_lock(get_lock_acquire_timeout()).await?;
        let ledger = match load_ledger_locked(Arc::clone(&store), &object).await {
            Ok(ledger) if ledger.bucket_incarnation == incarnation => Some(ledger.bucket_incarnation),
            Ok(ledger) if crate::bucket::retirement::is_retired(store.clone(), bucket, ledger.bucket_incarnation).await? => {
                Some(ledger.bucket_incarnation)
            }
            Ok(_) => return Err(StorageError::PreconditionFailed),
            Err(StorageError::ConfigNotFound) => None,
            Err(error) => return Err(error),
        };
        // The reconciliation throttle and sharded V2 objects of the retiring
        // incarnation go first, so a crash after the V1 ledger delete cannot
        // leave them behind; the requested incarnation is cleaned even when no
        // V1 ledger exists (V2-only buckets).
        for retired in [Some(incarnation), ledger.filter(|retired| *retired != incarnation)]
            .into_iter()
            .flatten()
        {
            if guard.is_lock_lost() {
                return Err(StorageError::namespace_lock_unavailable(
                    "quota_ledger_retirement",
                    RUSTFS_META_BUCKET,
                    object,
                ));
            }
            let control = reconcile_control_object(&object, retired);
            // The scanner owns a separate lock. Serialize only with an
            // actual publication of the throttle, never the full scan.
            delete_retired_quota_child(&store, &control, &guard).await?;
            let allocator_prefix = format!("{object}.allocator.{retired}.");
            delete_meta_objects_with_prefix(&store, &allocator_prefix, &guard).await?;
            let shards_prefix = format!("{object}.shards/{retired}/");
            delete_meta_objects_with_prefix(&store, &shards_prefix, &guard).await?;
        }
        if ledger.is_none() {
            return Ok(());
        }
        if guard.is_lock_lost() {
            return Err(StorageError::namespace_lock_unavailable(
                "quota_ledger_retirement",
                RUSTFS_META_BUCKET,
                object,
            ));
        }
        let mut options = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };
        options.add_namespace_lock_guard(&guard);
        match store.delete_object(RUSTFS_META_BUCKET, &object, options).await {
            Ok(_) => Ok(()),
            Err(error) if is_err_object_not_found(&error) => Ok(()),
            Err(error) => Err(error),
        }
    })
}

async fn delete_retired_quota_child(store: &Arc<ECStore>, object: &str, ledger: &NamespaceLockGuard) -> Result<()> {
    let mut options = ObjectOptions::default();
    if let Some(signal) = crate::core::pools::decommission_lock_lost_signal(ledger) {
        options.add_namespace_lock_lost_signal(signal);
    }
    match store.delete_object(RUSTFS_META_BUCKET, object, options).await {
        Ok(_) => Ok(()),
        Err(error) if is_err_object_not_found(&error) => Ok(()),
        // A move can invalidate a listing before we acquire the writer.
        // A suspended pool refuses missing-key reclamation. Only settle that
        // refusal after proving absence on every drive of every pool.
        Err(StorageError::SlowDown) if crate::core::pools::pool_meta_has_active_decommission(&*store.pool_meta.read().await) => {
            confirm_retired_quota_child_absent(store, object, ledger).await
        }
        Err(error) => Err(error),
    }
}

async fn confirm_retired_quota_child_absent(store: &ECStore, object: &str, ledger: &NamespaceLockGuard) -> Result<()> {
    if store.ctx.lock_manager().is_disabled() {
        return Err(StorageError::SlowDown);
    }

    // Lock order: lifecycle, ledger, child object (fixed, then hashed
    // domains). Reconciliation drops the control writer before taking a
    // configuration snapshot or a ledger lock.
    let mut opts = ObjectOptions::default();
    let guards = store
        .acquire_all_object_read_locks("quota_ledger_retirement", RUSTFS_META_BUCKET, object, &mut opts)
        .await?;
    for pool in &store.pools {
        let set = pool.get_disks_by_key(object);
        if set.load_file_info_versions_exact(RUSTFS_META_BUCKET, object).await?.is_some() {
            return Err(StorageError::SlowDown);
        }
    }
    if ledger.is_lock_lost() || ledger.is_released() || guards.iter().any(|guard| guard.is_lock_lost() || guard.is_released()) {
        return Err(StorageError::SlowDown);
    }
    Ok(())
}

/// Delete all metadata objects under `prefix` in `RUSTFS_META_BUCKET` using an
/// authoritative listing so retired V2 allocator and shard records are never
/// leaked across pools or behind stale listing caches.
async fn delete_meta_objects_with_prefix(store: &Arc<ECStore>, prefix: &str, ledger: &NamespaceLockGuard) -> Result<()> {
    let mut marker = None;
    loop {
        let page = match Arc::clone(store)
            .list_unversioned_objects_authoritative(RUSTFS_META_BUCKET, prefix, marker.clone(), 1_000)
            .await
        {
            Ok(page) => page,
            Err(error)
                if is_err_object_not_found(&error)
                    || matches!(error, StorageError::VolumeNotFound | StorageError::FileNotFound) =>
            {
                return Ok(());
            }
            Err(error) => return Err(error),
        };
        for listed in page.objects {
            if !listed.name.starts_with(prefix) {
                continue;
            }
            delete_retired_quota_child(store, &listed.name, ledger).await?;
        }
        if !page.is_truncated {
            return Ok(());
        }
        if page.next_marker.is_none() || page.next_marker == marker {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        marker = page.next_marker;
    }
}

/// The reconciliation throttle object of one bucket incarnation. One object per
/// incarnation: a quota revision change replaces the throttle instead of
/// leaving the previous revision's object behind.
fn reconcile_control_object(ledger_object: &str, incarnation: Uuid) -> String {
    format!("{ledger_object}.reconcile/{incarnation}")
}

async fn lock_ledger(
    store: &ECStore,
    object: &str,
    op: &'static str,
    kind: LockType,
    timeout: Duration,
) -> Result<NamespaceLockGuard> {
    let lock = store.new_ns_lock(RUSTFS_META_BUCKET, object).await?;
    let mode = if kind == LockType::Shared { "read" } else { "write" };
    let mut attempt =
        crate::diagnostics::object_lock::ObjectLockAttempt::start(op, RUSTFS_META_BUCKET, object, None, &lock, mode, timeout);
    let guard = match kind {
        LockType::Shared => lock.get_read_lock(timeout).await,
        LockType::Exclusive => lock.get_write_lock(timeout).await,
    };
    attempt.observe_acquisition(&guard);
    Ok(guard?)
}

fn lock_v1_ledger<'a>(
    store: &'a Arc<ECStore>,
    ledger_object: &'a str,
    op: &'static str,
    timeout: Duration,
) -> BoxFuture<'a, Result<Arc<NamespaceLockGuard>>> {
    Box::pin(async move {
        let guard = Arc::new(lock_ledger(store, ledger_object, op, LockType::Exclusive, timeout).await?);
        fence_namespace_mutations(store, RUSTFS_META_BUCKET, ledger_object, None).await?;
        Ok(guard)
    })
}

fn load_v1_ledger_if_present<'a>(store: &'a Arc<ECStore>, ledger_object: &'a str) -> BoxFuture<'a, Result<Option<QuotaLedger>>> {
    Box::pin(async move {
        match load_ledger_locked(Arc::clone(store), ledger_object).await {
            Ok(ledger) => Ok(Some(ledger)),
            Err(StorageError::ConfigNotFound) => Ok(None),
            Err(err) => Err(err),
        }
    })
}

#[cfg(any(test, feature = "test-util"))]
fn lock_and_reap_v1_ledger<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    ledger_object: &'a str,
) -> BoxFuture<'a, Result<ReapedV1Ledger>> {
    Box::pin(async move {
        let ledger_guard = lock_v1_ledger(store, ledger_object, "quota_ledger_admission", get_lock_acquire_timeout()).await?;
        reap_v1_ledger_locked(store, bucket, ledger_object, ledger_guard, || {}).await
    })
}

fn reap_v1_ledger_locked<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    ledger_object: &'a str,
    ledger_guard: Arc<NamespaceLockGuard>,
    on_recovery: impl FnOnce() + Send + 'a,
) -> BoxFuture<'a, Result<ReapedV1Ledger>> {
    Box::pin(async move {
        let Some(ledger) = load_v1_ledger_if_present(store, ledger_object).await? else {
            return Ok((ledger_guard, None));
        };
        let (candidates, next_cursor) = ledger.reap_candidates(now_unix());
        if candidates.is_empty() {
            return Ok((ledger_guard, Some(ledger)));
        }

        // Probe operation owners without the ledger lock. Admission and
        // settlement take the operation lock before the ledger lock.
        let epoch = (ledger.bucket_incarnation, ledger.quota_revision_unix_nanos);
        let full_probe_batch = candidates.len() == MAX_ORPHAN_PROBES_PER_WRITE;
        drop(ledger);
        drop(ledger_guard);

        let probe_results = stream::iter(candidates)
            .map(|operation_id| async move {
                let lock_object = operation_lock_object(ledger_object, operation_id);
                let operation_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &lock_object).await?;
                Ok::<_, StorageError>(
                    operation_lock
                        .get_write_lock_quiet(Duration::from_millis(50))
                        .await
                        .ok()
                        .map(|guard| (operation_id, guard)),
                )
            })
            .buffer_unordered(ORPHAN_PROBE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        let mut orphan_guards = Vec::new();
        for result in probe_results {
            if let Some(guard) = result? {
                orphan_guards.push(guard);
                if orphan_guards.len() == MAX_ORPHANS_REAPED_PER_WRITE {
                    break;
                }
            }
        }

        if full_probe_batch || !orphan_guards.is_empty() {
            on_recovery();
        }
        let ledger_guard = lock_v1_ledger(store, ledger_object, "quota_ledger_reap", get_lock_acquire_timeout()).await?;
        let Some(mut ledger) = load_v1_ledger_if_present(store, ledger_object).await? else {
            return Ok((ledger_guard, None));
        };
        if epoch != (ledger.bucket_incarnation, ledger.quota_revision_unix_nanos) {
            return Ok((ledger_guard, Some(ledger)));
        }
        let cursor_changed = next_cursor.is_some() && ledger.reap_cursor != next_cursor;
        if next_cursor.is_some() {
            ledger.reap_cursor = next_cursor;
        }
        let orphan_ids = orphan_guards
            .iter()
            .map(|(operation_id, _)| *operation_id)
            .collect::<Vec<_>>();
        let orphan_commit_targets = orphan_ids
            .iter()
            .filter_map(|operation_id| ledger.reservations.get(operation_id))
            .filter(|reservation| reservation.commit_started)
            .map(|reservation| (reservation.object.clone(), reservation.target()))
            .collect::<Vec<_>>();
        for (object, target) in orphan_commit_targets {
            fence_namespace_mutations(store, bucket, &object, target).await?;
        }
        let removed = remove_orphan_reservations(&mut ledger, &orphan_ids)?;
        if removed || cursor_changed {
            // Persist recovery even when admission of the incoming write fails.
            save_ledger_locked(Arc::clone(store), ledger_object, &mut ledger, &ledger_guard).await?;
        }
        Ok((ledger_guard, Some(ledger)))
    })
}

fn remove_orphan_reservations(ledger: &mut QuotaLedger, operation_ids: &[Uuid]) -> Result<bool> {
    let mut removed = false;
    for operation_id in operation_ids {
        let Some(reservation) = ledger.reservations.get(operation_id).cloned() else {
            continue;
        };
        if reservation.commit_started {
            ledger.reservations.remove(operation_id);
            ledger.reconcile_required = true;
        } else {
            ledger.abort(*operation_id, &reservation)?;
        }
        removed = true;
    }
    Ok(removed)
}

#[derive(Debug, Serialize, Deserialize)]
struct ReconcileControl {
    bucket_incarnation: Uuid,
    quota_revision_unix_nanos: i128,
    next_attempt_at: i64,
    // Absent during a scan, after failure, and on controls written by older nodes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    published_v1_usage: Option<u64>,
    // Only a successful early walk can leave one high-water retry available.
    #[serde(default)]
    early_v1_walk: bool,
}

#[derive(Clone, Copy)]
struct V1Pressure {
    settled: u64,
    limit: u64,
    // Minimum charge that still justifies a high-water or denial retry.
    // The early crossing itself cannot consume that retry.
    retry_usage: Option<u64>,
}

impl ReconcileControl {
    fn admits_new_pressure(&self, pressure: Option<(u64, u64)>) -> bool {
        let (Some(previous), Some((settled, limit))) = (self.published_v1_usage, pressure) else {
            return false;
        };
        // Charge at least half a bucket of new, settled growth per early
        // walk. Repeated denials at an unchanged balance stay throttled.
        limit != 0 && settled.saturating_sub(previous) >= limit.div_ceil(2)
    }
}

#[derive(Clone)]
struct ReconcileJob {
    store: Arc<ECStore>,
    bucket: String,
    bucket_incarnation: Uuid,
    quota_revision: OffsetDateTime,
    sharded: Option<ShardedRecount>,
    v1_pressure: Option<V1Pressure>,
}

#[derive(Clone)]
struct ShardedRecount {
    limit: u64,
    metadata_guard: std::sync::Weak<NamespaceLockGuard>,
    refunded: tokio::sync::watch::Sender<()>,
}

type ReconcileKey = (Uuid, String, Uuid, i128);

fn active_reconciliations() -> &'static std::sync::Mutex<HashSet<ReconcileKey>> {
    static ACTIVE: std::sync::OnceLock<std::sync::Mutex<HashSet<ReconcileKey>>> = std::sync::OnceLock::new();
    ACTIVE.get_or_init(Default::default)
}

struct ActiveReconciliation(ReconcileKey);

impl Drop for ActiveReconciliation {
    fn drop(&mut self) {
        active_reconciliations()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.0);
    }
}

/// Start the same fenced recount used for a missing ledger as soon as the
/// admin mutation commits. Writers still fail closed until it publishes.
pub(crate) fn bootstrap_v1_quota(
    store: &Arc<ECStore>,
    bucket: &str,
    incarnation: Uuid,
    revision: OffsetDateTime,
    quota: &super::BucketQuota,
) {
    if quota.uses_durable_reservations()
        && !quota.uses_sharded_reservations()
        && quota.get_quota_limit().is_some_and(|limit| limit > 0)
    {
        ReconcileJob::new(Arc::clone(store), bucket.to_owned(), incarnation, revision).schedule();
    }
}

impl ReconcileJob {
    fn new(store: Arc<ECStore>, bucket: String, bucket_incarnation: Uuid, quota_revision: OffsetDateTime) -> Self {
        Self {
            store,
            bucket,
            bucket_incarnation,
            quota_revision,
            sharded: None,
            v1_pressure: None,
        }
    }

    fn schedule(self) {
        let key = (
            self.store.id,
            self.bucket.clone(),
            self.bucket_incarnation,
            self.quota_revision.unix_timestamp_nanos(),
        );
        if !active_reconciliations()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(key.clone())
        {
            return;
        }
        let owner = ActiveReconciliation(key);
        // The owner carries no object, metadata, lifecycle or reservation guard.
        // Cancellation of the rejected request cannot cancel its reconciliation.
        tokio::spawn(async move {
            let _owner = owner;
            if let Err(error) = self.run().await {
                warn!(event = EVENT_QUOTA_RECONCILIATION, component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_QUOTA, state = "deferred", bucket = %self.bucket,
                    error = %error, "Quota reconciliation deferred");
            }
        });
    }

    fn control_object(&self) -> String {
        reconcile_control_object(&ledger_object(&self.bucket), self.bucket_incarnation)
    }

    // This is a namespace lock only. The durable throttle stays at its
    // original key, where deletion and migration fence the physical write.
    fn owner_object(&self) -> String {
        format!("quota-reconcile-owner/{}/{}", self.bucket, self.bucket_incarnation)
    }

    fn save_control<'a>(
        &'a self,
        object: &'a str,
        control: &'a ReconcileControl,
        guard: &'a Arc<NamespaceLockGuard>,
        owner: &'a NamespaceLockGuard,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if guard.is_lock_lost() || guard.is_released() || owner.is_lock_lost() || owner.is_released() {
                return Err(StorageError::SlowDown);
            }
            let mut opts = ObjectOptions {
                max_parity: true,
                no_lock: true,
                ..Default::default()
            };
            let _ = opts.set_quota_admission(0, u64::MAX);
            opts.add_owned_write_lock(Arc::clone(guard), RUSTFS_META_BUCKET, object);
            if let Some(signal) = crate::core::pools::decommission_lock_lost_signal(owner) {
                opts.add_namespace_lock_lost_signal(signal);
            }
            opts.write_completion = crate::object_api::WriteCompletion::TailDrained;
            save_config_with_opts(Arc::clone(&self.store), object, serde_json::to_vec(control)?, &opts).await
        })
    }

    fn early_v1_walk(&self) -> bool {
        self.v1_pressure.is_some_and(|pressure| pressure.retry_usage.is_none())
    }

    async fn has_new_v1_pressure(&self, control: &ReconcileControl) -> Result<bool> {
        let Some(pressure) = self.v1_pressure else {
            return Ok(false);
        };
        let retry_usage = pressure
            .retry_usage
            .filter(|_| control.early_v1_walk && control.published_v1_usage.is_some());
        let new_growth = control.admits_new_pressure(Some((pressure.settled, pressure.limit)));
        if retry_usage.is_none() && !new_growth {
            return Ok(false);
        }
        // Another node may have published a lower balance between admission
        // and ownership. Read it under owner -> ledger, outside the control lock.
        let object = ledger_object(&self.bucket);
        let lock = self.store.new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
        let guard = lock.get_read_lock(get_lock_acquire_timeout()).await?;
        let Some(ledger) = load_v1_ledger_if_present(&self.store, &object).await? else {
            return Ok(false);
        };
        Ok(!guard.is_lock_lost()
            && ledger.matches(self.bucket_incarnation, self.quota_revision)
            && (retry_usage.is_some_and(|minimum| ledger.accounted_usage >= minimum)
                || (new_growth && control.admits_new_pressure(Some((ledger.settled_usage()?, pressure.limit))))))
    }

    fn run(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            // Own the scan independently of the two short control writes.
            // Neither control critical section takes lifecycle or ledger locks.
            let ownership = self.store.new_ns_lock(RUSTFS_META_BUCKET, &self.owner_object()).await?;
            let Ok(owner) = ownership.get_write_lock_quiet(Duration::from_millis(50)).await else {
                return Ok(());
            };
            let control_object = self.control_object();
            let lock = self.store.new_ns_lock(RUSTFS_META_BUCKET, &control_object).await?;
            let Ok(guard) = lock.get_write_lock_quiet(Duration::from_millis(50)).await else {
                return Ok(());
            };
            let mut guard = Arc::new(guard);
            let now = now_unix();
            match read_config_no_lock(Arc::clone(&self.store), &control_object).await {
                Ok(bytes) => {
                    let control: ReconcileControl = serde_json::from_slice(&bytes)?;
                    if control.bucket_incarnation != self.bucket_incarnation {
                        return Err(StorageError::PartMissingOrCorrupt);
                    }
                    // A previous quota revision's throttle does not apply: the new
                    // revision needs its own scan and overwrites the object below.
                    if control.quota_revision_unix_nanos == self.quota_revision.unix_timestamp_nanos()
                        && control.next_attempt_at > now
                    {
                        drop(guard);
                        if !self.has_new_v1_pressure(&control).await? {
                            return Ok(());
                        }
                        guard = Arc::new(lock.get_write_lock(get_lock_acquire_timeout()).await?);
                        // Retirement can remove the control while we read the ledger.
                        match read_config_no_lock(Arc::clone(&self.store), &control_object).await {
                            Ok(current) if current == bytes => {}
                            Ok(_) | Err(StorageError::ConfigNotFound) => return Ok(()),
                            Err(error) => return Err(error),
                        }
                    }
                }
                Err(StorageError::ConfigNotFound) => {}
                Err(error) => return Err(error),
            }
            // A queued job may not start until after retirement has removed
            // its throttle. The control writer serializes this check with
            // cleanup, which follows durable retirement publication.
            if crate::bucket::retirement::is_retired(Arc::clone(&self.store), &self.bucket, self.bucket_incarnation).await? {
                return Err(StorageError::PreconditionFailed);
            }
            fence_namespace_mutations(&self.store, RUSTFS_META_BUCKET, &control_object, None).await?;
            let mut control = ReconcileControl {
                bucket_incarnation: self.bucket_incarnation,
                quota_revision_unix_nanos: self.quota_revision.unix_timestamp_nanos(),
                next_attempt_at: now.saturating_add(RECONCILE_RETRY_SECONDS),
                published_v1_usage: None,
                early_v1_walk: false,
            };
            // Persist the throttle before work, including bootstrap and failed scans.
            self.save_control(&control_object, &control, &guard, &owner).await?;
            drop(guard);
            // Only the current owner may retry an ambiguous overlap, once.
            // Both walks share the original durable throttle.
            let result = match self.scan_and_publish(&owner, true).await {
                Ok(V1ReconcileOutcome::RetryOverlap) if owner.is_lock_lost() => Err(StorageError::SlowDown),
                Ok(V1ReconcileOutcome::RetryOverlap) => self.scan_and_publish(&owner, false).await,
                result => result,
            };
            // The throttle prevents repeated denials from scheduling more work.
            // A scan refused because the bucket generation
            // or its quota no longer matches writes nothing back: the retirement
            // cleanup may already have removed this object.
            if !matches!(result, Err(StorageError::PreconditionFailed)) {
                let guard = Arc::new(lock.get_write_lock(get_lock_acquire_timeout()).await?);
                // Retirement or a replacement can win while the scan runs.
                // Never recreate a removed throttle or overwrite a different revision.
                match read_config_no_lock(Arc::clone(&self.store), &control_object).await {
                    Ok(bytes) if bytes == serde_json::to_vec(&control)? => {}
                    Ok(_) | Err(StorageError::ConfigNotFound) => return result.map(|_| ()),
                    Err(error) => return Err(error),
                }
                let (published_v1_usage, deferred_for_previous_revision) = match &result {
                    Ok(V1ReconcileOutcome::Published(usage)) => (Some(*usage), false),
                    Ok(V1ReconcileOutcome::DeferredForPreviousRevision) => (None, true),
                    Ok(V1ReconcileOutcome::NotPublished | V1ReconcileOutcome::RetryOverlap) | Err(_) => (None, false),
                };
                control.published_v1_usage = published_v1_usage;
                control.early_v1_walk = control.published_v1_usage.is_some() && self.early_v1_walk();
                control.next_attempt_at = if deferred_for_previous_revision {
                    0
                } else {
                    now_unix().saturating_add(RECONCILE_RETRY_SECONDS)
                };
                self.save_control(&control_object, &control, &guard, &owner).await?;
            }
            result.map(|_| ())
        })
    }

    /// Take a short authoritative configuration snapshot without recursively
    /// acquiring a reader behind a queued metadata/lifecycle writer.
    fn configuration_snapshot(&self) -> BoxFuture<'_, Result<Arc<ObjectLockConfigSnapshot>>> {
        Box::pin(async move {
            let snapshot = self.store.object_lock_config_snapshot_for_single_put(&self.bucket).await?;
            let guard = snapshot
                .metadata_transaction_guard_for(self.store.id, &self.bucket, Some(self.bucket_incarnation))
                .ok_or(StorageError::PreconditionFailed)?;
            let opts = ObjectOptions {
                expected_bucket_incarnation_id: Some(self.bucket_incarnation),
                object_lock_config_snapshot: Some(Arc::clone(&snapshot)),
                ..Default::default()
            };
            let (quota, incarnation, revision) = metadata_sys::get_quota_config_and_incarnation_from_disk_for_options_in(
                &self.store.ctx,
                &self.bucket,
                &opts,
                &guard,
            )
            .await?;
            if incarnation != self.bucket_incarnation
                || revision != self.quota_revision
                || !quota.as_ref().is_some_and(|quota| {
                    quota.uses_durable_reservations()
                        && quota.uses_sharded_reservations() == self.sharded.is_some()
                        && self.sharded.as_ref().is_none_or(|plan| quota.quota == Some(plan.limit))
                })
            {
                return Err(StorageError::PreconditionFailed);
            }
            Ok(snapshot)
        })
    }

    // A denied refill already checked every funded shard. Recount off the request
    // path, taking no allocator, shard or metadata lock across the bucket walk.
    async fn recount_shards(&self, owner: &NamespaceLockGuard, plan: &ShardedRecount) -> Result<()> {
        struct Probe {
            index: u16,
            guards: Vec<(Uuid, NamespaceLockGuard)>,
            cursor: Option<Uuid>,
        }

        let base = ledger_object(&self.bucket);
        let path = allocator_object(&base, self.bucket_incarnation, self.quota_revision);
        let mut seeds = [None; SHARDED_LEDGER_COUNT as usize];
        let mut refunded = false;
        let mut visit = async |usage: Option<&[u64]>, probe: Option<Probe>| -> Result<Vec<_>> {
            let mut pending = Vec::new();
            // Reusing a waiting caller's read guard avoids queuing behind a
            // metadata writer. After cancellation verify the epoch from disk.
            let caller = plan.metadata_guard.upgrade();
            let configuration = if caller.is_none() {
                Some(self.configuration_snapshot().await?)
            } else {
                None
            };
            let lock = self.store.new_ns_lock(RUSTFS_META_BUCKET, &path).await?;
            let allocator_guard = lock.get_read_lock(get_lock_acquire_timeout()).await?;
            let allocator = load_allocator_locked(Arc::clone(&self.store), &path).await?;
            if !allocator.matches(self.bucket_incarnation, self.quota_revision, plan.limit) {
                return Err(StorageError::PreconditionFailed);
            }
            for index in 0..SHARDED_LEDGER_COUNT {
                if probe.as_ref().is_some_and(|probe| probe.index != index) {
                    continue;
                }
                let seed = &mut seeds[usize::from(index)];
                let target = if let Some(usage) = usage {
                    let Some((revision, before)) = *seed else { continue };
                    let live = usage[usize::from(index)];
                    if live >= before {
                        continue;
                    }
                    Some((revision, live))
                } else {
                    if !allocator.grants.values().any(|grant| grant.shard_index == index) {
                        continue;
                    }
                    None
                };
                let object = shard_object(&base, index, self.bucket_incarnation, self.quota_revision);
                let lock = self.store.new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
                let guard = Arc::new(lock.get_write_lock(get_lock_acquire_timeout()).await?);
                let load = || {
                    load_current_shard_locked(
                        Arc::clone(&self.store),
                        &object,
                        self.bucket_incarnation,
                        self.quota_revision,
                        index,
                        MissingShard::Recover(&self.bucket),
                        &allocator,
                    )
                };
                // Ordinary denials must not revoke leases on donors that need no change.
                if target.is_none() && probe.is_none() {
                    let (shard, _) = load().await?;
                    if !shard.reservations.is_empty() {
                        let (candidates, cursor) = shard.reap_candidates(now_unix());
                        if !candidates.is_empty() {
                            pending.push((index, object, candidates, cursor));
                        }
                        continue;
                    }
                    if shard.accounted_usage == 0 {
                        continue;
                    }
                    if !shard.admission_revision.is_nil() {
                        *seed = Some((shard.admission_revision, shard.accounted_usage));
                        continue;
                    }
                }
                fence_namespace_mutations(&self.store, RUSTFS_META_BUCKET, &object, None).await?;
                let (mut shard, _) = load().await?;
                let check_guards = || {
                    if owner.is_lock_lost()
                        || allocator_guard.is_lock_lost()
                        || guard.is_lock_lost()
                        || caller.as_ref().is_some_and(|guard| guard.is_lock_lost())
                        || configuration.as_ref().is_some_and(|c| {
                            !c.is_valid_for_destructive_put(self.store.id, &self.bucket, self.bucket_incarnation)
                        })
                    {
                        Err(StorageError::SlowDown)
                    } else {
                        Ok(())
                    }
                };
                check_guards()?;
                if let Some(probe) = &probe {
                    let before = shard.accounted_usage;
                    if !shard
                        .reap_orphans(&self.store, &self.bucket, &probe.guards, probe.cursor)
                        .await?
                    {
                        continue;
                    }
                    check_guards()?;
                    refunded |= shard.accounted_usage < before;
                } else if !shard.reservations.is_empty() || shard.accounted_usage == 0 {
                    continue;
                }
                if let Some((revision, live)) = target {
                    if shard.admission_revision != revision || live >= shard.accounted_usage {
                        continue;
                    }
                    shard.accounted_usage = live;
                    refunded = true;
                } else if shard.reservations.is_empty() && shard.accounted_usage > 0 {
                    // Establish a fresh revision after fencing a publication, or for a
                    // lazy bootstrap or legacy writer. An old writer drops it again.
                    shard.admission_revision = Uuid::new_v4();
                    *seed = Some((shard.admission_revision, shard.accounted_usage));
                }
                save_shard_locked(Arc::clone(&self.store), &object, &shard, &guard, &allocator_guard).await?;
            }
            Ok(pending)
        };
        // A writer holds its operation lock before the allocator and shard. Probe
        // only after dropping both ledger locks, then fence and reload the donor.
        // A commit-started orphan stays charged until the walk below proves a refund.
        for (index, object, candidates, cursor) in visit(None, None).await? {
            let full_batch = candidates.len() == MAX_ORPHAN_PROBES_PER_WRITE;
            let guards = probe_quota_operations(&self.store, &object, candidates, Duration::from_millis(50)).await?;
            if !guards.is_empty() || full_batch {
                visit(None, Some(Probe { index, guards, cursor })).await?;
            }
        }
        #[cfg(test)]
        tests::pause_reconciliation(&self.bucket, tests::ReconcilePauseStage::BeforeScan).await?;
        let mut usages = [0; SHARDED_LEDGER_COUNT as usize];
        exact_bucket_usage(&self.store, &self.bucket, Some(&mut usages)).await?;
        #[cfg(test)]
        tests::pause_reconciliation(&self.bucket, tests::ReconcilePauseStage::BeforePublish).await?;
        visit(Some(&usages), None).await?;
        if refunded {
            let _ = plan.refunded.send(());
        }
        Ok(())
    }

    fn scan_and_publish<'a>(
        &'a self,
        owner: &'a NamespaceLockGuard,
        retry_overlap: bool,
    ) -> BoxFuture<'a, Result<V1ReconcileOutcome>> {
        Box::pin(async move {
            if let Some(plan) = &self.sharded {
                return self
                    .recount_shards(owner, plan)
                    .await
                    .map(|()| V1ReconcileOutcome::NotPublished);
            }
            let ledger_object = ledger_object(&self.bucket);
            let seed = {
                // Lock order: reconcile owner, lifecycle, metadata, ledger.
                // Request paths never wait for the reconcile owner.
                let _configuration = self.configuration_snapshot().await?;
                let guard = lock_v1_recount(&self.store, &ledger_object).await?;
                match load_ledger_locked(Arc::clone(&self.store), &ledger_object).await {
                    Ok(mut ledger) => {
                        let matches = ledger.matches(self.bucket_incarnation, self.quota_revision);
                        // A pool move publishes metadata without a reservation, so
                        // only a single-pool store may count across concurrent writes.
                        let overlapping = self.store.single_pool() && matches;
                        if !overlapping && !ledger.reservations.is_empty() {
                            return Ok(if matches {
                                V1ReconcileOutcome::NotPublished
                            } else {
                                V1ReconcileOutcome::DeferredForPreviousRevision
                            });
                        }
                        let overlap = if overlapping {
                            let token = Uuid::new_v4();
                            // admitted_usage() already proved pending growth <= accounted.
                            let base = ledger.settled_usage()?;
                            ledger.scan_seed = Some(token);
                            Some((token, base))
                        } else {
                            None
                        };
                        // Seed a non-nil token even for a legacy ledger. An old
                        // node drops these fields on write and cannot pass either check.
                        fence_namespace_mutations(&self.store, RUSTFS_META_BUCKET, &ledger_object, None).await?;
                        save_ledger_locked(Arc::clone(&self.store), &ledger_object, &mut ledger, &guard).await?;
                        match overlap {
                            Some((token, base)) => ScanSeed::Overlapping {
                                token,
                                base,
                                writer_revision: ledger.writer_revision,
                            },
                            None => ScanSeed::Strict(ledger.writer_revision),
                        }
                    }
                    Err(StorageError::ConfigNotFound) => ScanSeed::Missing,
                    Err(error) => return Err(error),
                }
            };
            #[cfg(test)]
            tests::pause_reconciliation(&self.bucket, tests::ReconcilePauseStage::BeforeScan).await?;
            // Only the independent reconcile owner is held during this whole-bucket
            // walk. A strict seed is invalidated by any concurrent ledger write. An
            // overlapping seed instead keeps every growth admitted after it: each
            // version live at publication was either read with its key or written
            // by a reservation pending at the seed or admitted after it, so the
            // published balance can only over-count.
            let usage = exact_bucket_usage(&self.store, &self.bucket, None).await?;
            #[cfg(test)]
            tests::pause_reconciliation(&self.bucket, tests::ReconcilePauseStage::BeforePublish).await?;
            let configuration = self.configuration_snapshot().await?;
            let guard = lock_v1_recount(&self.store, &ledger_object).await?;
            let loaded = load_ledger_locked(Arc::clone(&self.store), &ledger_object).await;
            #[cfg(test)]
            tests::pause_reconciliation(&self.bucket, tests::ReconcilePauseStage::LedgerLoaded).await?;
            let mut published = match (loaded, seed) {
                (
                    Ok(mut ledger),
                    ScanSeed::Overlapping {
                        token,
                        base,
                        writer_revision,
                    },
                ) => {
                    if ledger.scan_seed != Some(token) || !ledger.matches(self.bucket_incarnation, self.quota_revision) {
                        return Ok(V1ReconcileOutcome::NotPublished);
                    }
                    // Only reserve and abort move the balance, so this is the growth
                    // pending at the seed plus every growth admitted since, net of aborts.
                    let growth = ledger
                        .accounted_usage
                        .checked_sub(base)
                        .ok_or(StorageError::PartMissingOrCorrupt)?;
                    // Settlement alone cannot tell whether a rename preceded the
                    // walk. A pending charge could even abort. If the increase
                    // could already be in the walk, take a fresh seed and rescan.
                    // A second overlap keeps the conservative charge.
                    if retry_overlap && usage > base && usage <= ledger.accounted_usage {
                        let writers: Vec<_> = ledger
                            .reservations
                            .iter()
                            .filter(|(_, reservation)| reservation.commit_started && reservation.growth() > 0)
                            .map(|(id, _)| *id)
                            .take(ORPHAN_PROBE_CONCURRENCY)
                            .collect();
                        if !writers.is_empty() || ledger.settled_usage()? > base {
                            // Writers hold their operation lock before taking the
                            // ledger. Let one bounded batch settle outside both locks.
                            drop(guard);
                            drop(configuration);
                            if !writers.is_empty() {
                                drop(
                                    probe_quota_operations(&self.store, &ledger_object, writers, get_lock_acquire_timeout())
                                        .await?,
                                );
                            }
                            return Ok(V1ReconcileOutcome::RetryOverlap);
                        }
                    }
                    ledger.accounted_usage = usage.checked_add(growth).ok_or(StorageError::PartMissingOrCorrupt)?;
                    ledger.scan_seed = None;
                    // A write after the seed may have shrunk a key the walk already read.
                    if ledger.writer_revision == writer_revision {
                        ledger.reconcile_required = false;
                    }
                    ledger
                }
                (Ok(ledger), ScanSeed::Strict(expected))
                    if expected == ledger.writer_revision
                        && !ledger.writer_revision.is_nil()
                        && ledger.reservations.is_empty() =>
                {
                    QuotaLedger::new(self.bucket_incarnation, self.quota_revision, usage)
                }
                (Err(StorageError::ConfigNotFound), ScanSeed::Missing) => {
                    QuotaLedger::new(self.bucket_incarnation, self.quota_revision, usage)
                }
                (Ok(_) | Err(StorageError::ConfigNotFound), _) => return Ok(V1ReconcileOutcome::NotPublished),
                (Err(error), _) => return Err(error),
            };
            if owner.is_lock_lost()
                || !configuration.is_valid_for_destructive_put(self.store.id, &self.bucket, self.bucket_incarnation)
            {
                return Err(StorageError::SlowDown);
            }
            fence_namespace_mutations(&self.store, RUSTFS_META_BUCKET, &ledger_object, None).await?;
            save_ledger_locked(Arc::clone(&self.store), &ledger_object, &mut published, &guard).await?;
            Ok(V1ReconcileOutcome::Published(published.accounted_usage))
        })
    }
}

/// Result of a single reconciliation scan attempt.
#[derive(Clone, Copy)]
enum V1ReconcileOutcome {
    /// A write could be included in both the walk and the charge since its seed.
    RetryOverlap,
    /// Published a V1 ledger with this accounted usage.
    Published(u64),
    /// No V1 ledger was published (sharded recount, active multi-pool reservations, or CAS loss).
    NotPublished,
    /// Deferred before walking because a previous revision/incarnation ledger still has reservations.
    DeferredForPreviousRevision,
}

/// What a recount recorded under the ledger lock before its walk.
#[derive(Clone, Copy)]
enum ScanSeed {
    /// No ledger existed; publication requires that it is still absent.
    Missing,
    /// Publication requires this writer revision and no pending reservation.
    Strict(Uuid),
    /// Publication requires the seed token to survive and adds the growth
    /// admitted since `base`, the seed's balance minus its pending growth.
    Overlapping { token: Uuid, base: u64, writer_revision: Uuid },
}

/// Version kept by the quota metric; a version awaiting replication purge is
/// already deleted for S3 listing and for usage.
fn counts_toward_quota(version: &rustfs_filemeta::FileInfo) -> bool {
    version.version_purge_status().is_empty()
}

/// Sum the quota size of every live version, reading all versions of a key
/// from one merged metadata entry so a concurrent overwrite cannot move a
/// version past a page cursor inside that key.
fn exact_bucket_usage<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    mut shards: Option<&'a mut [u64; SHARDED_LEDGER_COUNT as usize]>,
) -> BoxFuture<'a, Result<u64>> {
    Box::pin(async move {
        crate::store::list_objects::observe_scanner_namespace_mutations(bucket, 1);
        let (sender, mut receiver) = mpsc::channel(100);
        let options = StorageWalkOptions::<fn(&rustfs_filemeta::FileInfo) -> bool> {
            filter: Some(counts_toward_quota),
            ..Default::default()
        };
        let walk = Arc::clone(store).walk_authoritative(tokio_util::sync::CancellationToken::new(), bucket, "", sender, options);
        let total = async {
            let mut total = 0_u64;
            #[cfg(test)]
            let mut entries = 0_usize;
            while let Some(entry) = receiver.recv().await {
                if let Some(error) = entry.err {
                    return Err(error);
                }
                let version = entry.item.ok_or(StorageError::PartMissingOrCorrupt)?;
                #[cfg(test)]
                {
                    entries += 1;
                    tests::pause_reconciliation_during_scan(bucket, entries).await?;
                }
                if version.delete_marker || (version.is_dir && shards.is_none()) {
                    continue;
                }
                let size = logical_object_size(&version)?;
                total = total.checked_add(size).ok_or(StorageError::PartMissingOrCorrupt)?;
                if let Some(shards) = shards.as_deref_mut() {
                    // The walk excludes synthetic directories. Count real keys with a leading slash, too.
                    shards[usize::from(shard_index(&version.name))] += size;
                }
            }
            Ok(total)
        };
        let (walk, total) = tokio::join!(walk, total);
        let total = total?;
        walk?;
        Ok(total)
    })
}

fn reconcile_shard_exact<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    shard: &'a mut QuotaShardLedger,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        if !shard.reservations.is_empty() {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        shard.accounted_usage = exact_shard_usage(store, bucket, shard.shard_index).await?;
        if shard.accounted_usage > shard.credit_limit()? {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        shard.reconcile_required = false;
        Ok(())
    })
}

fn exact_shard_usage<'a>(store: &'a Arc<ECStore>, bucket: &'a str, target_shard: u16) -> BoxFuture<'a, Result<u64>> {
    Box::pin(async move {
        let usages = exact_shard_usages(store, bucket).await?;
        usages
            .get(usize::from(target_shard))
            .copied()
            .ok_or(StorageError::PartMissingOrCorrupt)
    })
}

fn exact_shard_usages<'a>(store: &'a Arc<ECStore>, bucket: &'a str) -> BoxFuture<'a, Result<Vec<u64>>> {
    Box::pin(async move {
        let mut marker = None;
        let mut version_marker = None;
        let mut usages = vec![0_u64; usize::from(SHARDED_LEDGER_COUNT)];
        loop {
            let page = Arc::clone(store)
                .list_object_versions(bucket, "", marker.clone(), version_marker.clone(), None, 1_000)
                .await?;
            for object in page.objects {
                let shard = usize::from(shard_index(object.name.as_str()));
                usages[shard] = usages[shard]
                    .checked_add(logical_object_size(&object)?)
                    .ok_or(StorageError::PartMissingOrCorrupt)?;
            }
            if !page.is_truncated {
                return Ok(usages);
            }
            let next = (page.next_marker, page.next_version_idmarker);
            if next.0.is_none() || (next.0.as_ref(), next.1.as_ref()) == (marker.as_ref(), version_marker.as_ref()) {
                return Err(StorageError::PartMissingOrCorrupt);
            }
            (marker, version_marker) = next;
        }
    })
}

fn ledger_object(bucket: &str) -> String {
    format!("{CONFIG_PREFIX}/quota-ledger/{bucket}.json")
}

fn operation_lock_object(ledger_object: &str, operation_id: Uuid) -> String {
    format!("{ledger_object}.operations/{operation_id}")
}

fn allocator_object(ledger_object: &str, bucket_incarnation: Uuid, quota_revision: OffsetDateTime) -> String {
    format!(
        "{ledger_object}.allocator.{bucket_incarnation}.{}.json",
        quota_revision.unix_timestamp_nanos()
    )
}

fn shard_object(ledger_object: &str, shard_index: u16, bucket_incarnation: Uuid, quota_revision: OffsetDateTime) -> String {
    format!(
        "{ledger_object}.shards/{bucket_incarnation}/{}.{shard_index:02}.json",
        quota_revision.unix_timestamp_nanos()
    )
}

fn shard_index(object: &str) -> u16 {
    let object = rustfs_utils::path::encode_dir_object_ref(object);
    let digest = Sha256::digest(object.as_bytes());
    u16::from_be_bytes([digest[0], digest[1]]) % SHARDED_LEDGER_COUNT
}

fn shard_may_be_created(allocator: &QuotaAllocatorLedger, shard_index: u16) -> bool {
    allocator
        .grants
        .values()
        .filter(|grant| grant.shard_index == shard_index)
        .all(|grant| grant.initial_usage > 0)
}

fn bootstrap_sharded_allocator<'a>(
    data: &'a ShardedReservationData,
    allocator_guard: &'a Arc<NamespaceLockGuard>,
) -> BoxFuture<'a, Result<QuotaAllocatorLedger>> {
    Box::pin(async move {
        let store = &data.store;
        let quota_limit = data.quota_limit;
        for candidate in 0..SHARDED_LEDGER_COUNT {
            let object = shard_object(&data.ledger_object, candidate, data.bucket_incarnation, data.quota_revision);
            match read_ledger_record(Arc::clone(store), &object).await {
                Ok(_) => return Err(StorageError::PartMissingOrCorrupt),
                Err(StorageError::ConfigNotFound) => {}
                Err(err) => return Err(err),
            }
        }
        check_allocator_lock(allocator_guard, &data.allocator_object)?;
        let shard_usages = exact_shard_usages(store, &data.bucket).await?;
        let usage = shard_usages
            .iter()
            .try_fold(0_u64, |total, usage| total.checked_add(*usage).ok_or(StorageError::PartMissingOrCorrupt))?;
        if usage > quota_limit {
            return Err(StorageError::QuotaExceeded {
                current: usage,
                limit: quota_limit,
            });
        }
        let mut allocator = QuotaAllocatorLedger::new(data.bucket_incarnation, data.quota_revision, quota_limit);
        for (shard_index, initial_usage) in shard_usages.into_iter().enumerate() {
            if initial_usage == 0 {
                continue;
            }
            let shard_index = u16::try_from(shard_index).map_err(|_| StorageError::PartMissingOrCorrupt)?;
            // Bootstrap grants can survive until all unissued credit is spent.
            // Shape them so a later shrink can return whole grants even then.
            for amount in split_issued_grant_amounts(initial_usage, initial_usage, initial_usage) {
                allocator.grants.insert(
                    Uuid::new_v4(),
                    AllocatorGrant {
                        shard_index,
                        amount,
                        initial_usage: amount,
                    },
                );
            }
        }
        allocator.generation = SHARDED_BOOTSTRAP_GENERATION;
        save_allocator_locked(Arc::clone(store), &data.allocator_object, &allocator, allocator_guard).await?;
        Ok(allocator)
    })
}

// Only an absent object can authorize bootstrap or lazy shard creation.
async fn read_ledger_record(store: Arc<ECStore>, object: &str) -> Result<Vec<u8>> {
    let (bytes, _) = crate::config::com::read_config_no_lock_preserve_empty_with_metadata(store, object).await?;
    if bytes.is_empty() {
        return Err(StorageError::PartMissingOrCorrupt);
    }
    Ok(bytes)
}

fn load_allocator_locked(store: Arc<ECStore>, object: &str) -> BoxFuture<'_, Result<QuotaAllocatorLedger>> {
    Box::pin(async move {
        let data = read_ledger_record(store, object).await?;
        let allocator: QuotaAllocatorLedger = serde_json::from_slice(&data)?;
        if allocator.version != SHARDED_LEDGER_FORMAT_VERSION {
            return Err(StorageError::CorruptedFormat);
        }
        if allocator.issued_bytes()? > allocator.quota_limit {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        Ok(allocator)
    })
}

fn load_shard_locked(store: Arc<ECStore>, object: &str) -> BoxFuture<'_, Result<QuotaShardLedger>> {
    Box::pin(async move {
        let data = read_ledger_record(store, object).await?;
        let shard: QuotaShardLedger = serde_json::from_slice(&data)?;
        if shard.version != SHARDED_LEDGER_FORMAT_VERSION {
            return Err(StorageError::CorruptedFormat);
        }
        shard
            .credit_limit()?
            .checked_sub(shard.accounted_usage)
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        Ok(shard)
    })
}

enum MissingShard<'a> {
    Reject,
    FreshBootstrap,
    Recover(&'a str),
    Snapshot,
    SettledSnapshot,
}

fn load_current_shard_locked<'a>(
    store: Arc<ECStore>,
    object: &'a str,
    bucket_incarnation: Uuid,
    quota_revision: OffsetDateTime,
    shard_index: u16,
    missing: MissingShard<'a>,
    allocator: &'a QuotaAllocatorLedger,
) -> BoxFuture<'a, Result<(QuotaShardLedger, bool)>> {
    Box::pin(async move {
        let (mut shard, created) = match load_shard_locked(Arc::clone(&store), object).await {
            Ok(shard) if shard.matches(bucket_incarnation, quota_revision, shard_index) => (shard, false),
            Ok(_) => return Err(StorageError::PartMissingOrCorrupt),
            Err(StorageError::ConfigNotFound)
                if !matches!(missing, MissingShard::Reject) && shard_may_be_created(allocator, shard_index) =>
            {
                (QuotaShardLedger::new(bucket_incarnation, quota_revision, shard_index), true)
            }
            Err(StorageError::ConfigNotFound) => return Err(StorageError::PartMissingOrCorrupt),
            Err(err) => return Err(err),
        };
        // Adoption overwrites the persisted generation. A v5 sample must first
        // establish that this shard was initialized under the observed allocator.
        if matches!(missing, MissingShard::SettledSnapshot)
            && !created
            && !(SHARDED_BOOTSTRAP_GENERATION..=allocator.generation).contains(&shard.allocator_generation)
        {
            return Err(StorageError::PartMissingOrCorrupt);
        }
        shard.adopt_grants(allocator)?;
        // A populated requester can have growth bundled into its bootstrap grant.
        // Only the original bootstrap holds the allocator lock since the usage scan.
        // On retry, distinguish an interrupted bootstrap from a lost, spent shard.
        if created && shard.available_credit()? > 0 {
            match missing {
                MissingShard::FreshBootstrap => {}
                MissingShard::Recover(bucket)
                    if exact_shard_usage(&store, bucket, shard_index).await? <= shard.accounted_usage => {}
                _ => return Err(StorageError::PartMissingOrCorrupt),
            }
        }
        Ok((shard, created))
    })
}

fn save_allocator_locked<'a>(
    store: Arc<ECStore>,
    object: &'a str,
    allocator: &'a QuotaAllocatorLedger,
    guard: &'a Arc<NamespaceLockGuard>,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        if guard.is_lock_lost() {
            return Err(StorageError::namespace_lock_unavailable("quota_allocator", RUSTFS_META_BUCKET, object));
        }
        let mut opts = ObjectOptions {
            max_parity: true,
            no_lock: true,
            ..Default::default()
        };
        let _ = opts.set_quota_admission(0, u64::MAX);
        opts.add_owned_write_lock(Arc::clone(guard), RUSTFS_META_BUCKET, object);
        opts.write_completion = crate::object_api::WriteCompletion::TailDrained;
        save_config_with_opts(store, object, serde_json::to_vec(allocator)?, &opts).await
    })
}

fn save_shard_locked<'a>(
    store: Arc<ECStore>,
    object: &'a str,
    shard: &'a QuotaShardLedger,
    guard: &'a Arc<NamespaceLockGuard>,
    allocator_guard: &'a NamespaceLockGuard,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        if guard.is_lock_lost() || allocator_guard.is_lock_lost() {
            return Err(StorageError::namespace_lock_unavailable("quota_shard", RUSTFS_META_BUCKET, object));
        }
        let mut opts = ObjectOptions {
            max_parity: true,
            no_lock: true,
            ..Default::default()
        };
        let _ = opts.set_quota_admission(0, u64::MAX);
        opts.add_namespace_lock_guard(allocator_guard);
        opts.add_owned_write_lock(Arc::clone(guard), RUSTFS_META_BUCKET, object);
        opts.write_completion = crate::object_api::WriteCompletion::TailDrained;
        save_config_with_opts(store, object, serde_json::to_vec(shard)?, &opts).await
    })
}

fn check_allocator_lock(guard: &NamespaceLockGuard, object: &str) -> Result<()> {
    if guard.is_lock_lost() {
        return Err(StorageError::namespace_lock_unavailable("quota_allocator", RUSTFS_META_BUCKET, object));
    }
    Ok(())
}

fn select_returned_grants(shard: &QuotaShardLedger, needed: u64) -> Result<(Vec<Uuid>, u64)> {
    let mut spare = shard.available_credit()?;
    let eligible = shard.grants.iter().filter(|&(_, amount)| *amount <= spare);
    // Match the descending order used for multiple returns. Keeping the small
    // grants lets a final partial replacement fit the remaining swap budget.
    if let Some((&id, &amount)) = eligible
        .clone()
        .filter(|&(_, amount)| *amount >= needed)
        .max_by_key(|(_, amount)| *amount)
    {
        return Ok((vec![id], amount));
    }
    let mut eligible = eligible.map(|(&id, &amount)| (id, amount)).collect::<Vec<_>>();
    eligible.sort_unstable_by_key(|&(id, amount)| (std::cmp::Reverse(amount), id));
    let mut returned = Vec::new();
    let mut credit = 0;
    for (id, amount) in eligible {
        if amount <= spare {
            returned.push(id);
            spare -= amount;
            credit += amount;
            if credit >= needed {
                break;
            }
        }
    }
    Ok((returned, credit))
}

impl ECStore {
    /// Repair readable quota replicas missed while a peer was away. Cached
    /// configuration selects objects only. Read repair revalidates the current
    /// version under its normal locks and never bootstraps or settles a ledger.
    pub async fn repair_quota_replicas_on_startup(
        self: &Arc<Self>,
        cancel: &tokio_util::sync::CancellationToken,
        admission: Option<&Arc<rustfs_concurrency::adaptive::NodeAdmission>>,
    ) {
        if cancel.is_cancelled() {
            return;
        }
        let Ok(metadata) = self.cached_bucket_metadata().await else { return };
        let mut buckets = metadata
            .into_iter()
            .filter_map(|meta| {
                let quota = meta.quota_config.as_ref()?;
                if !quota.uses_durable_reservations() || meta.bucket_incarnation_id.is_nil() {
                    return None;
                }
                let limit = quota.get_quota_limit()?;
                let sharded = quota.uses_sharded_reservations();
                Some((meta, sharded, limit))
            })
            .peekable();
        if cancel.is_cancelled() || buckets.peek().is_none() {
            return;
        }

        // Take the startup election lock before any per-object repair lock.
        // Concurrent restarts share one pass instead of queuing another scan.
        let name = format!("{CONFIG_PREFIX}/quota-ledger/.startup-repair");
        let Ok(lock) = self.new_ns_lock(RUSTFS_META_BUCKET, &name).await else { return };
        let Ok(owner) = lock.get_write_lock_quiet(Duration::from_millis(50)).await else { return };
        let active = || !cancel.is_cancelled() && !owner.is_lock_lost();
        let opts = rustfs_heal_contracts::heal_channel::HealOpts {
            read_repair: true,
            ..Default::default()
        };
        let mut failures = 0usize;
        let mut repair = async |object: &str| {
            if active()
                && !matches!(
                    self.heal_object_with_proof(RUSTFS_META_BUCKET, object, "", &opts).await,
                    Ok(result) if result.error.is_none()
                )
            {
                failures += 1;
            }
        };
        for (meta, sharded, limit) in buckets {
            if !active() {
                break;
            }
            let _permit = match admission {
                None => None,
                Some(admission) => tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    permit = admission.acquire() => Some(permit),
                },
            };
            let id = meta.bucket_incarnation_id;
            let revision = meta.quota_config_updated_at;
            let base = ledger_object(&meta.name);
            if !sharded {
                if let Ok(ledger) = load_ledger_locked(Arc::clone(self), &base).await
                    && ledger.matches(id, revision)
                {
                    repair(&base).await;
                }
                continue;
            }
            let path = allocator_object(&base, id, revision);
            let Ok(allocator) = load_allocator_locked(Arc::clone(self), &path).await else { continue };
            if !allocator.matches(id, revision, limit) {
                continue;
            }
            repair(&path).await;
            for index in 0..SHARDED_LEDGER_COUNT {
                if !active() {
                    break;
                }
                if !allocator.grants.values().any(|grant| grant.shard_index == index) {
                    continue;
                }
                let path = shard_object(&base, index, id, revision);
                if let Ok((_, false)) =
                    load_current_shard_locked(Arc::clone(self), &path, id, revision, index, MissingShard::Snapshot, &allocator)
                        .await
                {
                    repair(&path).await;
                }
            }
        }
        if failures > 0 {
            warn!(
                event = EVENT_QUOTA_REPLICA_REPAIR,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_QUOTA,
                state = "incomplete",
                failures,
                "Quota replica repair incomplete"
            );
        }
    }
}

/// Best-effort read-only snapshot of durable accounted quota usage from the
/// bucket's reservation ledger (v1 single ledger or v2 sharded ledgers).
pub(crate) fn read_durable_accounted_usage<'a>(
    store: Arc<ECStore>,
    bucket: &'a str,
    bucket_incarnation: Uuid,
    quota_revision: OffsetDateTime,
    quota: &'a crate::bucket::quota::BucketQuota,
) -> BoxFuture<'a, Option<u64>> {
    read_durable_usage(store, bucket, bucket_incarnation, quota_revision, quota, LedgerView::Accounted)
        .map(|usage| usage?.used_bytes)
        .boxed()
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LedgerView {
    Accounted,
    Settled,
    Stats,
}

pub(super) struct LedgerUsage {
    pub(super) used_bytes: Option<u64>,
    pub(super) reserved_bytes: Option<u64>,
}

/// Admission charges growth before publication and may retain it across a
/// shrink or uncertain commit. Only settled ledgers can supply a v5 sample.
/// Stats can still report the outstanding growth from a verified ledger.
pub(super) fn read_durable_usage<'a>(
    store: Arc<ECStore>,
    bucket: &'a str,
    bucket_incarnation: Uuid,
    quota_revision: OffsetDateTime,
    quota: &'a crate::bucket::quota::BucketQuota,
    view: LedgerView,
) -> BoxFuture<'a, Option<LedgerUsage>> {
    Box::pin(async move {
        if !quota.uses_durable_reservations() {
            return None;
        }
        let base = ledger_object(bucket);
        if !quota.uses_sharded_reservations() {
            let ledger = load_ledger_locked(store, &base).await.ok()?;
            if !ledger.matches(bucket_incarnation, quota_revision)
                || (view != LedgerView::Accounted && ledger.writer_revision.is_nil())
            {
                return None;
            }
            let settled = ledger.scan_seed.is_none() && !ledger.reconcile_required && ledger.reservations.is_empty();
            return Some(LedgerUsage {
                used_bytes: (view == LedgerView::Accounted || settled).then_some(ledger.accounted_usage),
                reserved_bytes: (view == LedgerView::Stats)
                    .then(|| ledger.pending_growth())
                    .transpose()
                    .ok()?,
            });
        }
        let alloc_path = allocator_object(&base, bucket_incarnation, quota_revision);
        let allocator = load_allocator_locked(Arc::clone(&store), &alloc_path).await.ok()?;
        if allocator.bucket_incarnation != bucket_incarnation
            || allocator.quota_revision_unix_nanos != quota_revision.unix_timestamp_nanos()
        {
            return None;
        }
        // An empty grant map establishes zero only after the bootstrap usage walk.
        if view != LedgerView::Accounted
            && (allocator.generation < SHARDED_BOOTSTRAP_GENERATION || quota.get_quota_limit() != Some(allocator.quota_limit))
        {
            return None;
        }
        let mut funded = [false; SHARDED_LEDGER_COUNT as usize];
        for grant in allocator.grants.values() {
            if view != LedgerView::Accounted
                && (grant.shard_index >= SHARDED_LEDGER_COUNT || grant.amount == 0 || grant.initial_usage > grant.amount)
            {
                return None;
            }
            if let Some(slot) = funded.get_mut(usize::from(grant.shard_index)) {
                *slot = true;
            }
        }
        let mut used_bytes = Some(0_u64);
        let mut reserved_bytes = (view == LedgerView::Stats).then_some(0_u64);
        for index in 0..SHARDED_LEDGER_COUNT {
            if !funded[usize::from(index)] {
                continue;
            }
            let path = shard_object(&base, index, bucket_incarnation, quota_revision);
            let (shard, _) = load_current_shard_locked(
                Arc::clone(&store),
                &path,
                bucket_incarnation,
                quota_revision,
                index,
                if view != LedgerView::Accounted {
                    MissingShard::SettledSnapshot
                } else {
                    MissingShard::Snapshot
                },
                &allocator,
            )
            .await
            .ok()?;
            if shard.reconcile_required || !shard.reservations.is_empty() {
                match view {
                    LedgerView::Accounted => {}
                    LedgerView::Settled => return None,
                    LedgerView::Stats => used_bytes = None,
                }
            }
            if let Some(reserved) = &mut reserved_bytes {
                // Allocator credit is reusable headroom. Only the growth held
                // by open operations is reserved against the bucket's usage.
                let pending = shard
                    .reservations
                    .values()
                    .try_fold(0_u64, |sum, item| sum.checked_add(item.growth()))?;
                if pending > shard.accounted_usage {
                    return None;
                }
                *reserved = reserved.checked_add(pending)?;
            }
            used_bytes = used_bytes.map(|total| total.saturating_add(shard.accounted_usage));
        }
        Some(LedgerUsage {
            used_bytes,
            reserved_bytes,
        })
    })
}

const MAX_HEADROOM_GRANTS: usize = 4;

fn split_issued_grant_amounts(shortfall: u64, total_amount: u64, available: u64) -> Vec<u64> {
    if total_amount == 0 {
        return Vec::new();
    }
    // A smaller grant has to be issued before retiring its predecessor.
    // Halve the refill until the unissued credit can fund even a one-byte
    // shrink of the tail. Larger pieces are at most the sum of the smaller
    // pieces plus one and can be returned whole in descending order.
    let max_tail = available.saturating_sub(total_amount).saturating_add(1);
    if shortfall > max_tail {
        let mut amounts = Vec::with_capacity(total_amount.ilog2() as usize + 1);
        let mut remaining = total_amount;
        while remaining > max_tail {
            amounts.push(remaining.div_ceil(2));
            remaining /= 2;
        }
        amounts.push(remaining);
        return amounts;
    }
    if shortfall == 0 || total_amount <= shortfall {
        return vec![total_amount];
    }
    let mut amounts = Vec::with_capacity(1 + MAX_HEADROOM_GRANTS);
    amounts.push(shortfall);
    let mut remaining = total_amount - shortfall;
    for _ in 0..(MAX_HEADROOM_GRANTS - 1) {
        if remaining <= 1 {
            break;
        }
        let chunk = remaining / 2;
        if chunk == 0 {
            break;
        }
        amounts.push(chunk);
        remaining -= chunk;
    }
    if remaining > 0 {
        amounts.push(remaining);
    }
    amounts
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DonorGrantSwap {
    old_id: Uuid,
    keep_id: Uuid,
    keep_amount: u64,
    freed: u64,
}

/// Plans a mixed-version-safe grant replacement that shrinks a donor's stranded
/// credit without mutating any existing grant ID's amount in place.
///
/// Replaces the smallest remaining grant `(old_id, old_amount)` strictly larger
/// than `spare` with a fresh grant `(keep_id, keep_amount)` where
/// `keep_amount = old_amount - spare`. Publishing `keep_id` in the allocator
/// before rewriting the donor shard preserves exact `(grant_id, amount)`
/// agreement across every durable intermediate state for older readers.
fn plan_donor_grant_swap(shard: &QuotaShardLedger) -> Result<Option<DonorGrantSwap>> {
    let spare = shard.available_credit()?;
    if spare == 0 {
        return Ok(None);
    }
    let Some((&old_id, &old_amount)) = shard
        .grants
        .iter()
        .filter(|&(_, &amount)| amount > spare)
        .min_by_key(|&(&id, &amount)| (amount, id))
    else {
        return Ok(None);
    };
    let keep_amount = old_amount - spare;
    if keep_amount == 0 {
        return Ok(None);
    }
    Ok(Some(DonorGrantSwap {
        old_id,
        keep_id: Uuid::new_v4(),
        keep_amount,
        freed: spare,
    }))
}

fn snapshot_swap_after_whole(shard: &QuotaShardLedger, returned: &[Uuid]) -> Result<Option<(u64, u64)>> {
    let returned_credit = returned.iter().try_fold(0_u64, |total, id| {
        let amount = shard.grants.get(id).copied().ok_or(StorageError::PartMissingOrCorrupt)?;
        total.checked_add(amount).ok_or(StorageError::PartMissingOrCorrupt)
    })?;
    let spare = shard
        .available_credit()?
        .checked_sub(returned_credit)
        .ok_or(StorageError::PartMissingOrCorrupt)?;
    if spare == 0 {
        return Ok(None);
    }
    let Some((&_, &old_amount)) = shard
        .grants
        .iter()
        .filter(|&(id, &amount)| !returned.contains(id) && amount > spare)
        .min_by_key(|&(&id, &amount)| (amount, id))
    else {
        return Ok(None);
    };
    let keep_amount = old_amount - spare;
    Ok((keep_amount > 0).then_some((keep_amount, spare)))
}

struct SnapshotWholeCandidate {
    index: u16,
    object: String,
    usage: u64,
    whole_credit: u64,
    swap_hint: Option<(u64, u64)>,
}

struct SnapshotPartialCandidate {
    index: u16,
    object: String,
    usage: u64,
    swap_hint: (u64, u64),
}

struct DonorReclaim {
    object: String,
    guard: Arc<NamespaceLockGuard>,
    shard: QuotaShardLedger,
    returned: Vec<Uuid>,
    swap: Option<DonorGrantSwap>,
}

fn projected_swap_credit(swaps: &[(u64, u64)], initial_unissued: u64, shortfall: u64) -> u64 {
    if initial_unissued >= shortfall {
        return initial_unissued;
    }
    let mut remaining: Vec<(u64, u64)> = swaps.to_vec();
    remaining.sort_unstable_by_key(|&(keep, freed)| (keep, std::cmp::Reverse(freed)));
    let mut unissued = initial_unissued;
    while unissued < shortfall {
        let mut wave_keep_used = 0_u64;
        let mut wave_freed = 0_u64;
        let mut next_remaining = Vec::with_capacity(remaining.len());
        for (keep, freed) in remaining {
            if unissued.saturating_add(wave_freed) < shortfall && wave_keep_used.saturating_add(keep) <= unissued {
                wave_keep_used += keep;
                wave_freed = wave_freed.saturating_add(freed);
            } else {
                next_remaining.push((keep, freed));
            }
        }
        if wave_freed == 0 {
            break;
        }
        unissued = unissued.saturating_add(wave_freed);
        remaining = next_remaining;
    }
    unissued
}

fn schedule_donor_swap_waves(donors: &[DonorReclaim], initial_unissued: u64, shortfall: u64) -> Option<Vec<Vec<usize>>> {
    if initial_unissued >= shortfall {
        return Some(Vec::new());
    }
    let mut remaining: Vec<usize> = donors
        .iter()
        .enumerate()
        .filter_map(|(idx, donor)| donor.swap.is_some().then_some(idx))
        .collect();
    remaining.sort_unstable_by_key(|&idx| {
        let swap = donors[idx].swap.expect("filtered to donors with a swap plan");
        (swap.keep_amount, std::cmp::Reverse(swap.freed), swap.old_id)
    });
    let mut unissued = initial_unissued;
    let mut waves = Vec::new();
    while unissued < shortfall {
        let mut wave = Vec::new();
        let mut wave_keep_used = 0_u64;
        let mut wave_freed = 0_u64;
        let mut next_remaining = Vec::with_capacity(remaining.len());
        for idx in remaining {
            let swap = donors[idx].swap.expect("filtered to donors with a swap plan");
            if unissued.saturating_add(wave_freed) < shortfall && wave_keep_used.saturating_add(swap.keep_amount) <= unissued {
                wave_keep_used += swap.keep_amount;
                wave_freed = wave_freed.saturating_add(swap.freed);
                wave.push(idx);
            } else {
                next_remaining.push(idx);
            }
        }
        if wave.is_empty() {
            return None;
        }
        unissued = unissued.saturating_add(wave_freed);
        waves.push(wave);
        remaining = next_remaining;
    }
    Some(waves)
}

fn refill_sharded_credit<'a>(
    data: &'a ShardedReservationData,
    allocator: &'a mut QuotaAllocatorLedger,
    requester: &'a mut QuotaShardLedger,
    mut shortfall: u64,
    requester_created: bool,
    requester_guard: &'a Arc<NamespaceLockGuard>,
    allocator_guard: &'a Arc<NamespaceLockGuard>,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        let timeout = get_lock_acquire_timeout();
        let store = &data.store;
        let quota_limit = allocator.quota_limit;
        let mut available = quota_limit - allocator.issued_bytes()?;
        let mut donors: Vec<DonorReclaim> = Vec::new();
        let mut requester_returns = Vec::new();
        let mut swap_waves: Vec<Vec<usize>> = Vec::new();
        let quantum = quota_limit.div_ceil(u64::from(SHARDED_LEDGER_COUNT));
        // A replacement grant must be issued before its predecessor can be
        // removed. Start reclaiming while one final headroom chunk can still
        // fund the swap. Only the actual shortfall is required for admission.
        let swap_room = quantum.div_ceil(1 << (MAX_HEADROOM_GRANTS - 1));
        let target = if available >= swap_room {
            shortfall.saturating_add(swap_room)
        } else {
            shortfall
        };
        if available < target {
            let growth = shortfall + requester.available_credit()?;
            let max_usage = quota_limit.checked_sub(growth);
            let mut accounted_usage = requester.accounted_usage;
            let mut funded = [false; SHARDED_LEDGER_COUNT as usize];
            for grant in allocator.grants.values() {
                let Some(funded) = funded.get_mut(usize::from(grant.shard_index)) else {
                    return Err(StorageError::PartMissingOrCorrupt);
                };
                *funded = true;
            }
            let indices = (0..SHARDED_LEDGER_COUNT).filter(|&index| index != data.shard_index && funded[usize::from(index)]);
            let allocator = &*allocator;
            let load = async |object: &str, index, missing| {
                load_current_shard_locked(
                    Arc::clone(store),
                    object,
                    data.bucket_incarnation,
                    data.quota_revision,
                    index,
                    missing,
                    allocator,
                )
                .await
            };
            // The exclusive allocator guard excludes other shard writers. Probe with
            // bounded read-only lookahead, then take shard write locks only for the
            // candidate donors needed to fund a complete refill.
            let snapshots = stream::iter(indices)
                .map(|index| {
                    let load = &load;
                    async move {
                        let object = shard_object(&data.ledger_object, index, data.bucket_incarnation, data.quota_revision);
                        let guard = lock_ledger(store, &object, "quota_donor_admission", LockType::Shared, timeout).await?;
                        check_allocator_lock(allocator_guard, &data.allocator_object)?;
                        let (shard, created) = load(&object, index, MissingShard::Recover(&data.bucket)).await?;
                        if guard.is_lock_lost() {
                            return Err(StorageError::namespace_lock_unavailable("quota_shard", RUSTFS_META_BUCKET, object));
                        }
                        Ok::<_, StorageError>((index, object, shard, created))
                    }
                })
                .buffered(SHARD_CREDIT_LOOKAHEAD);
            let mut snapshots = Box::pin(snapshots);
            let mut candidates: Vec<SnapshotWholeCandidate> = Vec::new();
            let mut partial_candidates: Vec<SnapshotPartialCandidate> = Vec::new();
            let mut projected = 0;
            while let Some(snapshot) = snapshots.next().await {
                let (index, object, shard, created) = snapshot?;
                // Each shard's accounted usage fits inside its disjoint grants.
                accounted_usage += shard.accounted_usage;
                if created || max_usage.is_none_or(|limit| accounted_usage > limit) {
                    continue;
                }
                let (returned, credit) = select_returned_grants(&shard, target - available - projected)?;
                let swap_hint = snapshot_swap_after_whole(&shard, &returned)?;
                if credit != 0 {
                    projected += credit;
                    candidates.push(SnapshotWholeCandidate {
                        index,
                        object,
                        usage: shard.accounted_usage,
                        whole_credit: credit,
                        swap_hint,
                    });
                } else if let Some(swap_hint) = swap_hint {
                    partial_candidates.push(SnapshotPartialCandidate {
                        index,
                        object,
                        usage: shard.accounted_usage,
                        swap_hint,
                    });
                }
                if available + projected < target {
                    continue;
                }
                for candidate in candidates.drain(..) {
                    let SnapshotWholeCandidate {
                        index,
                        object,
                        usage: snapshot_usage,
                        ..
                    } = candidate;
                    let guard =
                        Arc::new(lock_ledger(store, &object, "quota_donor_admission", LockType::Exclusive, timeout).await?);
                    check_allocator_lock(allocator_guard, &data.allocator_object)?;
                    fence_namespace_mutations(store, RUSTFS_META_BUCKET, &object, None).await?;
                    check_allocator_lock(allocator_guard, &data.allocator_object)?;
                    // Even a writer whose allocator lease expired can have a physical
                    // tail. Reread after the fence before treating any credit as free.
                    let (mut shard, _) = load(&object, index, MissingShard::Reject).await?;
                    accounted_usage = accounted_usage - snapshot_usage + shard.accounted_usage;
                    let (returned, credit) = select_returned_grants(&shard, target - available)?;
                    if credit != 0 {
                        for id in &returned {
                            shard.grants.remove(id);
                        }
                        available += credit;
                        let swap = if available < target {
                            plan_donor_grant_swap(&shard)?
                        } else {
                            None
                        };
                        donors.push(DonorReclaim {
                            object,
                            guard,
                            shard,
                            returned,
                            swap,
                        });
                    } else if let Some(swap) = plan_donor_grant_swap(&shard)? {
                        donors.push(DonorReclaim {
                            object,
                            guard,
                            shard,
                            returned: Vec::new(),
                            swap: Some(swap),
                        });
                    }
                    if available >= target {
                        break;
                    }
                }
                projected = 0;
                if available >= target {
                    break;
                }
            }
            drop(snapshots);
            if available < target && max_usage.is_some_and(|limit| accounted_usage <= limit) {
                for donor in &mut donors {
                    if donor.swap.is_none() {
                        donor.swap = plan_donor_grant_swap(&donor.shard)?;
                    }
                }
                if let Some(waves) = schedule_donor_swap_waves(&donors, available, target) {
                    let swap_freed = waves
                        .iter()
                        .flatten()
                        .filter_map(|&idx| donors[idx].swap.map(|swap| swap.freed))
                        .fold(0_u64, u64::saturating_add);
                    available = available.saturating_add(swap_freed);
                    swap_waves = waves;
                } else {
                    // Verify on the read-only snapshots that a mixed-version-safe
                    // grant-replacement schedule can actually fund the target
                    // before fencing additional donors.
                    let snapshot_unissued = candidates
                        .iter()
                        .fold(available, |acc, candidate| acc.saturating_add(candidate.whole_credit));
                    let mut snapshot_swaps: Vec<(u64, u64)> = donors
                        .iter()
                        .filter_map(|donor| donor.swap.map(|swap| (swap.keep_amount, swap.freed)))
                        .collect();
                    snapshot_swaps.extend(candidates.iter().filter_map(|candidate| candidate.swap_hint));
                    snapshot_swaps.extend(partial_candidates.iter().map(|candidate| candidate.swap_hint));
                    let reachable = projected_swap_credit(&snapshot_swaps, snapshot_unissued, target);
                    let mut target = target.min(reachable);
                    if target < shortfall && !snapshot_swaps.is_empty() {
                        // Spare whole grants on the locked requester can fund a replacement.
                        // Repay every byte in the final grant: the loan is not new capacity.
                        let (ids, credit) = select_returned_grants(requester, requester.available_credit()?)?;
                        let required = shortfall + credit;
                        if credit > 0 && projected_swap_credit(&snapshot_swaps, snapshot_unissued + credit, required) >= required
                        {
                            requester_returns = ids;
                            available += credit;
                            shortfall = required;
                            target = required;
                        }
                    }
                    if target >= shortfall && target > available {
                        let mut remaining_targets = candidates
                            .into_iter()
                            .map(|candidate| (candidate.index, candidate.object, candidate.usage))
                            .chain(
                                partial_candidates
                                    .into_iter()
                                    .map(|candidate| (candidate.index, candidate.object, candidate.usage)),
                            );
                        while available < target {
                            if let Some(waves) = schedule_donor_swap_waves(&donors, available, target) {
                                let swap_freed = waves
                                    .iter()
                                    .flatten()
                                    .filter_map(|&idx| donors[idx].swap.map(|swap| swap.freed))
                                    .fold(0_u64, u64::saturating_add);
                                available = available.saturating_add(swap_freed);
                                swap_waves = waves;
                                break;
                            }
                            let Some((index, object, snapshot_usage)) = remaining_targets.next() else {
                                break;
                            };
                            let guard = Arc::new(
                                lock_ledger(store, &object, "quota_donor_admission", LockType::Exclusive, timeout).await?,
                            );
                            check_allocator_lock(allocator_guard, &data.allocator_object)?;
                            fence_namespace_mutations(store, RUSTFS_META_BUCKET, &object, None).await?;
                            check_allocator_lock(allocator_guard, &data.allocator_object)?;
                            let (mut shard, _) = load(&object, index, MissingShard::Reject).await?;
                            accounted_usage = accounted_usage - snapshot_usage + shard.accounted_usage;
                            if max_usage.is_none_or(|limit| accounted_usage > limit) {
                                break;
                            }
                            let (returned, credit) = select_returned_grants(&shard, target - available)?;
                            for id in &returned {
                                shard.grants.remove(id);
                            }
                            available += credit;
                            let swap = if available < target {
                                plan_donor_grant_swap(&shard)?
                            } else {
                                None
                            };
                            if !returned.is_empty() || swap.is_some() {
                                donors.push(DonorReclaim {
                                    object,
                                    guard,
                                    shard,
                                    returned,
                                    swap,
                                });
                            }
                        }
                    }
                }
            }
            if available < shortfall {
                check_allocator_lock(allocator_guard, &data.allocator_object)?;
                return Err(StorageError::QuotaExceeded {
                    current: accounted_usage,
                    limit: quota_limit,
                });
            }
        }

        let scheduled_swaps: HashSet<usize> = swap_waves.iter().flatten().copied().collect();
        let has_active_donors = donors.iter().any(|donor| !donor.returned.is_empty()) || !scheduled_swaps.is_empty();

        // Return excess donor credit to the common pool instead of moving the
        // same stranded balance to the requester.
        let bootstrap = allocator.generation == SHARDED_BOOTSTRAP_GENERATION;
        let growing_seed =
            bootstrap && requester.accounted_usage > 0 && requester.accounted_usage.saturating_add(shortfall) > quantum;
        let amount = if has_active_donors || (bootstrap && requester.grants.is_empty()) || growing_seed {
            shortfall
        } else {
            shortfall.max(quantum.min(available.saturating_sub(swap_room)))
        };

        if requester_created {
            // Persist the requester before publishing any regular grant.
            save_shard_locked(Arc::clone(store), &data.shard_object, requester, requester_guard, allocator_guard).await?;
        }

        // Once a donor is materialized, its shard is the usage authority. Clear its
        // bootstrap metadata before removing or replacing grants so old readers can
        // recover every intermediate state and still reject an unexpectedly missing
        // nonempty shard.
        let mut clear_initial_usage = !requester_returns.is_empty() && allocator.clear_initial_usage(data.shard_index);
        for (idx, donor) in donors.iter().enumerate() {
            let active_swap = scheduled_swaps.contains(&idx).then_some(donor.swap).flatten();
            if donor.returned.is_empty() && active_swap.is_none() {
                continue;
            }
            let mutates_bootstrap = donor
                .returned
                .iter()
                .chain(active_swap.as_ref().map(|swap| &swap.old_id))
                .any(|id| allocator.grants.get(id).is_some_and(|grant| grant.initial_usage != 0));
            let retains_regular = donor
                .shard
                .grants
                .keys()
                .filter(|id| active_swap.is_none_or(|swap| **id != swap.old_id))
                .any(|id| allocator.grants.get(id).is_some_and(|grant| grant.initial_usage == 0));
            // If regular credit survives and no bootstrap grant is removed, the
            // existing allocator already marks this donor as materialized.
            if !mutates_bootstrap && retains_regular {
                continue;
            }
            clear_initial_usage |= allocator.clear_initial_usage(donor.shard.shard_index);
        }
        let allocator_saves = u64::from(clear_initial_usage)
            .checked_add(u64::try_from(swap_waves.len()).map_err(|_| StorageError::PartMissingOrCorrupt)?)
            .and_then(|saves| saves.checked_add(1))
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        let final_generation = allocator
            .generation
            .checked_add(allocator_saves)
            .ok_or(StorageError::PartMissingOrCorrupt)?;
        if clear_initial_usage {
            allocator.generation += 1;
            save_allocator_locked(Arc::clone(store), &data.allocator_object, allocator, allocator_guard).await?;
        }
        // Phase 1: persist each return before removing its IDs from the allocator.
        // A restart before the first swap can still adopt the original grants.
        if !requester_returns.is_empty() {
            for id in &requester_returns {
                requester.grants.remove(id);
            }
            save_shard_locked(Arc::clone(store), &data.shard_object, requester, requester_guard, allocator_guard).await?;
            for id in &requester_returns {
                allocator.grants.remove(id);
            }
        }
        for donor in &donors {
            if donor.returned.is_empty() {
                continue;
            }
            save_shard_locked(Arc::clone(store), &donor.object, &donor.shard, &donor.guard, allocator_guard).await?;
            for id in &donor.returned {
                allocator.grants.remove(id);
            }
        }
        // Phase 2: execute wave-batched grant-replacement swaps. Each wave publishes
        // fresh replacement grant IDs (keeping `issued_bytes <= quota_limit`),
        // rewrites the wave's donor shards to reference only the new grant IDs with
        // exact matching amounts, and only then removes the old grant IDs from the
        // allocator to unlock headroom for the next wave or the requester.
        for wave in &swap_waves {
            for &idx in wave {
                let donor = &donors[idx];
                let swap = donor.swap.ok_or(StorageError::PartMissingOrCorrupt)?;
                allocator.grants.insert(
                    swap.keep_id,
                    AllocatorGrant {
                        shard_index: donor.shard.shard_index,
                        amount: swap.keep_amount,
                        initial_usage: 0,
                    },
                );
            }
            if allocator.issued_bytes()? > quota_limit {
                return Err(StorageError::PartMissingOrCorrupt);
            }
            allocator.generation += 1;
            save_allocator_locked(Arc::clone(store), &data.allocator_object, allocator, allocator_guard).await?;
            for &idx in wave {
                let donor = &mut donors[idx];
                let swap = donor.swap.ok_or(StorageError::PartMissingOrCorrupt)?;
                donor.shard.grants.remove(&swap.old_id);
                donor.shard.grants.insert(swap.keep_id, swap.keep_amount);
                donor.shard.allocator_generation = allocator.generation;
                save_shard_locked(Arc::clone(store), &donor.object, &donor.shard, &donor.guard, allocator_guard).await?;
            }
            for &idx in wave {
                let swap = donors[idx].swap.ok_or(StorageError::PartMissingOrCorrupt)?;
                allocator.grants.remove(&swap.old_id);
            }
        }
        // Phase 3: grant IDs are removed only after every donor's smaller ledger is
        // durable. Publish the requester's credit in the final allocator commit.
        // Bootstrap grants can return any part of the original usage. When
        // the first overwrite takes the shard past one quantum, split its
        // growth until the old grants can cover the gap between pieces.
        // Another shard can spend all remaining headroom before a shrink.
        let split_budget = if growing_seed {
            available.min(amount.saturating_add(requester.accounted_usage))
        } else {
            available
        };
        for grant_amount in allocator.grant_amounts(shortfall, amount, split_budget) {
            allocator.grants.insert(
                Uuid::new_v4(),
                AllocatorGrant {
                    shard_index: data.shard_index,
                    amount: grant_amount,
                    initial_usage: 0,
                },
            );
        }
        allocator.generation = final_generation;
        save_allocator_locked(Arc::clone(store), &data.allocator_object, allocator, allocator_guard).await
    })
}

fn probe_quota_operations<'a>(
    store: &'a ECStore,
    ledger_object: &'a str,
    candidates: Vec<Uuid>,
    timeout: Duration,
) -> BoxFuture<'a, Result<Vec<(Uuid, NamespaceLockGuard)>>> {
    Box::pin(async move {
        let probe_results = stream::iter(candidates)
            .map(|operation_id| async move {
                let lock_object = operation_lock_object(ledger_object, operation_id);
                let operation_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &lock_object).await?;
                Ok::<_, StorageError>(
                    operation_lock
                        .get_write_lock_quiet(timeout)
                        .await
                        .ok()
                        .map(|guard| (operation_id, guard)),
                )
            })
            .buffer_unordered(ORPHAN_PROBE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        let mut guards = Vec::new();
        for result in probe_results {
            if let Some(guard) = result? {
                guards.push(guard);
            }
        }
        Ok(guards)
    })
}

fn update_sharded(data: &Arc<ShardedReservationData>, kind: LedgerUpdateKind) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        if data.ledger_unchanged && matches!(kind, LedgerUpdateKind::Settle { .. }) {
            return Ok(());
        }
        let (allocator_op, shard_op, mode, task_error) = match kind {
            LedgerUpdateKind::MarkCommitStarted => (
                "quota_allocator_mark_commit_started",
                "quota_shard_mark_commit_started",
                "quota_sharded_commit_marker",
                "quota sharded commit marker task failed",
            ),
            LedgerUpdateKind::Settle { .. } => (
                "quota_allocator_settlement",
                "quota_shard_settlement",
                "quota_sharded_settlement",
                "quota sharded settlement task failed",
            ),
        };
        let span = data.diagnostic_span.clone();
        let data = Arc::clone(data);
        let update = async move {
            let store = &data.store;
            let allocator_guard =
                lock_ledger(store, &data.allocator_object, allocator_op, LockType::Shared, get_lock_acquire_timeout()).await?;
            if allocator_guard.is_lock_lost() {
                return Err(StorageError::namespace_lock_unavailable(
                    "quota_allocator",
                    RUSTFS_META_BUCKET,
                    &data.allocator_object,
                ));
            }
            let allocator = load_allocator_locked(Arc::clone(store), &data.allocator_object).await?;
            if !allocator.matches(data.bucket_incarnation, data.quota_revision, data.quota_limit) {
                return Err(StorageError::PartMissingOrCorrupt);
            }
            let shard_guard = Arc::new(
                lock_ledger(store, &data.shard_object, shard_op, LockType::Exclusive, get_lock_acquire_timeout()).await?,
            );
            let (mut shard, _) = load_current_shard_locked(
                Arc::clone(store),
                &data.shard_object,
                data.bucket_incarnation,
                data.quota_revision,
                data.shard_index,
                MissingShard::Reject,
                &allocator,
            )
            .await?;
            fence_namespace_mutations(store, RUSTFS_META_BUCKET, &data.shard_object, None).await?;
            if allocator_guard.is_lock_lost() || shard_guard.is_lock_lost() {
                return Err(StorageError::namespace_lock_unavailable(mode, &data.bucket, &data.shard_object));
            }
            match kind {
                LedgerUpdateKind::MarkCommitStarted if data.ledger_unchanged => {
                    if shard.accounted_usage < data.reservation.old_size {
                        return Err(StorageError::PartMissingOrCorrupt);
                    }
                    return Ok(());
                }
                LedgerUpdateKind::MarkCommitStarted => shard.mark_commit_started(data.operation_id, &data.reservation)?,
                LedgerUpdateKind::Settle { committed } => {
                    if committed {
                        shard.commit(data.operation_id, &data.reservation)?;
                    } else {
                        shard.abort(data.operation_id, &data.reservation)?;
                    }
                    if shard.reservations.is_empty() && shard.reconcile_required {
                        reconcile_shard_exact(store, &data.bucket, &mut shard).await?;
                    }
                }
            }
            save_shard_locked(Arc::clone(store), &data.shard_object, &shard, &shard_guard, &allocator_guard).await
        };
        tokio::spawn(update.instrument(span))
            .await
            .map_err(|err| StorageError::other_with_context(task_error, err))?
    })
}

fn now_unix() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

fn fence_namespace_mutations<'a>(
    store: &'a Arc<ECStore>,
    bucket: &'a str,
    object: &'a str,
    target: Option<(usize, usize)>,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        crate::bucket::utils::check_object_args(bucket, object)?;
        let sets = match target {
            Some((pool_index, set_index)) => {
                let set = store
                    .pools
                    .get(pool_index)
                    .and_then(|pool| pool.disk_set.get(set_index))
                    .cloned()
                    .ok_or(StorageError::PartMissingOrCorrupt)?;
                vec![set]
            }
            None => store.pools.iter().map(|pool| pool.get_disks_by_key(object)).collect(),
        };
        for set in sets {
            let write_quorum = set.default_write_quorum();
            let disks = set.disks.read().await.iter().flatten().cloned().collect::<Vec<_>>();
            let fence_path = crate::disk::quota_mutation_fence_path(bucket, object);
            let revoke_results = stream::iter(disks)
                .map(|disk| {
                    let fence_path = fence_path.clone();
                    async move {
                        let result = disk
                            .release_snapshot_lease(
                                RUSTFS_META_BUCKET,
                                &fence_path,
                                crate::disk::SnapshotLeaseToken::revoke_all(),
                            )
                            .await;
                        (disk, result)
                    }
                })
                .buffer_unordered(ORPHAN_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            let revoked_disks = revoke_results
                .into_iter()
                .filter_map(|(disk, result)| result.is_ok().then_some(disk))
                .collect::<Vec<_>>();
            if revoked_disks.len() < write_quorum {
                return Err(StorageError::ErasureWriteQuorum);
            }

            let drain_results = stream::iter(revoked_disks)
                .map(|disk| async move {
                    match disk.acquire_snapshot_lease(bucket, object).await {
                        Ok(token) => disk.release_snapshot_lease(bucket, object, token).await,
                        Err(DiskError::FileNotFound | DiskError::VolumeNotFound) => Ok(()),
                        Err(err) => Err(err),
                    }
                })
                .buffer_unordered(ORPHAN_PROBE_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;
            if drain_results.iter().filter(|result| result.is_ok()).count() < write_quorum {
                return Err(StorageError::ErasureWriteQuorum);
            }
        }
        Ok(())
    })
}

#[cfg(test)]
pub(crate) async fn fence_namespace_mutations_for_test(
    store: &Arc<ECStore>,
    bucket: &str,
    object: &str,
    target: Option<(usize, usize)>,
) -> Result<()> {
    fence_namespace_mutations(store, bucket, object, target).await
}

fn load_ledger_locked(store: Arc<ECStore>, ledger_object: &str) -> BoxFuture<'_, Result<QuotaLedger>> {
    Box::pin(async move {
        let data = read_ledger_record(store, ledger_object).await?;
        let ledger: QuotaLedger = serde_json::from_slice(&data)?;
        if ledger.version != QUOTA_LEDGER_FORMAT_VERSION {
            return Err(StorageError::CorruptedFormat);
        }
        ledger.admitted_usage()?;
        Ok(ledger)
    })
}

fn save_ledger_locked<'a>(
    store: Arc<ECStore>,
    ledger_object: &'a str,
    ledger: &'a mut QuotaLedger,
    ledger_guard: &'a Arc<NamespaceLockGuard>,
) -> BoxFuture<'a, Result<()>> {
    Box::pin(async move {
        if ledger_guard.is_lock_lost() {
            return Err(StorageError::namespace_lock_unavailable(
                "quota_ledger",
                RUSTFS_META_BUCKET,
                ledger_object,
            ));
        }
        #[cfg(any(test, feature = "test-util"))]
        if FAIL_NEXT_LEDGER_SAVE.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return Err(StorageError::Unexpected);
        }
        let mut opts = ObjectOptions {
            max_parity: true,
            no_lock: true,
            ..Default::default()
        };
        let _ = opts.set_quota_admission(0, u64::MAX);
        opts.add_owned_write_lock(Arc::clone(ledger_guard), RUSTFS_META_BUCKET, ledger_object);
        opts.write_completion = crate::object_api::WriteCompletion::TailDrained;
        ledger.writer_revision = Uuid::new_v4();
        save_config_with_opts(store, ledger_object, serde_json::to_vec(ledger)?, &opts).await
    })
}

/// Advance the persisted reconciliation retry deadline for deterministic fixtures.
/// The production reaper, ownership fence, scan and compare-and-swap still run.
#[cfg(any(test, feature = "test-util"))]
pub fn retry_quota_reconciliation_for_test(store: Arc<ECStore>, bucket: &str) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        let (_, incarnation, revision) = store.bucket_quota_and_incarnation_from_disk(bucket).await?;
        let job = ReconcileJob::new(Arc::clone(&store), bucket.to_owned(), incarnation, revision);
        let key = (store.id, bucket.to_owned(), incarnation, revision.unix_timestamp_nanos());
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let active = active_reconciliations()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .contains(&key);
                if !active {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_| StorageError::SlowDown)?;
        drop(lock_and_reap_v1_ledger(&store, bucket, &ledger_object(bucket)).await?);
        let object = job.control_object();
        {
            let lock = store.new_ns_lock(RUSTFS_META_BUCKET, &object).await?;
            let guard = Arc::new(lock.get_write_lock(get_lock_acquire_timeout()).await?);
            match read_config_no_lock(Arc::clone(&store), &object).await {
                Ok(bytes) => {
                    let mut control: ReconcileControl = serde_json::from_slice(&bytes)?;
                    control.next_attempt_at = 0;
                    fence_namespace_mutations(&store, RUSTFS_META_BUCKET, &object, None).await?;
                    job.save_control(&object, &control, &guard, &guard).await?;
                }
                Err(StorageError::ConfigNotFound) => {}
                Err(error) => return Err(error),
            }
        }
        job.run().await
    })
}

/// Bootstrap a test bucket through the real background reconciliation path.
/// Fixtures call this after enabling V1 quota, before issuing writes whose
/// contract is independent of the initial retryable admission response.
#[cfg(any(test, feature = "test-util"))]
pub fn initialize_quota_ledger_for_test(store: Arc<ECStore>, bucket: &str) -> BoxFuture<'_, Result<()>> {
    Box::pin(async move {
        let (quota, incarnation, revision) = store.bucket_quota_and_incarnation_from_disk(bucket).await?;
        if !quota
            .as_ref()
            .is_some_and(|quota| quota.uses_durable_reservations() && !quota.uses_sharded_reservations())
        {
            return Ok(());
        }
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let active = active_reconciliations()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .iter()
                    .any(|(id, active_bucket, active_incarnation, _)| {
                        *id == store.id && active_bucket == bucket && *active_incarnation == incarnation
                    });
                if !active {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .map_err(|_| StorageError::SlowDown)?;
        if current_v1_ledger(
            load_v1_ledger_if_present(&store, &ledger_object(bucket)).await?.as_mut(),
            incarnation,
            revision,
        )?
        .is_some()
        {
            return Ok(());
        }
        ReconcileJob::new(Arc::clone(&store), bucket.to_owned(), incarnation, revision)
            .run()
            .await?;
        match current_v1_ledger(
            load_v1_ledger_if_present(&store, &ledger_object(bucket)).await?.as_mut(),
            incarnation,
            revision,
        )? {
            Some(_) => Ok(()),
            None => Err(StorageError::SlowDown),
        }
    })
}

#[cfg(any(test, feature = "test-util"))]
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub fn fail_next_quota_ledger_save_for_test() {
    FAIL_NEXT_LEDGER_SAVE.store(true, std::sync::atomic::Ordering::SeqCst);
}

fn log_admission_rejected(bucket: &str, object: &str, state: &'static str) {
    warn!(
        event = EVENT_QUOTA_ADMISSION,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_QUOTA,
        state,
        bucket = %bucket,
        object = %object,
        "quota admission rejected the write before commit"
    );
}

fn log_deferred_settlement(data: &ReservationLedgerData, state: &'static str, err: &StorageError) {
    let operation_id = match data {
        ReservationLedgerData::Single(data) => data.operation_id,
        ReservationLedgerData::Sharded(data) => data.operation_id,
    };
    warn!(
        event = EVENT_QUOTA_LEDGER_SETTLEMENT,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_QUOTA,
        state,
        bucket = %data.bucket(),
        operation_id = %operation_id,
        error = %err,
        "quota ledger settlement deferred"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn quota_shard_agrees_with_directory_listing_name() {
        for listed in ["photos/", "reports/june/"] {
            assert_eq!(shard_index(listed), shard_index(&rustfs_utils::path::encode_dir_object(listed)));
        }
    }
    use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};
    use serial_test::serial;

    #[derive(Clone, Copy, PartialEq, Eq)]
    pub(super) enum ReconcilePauseStage {
        BeforeScan,
        DuringScan,
        BeforePublish,
        LedgerLoaded,
    }

    struct ReconcilePause {
        bucket: String,
        stage: ReconcilePauseStage,
        /// DuringScan pauses after the walk has read this many versions.
        after_entries: usize,
        armed: std::sync::atomic::AtomicBool,
        scans: std::sync::atomic::AtomicUsize,
        fail_scan: std::sync::atomic::AtomicBool,
        reached: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    static RECONCILE_PAUSE: std::sync::Mutex<Option<Arc<ReconcilePause>>> = std::sync::Mutex::new(None);

    struct ReconcilePauseGuard(Arc<ReconcilePause>);

    impl ReconcilePauseGuard {
        fn install(bucket: &str, stage: ReconcilePauseStage) -> Self {
            Self::install_after(bucket, stage, 0)
        }

        fn install_after(bucket: &str, stage: ReconcilePauseStage, after_entries: usize) -> Self {
            let pause = Arc::new(ReconcilePause {
                bucket: bucket.to_owned(),
                stage,
                after_entries,
                armed: true.into(),
                scans: 0.into(),
                fail_scan: false.into(),
                reached: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            });
            *RECONCILE_PAUSE.lock().expect("reconcile hooks") = Some(Arc::clone(&pause));
            Self(pause)
        }

        async fn reached(&self) {
            tokio::time::timeout(Duration::from_secs(10), self.0.reached.notified())
                .await
                .expect("reconciliation reached barrier");
        }
    }

    impl Drop for ReconcilePauseGuard {
        fn drop(&mut self) {
            self.0.release.notify_one();
            let mut hook = RECONCILE_PAUSE.lock().expect("reconcile hooks");
            if hook.as_ref().is_some_and(|hook| Arc::ptr_eq(hook, &self.0)) {
                *hook = None;
            }
        }
    }

    pub(super) async fn pause_reconciliation(bucket: &str, stage: ReconcilePauseStage) -> Result<()> {
        use std::sync::atomic::Ordering;
        let hook = RECONCILE_PAUSE
            .lock()
            .expect("reconcile hooks")
            .as_ref()
            .filter(|hook| hook.bucket == bucket)
            .cloned();
        if let Some(hook) = hook {
            if stage == ReconcilePauseStage::BeforeScan {
                hook.scans.fetch_add(1, Ordering::SeqCst);
            }
            if stage == hook.stage && hook.armed.swap(false, Ordering::SeqCst) {
                hook.reached.notify_one();
                hook.release.notified().await;
            }
            if stage == ReconcilePauseStage::BeforeScan && hook.fail_scan.load(Ordering::SeqCst) {
                return Err(StorageError::other("injected quota usage failure"));
            }
        }
        Ok(())
    }

    pub(super) async fn pause_reconciliation_during_scan(bucket: &str, entries: usize) -> Result<()> {
        let pauses = RECONCILE_PAUSE
            .lock()
            .expect("reconcile hooks")
            .as_ref()
            .is_some_and(|hook| hook.bucket == bucket && hook.after_entries == entries);
        if pauses {
            pause_reconciliation(bucket, ReconcilePauseStage::DuringScan).await?;
        }
        Ok(())
    }

    async fn reconciliation_fixture(limit: u64) -> (Vec<tempfile::TempDir>, ReconcileJob) {
        reconciliation_fixture_with_usage(limit, 10, 0).await
    }

    async fn reconciliation_fixture_with_usage(
        limit: u64,
        seed_size: usize,
        fillers: usize,
    ) -> (Vec<tempfile::TempDir>, ReconcileJob) {
        use crate::object_api::PutObjReader;
        use crate::storage_api_contracts::object::ObjectIO;
        let (directories, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let bucket = format!("quota-reconcile-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let mut seed = PutObjReader::from_vec(vec![1; seed_size]);
        store
            .put_object(&bucket, "seed", &mut seed, &ObjectOptions::default())
            .await
            .expect("existing usage");
        // Let the initial recount charge the page fillers in one pass.
        stream::iter(0..fillers)
            .for_each_concurrent(4, async |index| {
                let mut data = PutObjReader::from_vec(vec![1]);
                store
                    .put_object(&bucket, &format!("a{index:03}"), &mut data, &ObjectOptions::default())
                    .await
                    .expect("filler");
            })
            .await;
        store
            .update_bucket_metadata_config(
                &bucket,
                "quota.json",
                serde_json::to_vec(&super::super::BucketQuota::new(Some(limit))).expect("quota JSON"),
            )
            .await
            .expect("enable quota");
        let (_, incarnation, revision) = store
            .bucket_quota_and_incarnation_from_disk(&bucket)
            .await
            .expect("quota identity");
        (directories, ReconcileJob::new(store, bucket, incarnation, revision))
    }

    async fn quota_reservation(job: &ReconcileJob, old: u64, new: u64) -> Result<QuotaReservation> {
        begin(&job.store.ctx, &job.bucket, "candidate", &ObjectOptions::default(), 0, 0)
            .await?
            .reserve(old, new)
            .await
    }

    async fn read_test_ledger(job: &ReconcileJob) -> QuotaLedger {
        load_ledger_locked(Arc::clone(&job.store), &ledger_object(&job.bucket))
            .await
            .expect("ledger")
    }

    async fn snapshot_usage(job: &ReconcileJob) -> Option<u64> {
        super::super::checker::BucketQuotaSnapshot::read(Arc::clone(&job.store), &job.bucket, true)
            .await
            .expect("read full quota")
            .used_bytes
    }

    async fn snapshot_stats(job: &ReconcileJob) -> (Option<u64>, Option<u64>) {
        let stats = super::super::checker::BucketQuotaSnapshot::read_stats(Arc::clone(&job.store), &job.bucket)
            .await
            .expect("read quota statistics");
        (stats.used_bytes, stats.reserved_bytes)
    }

    #[tokio::test]
    #[serial]
    async fn quota_snapshot_excludes_pending_growth_in_both_protocols() {
        for sharded in [false, true] {
            let (_dirs, job) = if sharded {
                sharded_reconciliation_fixture(100).await
            } else {
                reconciliation_fixture(100).await
            };
            assert_eq!(snapshot_usage(&job).await, None, "no ledger or scanner sample");
            assert_eq!(snapshot_stats(&job).await, (None, None));
            let quota = if sharded {
                super::super::BucketQuota::new_sharded(100)
            } else {
                job.run().await.expect("bootstrap v1");
                super::super::BucketQuota::new(Some(100))
            };
            let mut pending = quota_reservation(&job, 0, 7).await.expect("precharge growth");
            assert_eq!(snapshot_usage(&job).await, None, "growth is still reserved");
            assert_eq!(snapshot_stats(&job).await, (None, Some(7)));
            pending.mark_commit_started().await.expect("start publication");
            assert_eq!(snapshot_usage(&job).await, None, "publication is uncertain");
            assert_eq!(snapshot_stats(&job).await, (None, Some(7)));
            assert_eq!(
                read_durable_accounted_usage(
                    Arc::clone(&job.store),
                    &job.bucket,
                    job.bucket_incarnation,
                    job.quota_revision,
                    &quota
                )
                .await,
                Some(17),
                "the legacy balance still includes the reservation"
            );
            pending.abort().await;
            assert_eq!(snapshot_usage(&job).await, Some(10), "unspent credit is not usage");
            assert_eq!(snapshot_stats(&job).await, (Some(10), Some(0)));
        }
    }

    #[tokio::test]
    #[serial]
    async fn quota_stats_sums_only_net_growth_across_funded_shards() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        let key = (0..100)
            .map(|index| format!("new-{index}"))
            .find(|key| shard_index(key) != shard_index("seed"))
            .expect("another shard");
        let opts = ObjectOptions::default();
        let overwrite = begin(&job.store.ctx, &job.bucket, "seed", &opts, 0, 0)
            .await
            .expect("begin overwrite")
            .reserve(10, 13)
            .await
            .expect("reserve overwrite");
        let create = begin(&job.store.ctx, &job.bucket, &key, &opts, 0, 0)
            .await
            .expect("begin create")
            .reserve(0, 4)
            .await
            .expect("reserve create");
        assert_eq!(snapshot_stats(&job).await, (None, Some(7)));
        overwrite.abort().await;
        assert_eq!(snapshot_stats(&job).await, (None, Some(4)));
        create.abort().await;
        assert_eq!(snapshot_stats(&job).await, (Some(10), Some(0)));
    }

    #[tokio::test]
    #[serial]
    async fn quota_snapshot_excludes_unreconciled_shrink() {
        let (_dirs, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        put_test_object(&job, "seed", 3, &ObjectOptions::default())
            .await
            .expect("shrink");
        let ledger = read_test_ledger(&job).await;
        assert!(ledger.reconcile_required && ledger.reservations.is_empty());
        assert_eq!(ledger.accounted_usage, 10);
        assert_eq!(snapshot_usage(&job).await, None);
        assert_eq!(snapshot_stats(&job).await, (None, Some(0)));
        expire_reconciliation_backoff(&job).await;
        job.run().await.expect("recount");
        assert_eq!(snapshot_usage(&job).await, Some(3));
    }

    #[tokio::test]
    #[serial]
    async fn quota_snapshot_rejects_uninitialized_and_invalid_sharded_grants() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        let path = allocator_object(&ledger_object(&job.bucket), job.bucket_incarnation, job.quota_revision);
        let save = async |allocator: &QuotaAllocatorLedger| {
            crate::config::com::save_config(
                Arc::clone(&job.store),
                &path,
                serde_json::to_vec(allocator).expect("encode allocator"),
            )
            .await
            .expect("persist allocator");
        };
        let mut allocator = QuotaAllocatorLedger::new(job.bucket_incarnation, job.quota_revision, 100);
        save(&allocator).await;
        assert_eq!(snapshot_usage(&job).await, None, "no bootstrap walk");
        assert_eq!(snapshot_stats(&job).await, (None, None));
        allocator.generation = SHARDED_BOOTSTRAP_GENERATION;
        let id = Uuid::new_v4();
        let seed = shard_index("seed");
        for (shard_index, amount, initial_usage, expected) in [
            (SHARDED_LEDGER_COUNT, 10, 10, None),
            (seed, 10, 11, None),
            (seed, 100, 10, None),    // Missing shard with potentially spent growth.
            (seed, 10, 10, Some(10)), // Untouched, fully accounted bootstrap grant.
        ] {
            allocator.grants.insert(
                id,
                AllocatorGrant {
                    shard_index,
                    amount,
                    initial_usage,
                },
            );
            save(&allocator).await;
            assert_eq!(snapshot_usage(&job).await, expected);
            assert_eq!(snapshot_stats(&job).await, (expected, expected.map(|_| 0)));
        }
        let shard_path = shard_object(&ledger_object(&job.bucket), seed, job.bucket_incarnation, job.quota_revision);
        let mut shard = QuotaShardLedger::new(job.bucket_incarnation, job.quota_revision, seed);
        for (generation, reconcile_required) in [(0, false), (allocator.generation + 1, false), (allocator.generation, true)] {
            shard.allocator_generation = generation;
            shard.reconcile_required = reconcile_required;
            crate::config::com::save_config(
                Arc::clone(&job.store),
                &shard_path,
                serde_json::to_vec(&shard).expect("encode shard"),
            )
            .await
            .expect("persist shard");
            assert_eq!(snapshot_usage(&job).await, None, "an unverified shard invalidates the sample");
        }
    }

    async fn read_test_ledger_synchronized(job: &ReconcileJob) -> QuotaLedger {
        let object = ledger_object(&job.bucket);
        let _guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_read", get_lock_acquire_timeout())
            .await
            .expect("ledger lock");
        load_ledger_locked(Arc::clone(&job.store), &object).await.expect("ledger")
    }

    async fn drain_reconciliation_scheduler(job: &ReconcileJob) {
        let key = (
            job.store.id,
            job.bucket.clone(),
            job.bucket_incarnation,
            job.quota_revision.unix_timestamp_nanos(),
        );
        tokio::time::timeout(Duration::from_secs(10), async {
            while active_reconciliations().lock().expect("active workers").contains(&key) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("owned reconciliation finished");
    }

    async fn expire_reconciliation_backoff(job: &ReconcileJob) {
        drain_reconciliation_scheduler(job).await;
        let object = job.control_object();
        let lock = job.store.new_ns_lock(RUSTFS_META_BUCKET, &object).await.expect("owner lock");
        let guard = Arc::new(lock.get_write_lock(get_lock_acquire_timeout()).await.expect("owner guard"));
        // No control object exists before the first scan took the owner lock,
        // or after a retirement cleanup; there is nothing to expire then.
        let Ok(bytes) = read_config_no_lock(Arc::clone(&job.store), &object).await else {
            return;
        };
        let mut control: ReconcileControl = serde_json::from_slice(&bytes).expect("control JSON");
        control.next_attempt_at = 0;
        fence_namespace_mutations(&job.store, RUSTFS_META_BUCKET, &object, None)
            .await
            .expect("control fence");
        job.save_control(&object, &control, &guard, &guard)
            .await
            .expect("advance test clock");
    }

    async fn wait_for_reconcile_owner(job: &ReconcileJob) {
        let object = job.owner_object();
        let lock = job.store.new_ns_lock(RUSTFS_META_BUCKET, &object).await.expect("owner lock");
        let _guard = tokio::time::timeout(Duration::from_secs(10), lock.get_write_lock(get_lock_acquire_timeout()))
            .await
            .expect("worker finished")
            .expect("owner guard");
    }

    #[tokio::test]
    #[serial]
    async fn v1_published_growth_settles_in_a_bounded_tracked_task() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        let slots = &job.store.ctx.v1_quota_settlement_slots;
        let capacity = slots.available_permits();
        let mut reservation = quota_reservation(&job, 0, 1).await.expect("durable reservation");
        reservation.mark_commit_started().await.expect("durable marker");
        let Some(ReservationLedgerData::Single(data)) = reservation.ledger.as_ref() else {
            panic!("expected a v1 reservation");
        };
        let operation_id = data.operation_id;
        let operation = job
            .store
            .new_ns_lock(RUSTFS_META_BUCKET, &operation_lock_object(&object, operation_id))
            .await
            .expect("operation lock");
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("block settlement after the marker");
        tokio::time::timeout(Duration::from_secs(1), reservation.commit())
            .await
            .expect("publication must not wait for the blocked v1 settlement");
        assert_eq!(slots.available_permits(), capacity - 1);
        assert_eq!(job.store.ctx.detached_mutation_count(), 1);
        assert!(operation.get_write_lock_quiet(Duration::from_millis(10)).await.is_err());
        let pending = read_test_ledger(&job).await;
        assert_eq!(pending.accounted_usage, 11);
        assert!(pending.reservations[&operation_id].commit_started);

        fail_next_quota_ledger_save_for_test();
        drop(guard);
        assert!(job.store.ctx.wait_for_detached_mutations(Duration::from_secs(10)).await);
        let settled = read_test_ledger(&job).await;
        assert_eq!(settled.accounted_usage, 11);
        assert!(settled.reservations.is_empty(), "the tracked task owns the retry");
        assert_eq!(slots.available_permits(), capacity);

        let _full = Arc::clone(slots)
            .try_acquire_many_owned(capacity.try_into().expect("slot count fits"))
            .expect("fill the background budget");
        let mut reservation = quota_reservation(&job, 0, 1).await.expect("second reservation");
        reservation.mark_commit_started().await.expect("second marker");
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("block the inline fallback");
        let mut fallback = Box::pin(reservation.commit());
        assert!(futures::poll!(fallback.as_mut()).is_pending());
        assert_eq!(job.store.ctx.detached_mutation_count(), 0);
        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), fallback)
            .await
            .expect("inline settlement completes");
        assert!(read_test_ledger(&job).await.reservations.is_empty());
        drop(_full);

        let mut reservation = quota_reservation(&job, 1, 0).await.expect("shrinking reservation");
        reservation.mark_commit_started().await.expect("shrinking marker");
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("block the shrinking settlement");
        let mut shrink = Box::pin(reservation.commit());
        assert!(futures::poll!(shrink.as_mut()).is_pending());
        assert_eq!(slots.available_permits(), capacity);
        drop(guard);
        tokio::time::timeout(Duration::from_secs(10), shrink)
            .await
            .expect("shrinking settlement completes inline");
        assert!(read_test_ledger(&job).await.reconcile_required);
    }

    #[tokio::test]
    #[serial]
    async fn v1_same_size_overwrite_skips_the_ledger_lock() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        let before = read_test_ledger_synchronized(&job).await;
        // A same-size overwrite changes no accounted bytes. It must not wait
        // on the per-bucket ledger lock that admission and settlement use.
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_zero_growth_test", get_lock_acquire_timeout())
            .await
            .expect("hold the ledger lock");
        let reservation = tokio::time::timeout(Duration::from_secs(1), quota_reservation(&job, 25, 25))
            .await
            .expect("a same-size overwrite must not wait on the ledger")
            .expect("same-size admission");
        assert!(reservation.ledger.is_none(), "no ledger reservation for zero growth");
        drop(reservation);
        drop(guard);

        let after = read_test_ledger_synchronized(&job).await;
        assert_eq!(after.writer_revision, before.writer_revision, "zero growth must not save the ledger");
        assert_eq!(after.accounted_usage, before.accounted_usage);
        assert!(after.reservations.is_empty());

        let growing = quota_reservation(&job, 25, 26).await.expect("growing reservation");
        assert!(growing.ledger.is_some(), "a growing write still uses the ledger");
        growing.abort().await;
    }

    async fn queue_v1_test_admissions(
        job: &ReconcileJob,
        names: &[&str],
    ) -> Vec<tokio::task::JoinHandle<Result<QuotaReservation>>> {
        let key = V1LedgerKey::new(&job.store, ledger_object(&job.bucket));
        let mut requests = Vec::with_capacity(names.len());
        for (followers, name) in names.iter().enumerate() {
            let context = begin(&job.store.ctx, &job.bucket, name, &ObjectOptions::default(), 0, 0)
                .await
                .expect("quota context");
            requests.push(tokio::spawn(async move { context.reserve(0, 1).await }));
            tokio::time::timeout(Duration::from_secs(10), async {
                while !v1_ledger_lanes()
                    .waiting
                    .get(&key)
                    .is_some_and(|waiting| waiting.len() == followers)
                {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("request joined the admission batch");
        }
        requests
    }

    #[tokio::test]
    #[serial]
    async fn v1_admission_batch_enforces_the_cap_and_only_reports_durable_balances() {
        let (_directories, job) = reconciliation_fixture(12).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        for (fail_save, cancel_first) in [(true, false), (false, false), (false, true)] {
            let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
                .await
                .expect("hold the ledger while the admissions join");
            let mut requests = queue_v1_test_admissions(&job, &["first", "second", "third"]).await;
            let first = requests.remove(0);
            let second = requests.remove(0);
            let third = requests.remove(0);
            if fail_save {
                fail_next_quota_ledger_save_for_test();
            }
            if cancel_first {
                first.abort();
                assert!(first.await.is_err());
                drop(guard);
                let second = second.await.expect("second task").expect("first available byte");
                let third = third.await.expect("third task").expect("second available byte");
                assert_eq!(read_test_ledger(&job).await.accounted_usage, 12);
                second.abort().await;
                third.abort().await;
                assert!(read_test_ledger(&job).await.reservations.is_empty());
                continue;
            }
            drop(guard);
            let first = first.await.expect("first task");
            let second = second.await.expect("second task");
            let third = third.await.expect("third task");
            if fail_save {
                assert!(matches!(first, Err(StorageError::Unexpected)));
                assert!(matches!(second, Err(StorageError::Unexpected)));
                assert!(
                    matches!(third, Err(StorageError::Unexpected)),
                    "a failed save must not look like a full bucket"
                );
            } else {
                let first = first.expect("first available byte");
                let second = second.expect("second available byte");
                assert!(matches!(third, Err(StorageError::QuotaExceeded { current: 12, limit: 12 })));
                let ledger = read_test_ledger(&job).await;
                assert_eq!(ledger.accounted_usage, 12);
                assert_eq!(ledger.reservations.len(), 2);
                first.abort().await;
                second.abort().await;
            }
            let ledger = read_test_ledger(&job).await;
            assert_eq!(ledger.accounted_usage, 10);
            assert!(ledger.reservations.is_empty());
        }
    }

    #[tokio::test]
    #[serial]
    async fn v1_admission_recovery_keeps_other_writers_independent() {
        let (_directories, job) = reconciliation_fixture(12).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("hold the ledger while seeding an orphan");
        let mut ledger = read_test_ledger(&job).await;
        let orphan = Uuid::new_v4();
        ledger
            .reserve(
                orphan,
                PersistedReservation {
                    object: "abandoned".to_owned(),
                    old_size: 0,
                    new_size: 1,
                    created_at: now_unix() - 60,
                    pool_index: Some(0),
                    set_index: Some(0),
                    commit_started: false,
                },
            )
            .expect("seed a precharged orphan");
        save_ledger_locked(Arc::clone(&job.store), &object, &mut ledger, &guard)
            .await
            .expect("persist the orphan");
        let requests = queue_v1_test_admissions(&job, &["first", "second"]).await;
        fail_next_quota_ledger_save_for_test();
        drop(guard);
        let mut successes = 0;
        let mut faults = 0;
        for request in requests {
            match request.await.expect("admission task") {
                Ok(reservation) => {
                    successes += 1;
                    reservation.abort().await;
                }
                Err(StorageError::Unexpected) => faults += 1,
                Err(other) => panic!("unexpected error: {other}"),
            }
        }
        assert_eq!((successes, faults), (1, 1));
    }

    #[tokio::test]
    #[serial]
    async fn v1_recount_takes_the_next_local_batch_guard_after_a_durable_save() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        let key = V1LedgerKey::new(&job.store, object.clone());
        let (waiter, mut receiver) = V1RecountWaiter::register(key.clone()).expect("recount turn");
        assert!(V1RecountWaiter::register(key.clone()).is_none());
        let reservation = quota_reservation(&job, 0, 2).await.expect("admission");
        let guard = receiver
            .try_recv()
            .expect("successful batch hands off its exclusive ledger guard");
        let lock = job.store.new_ns_lock(RUSTFS_META_BUCKET, &object).await.expect("ledger lock");
        assert!(lock.still_holds_write_guard(&guard));
        let ledger = read_test_ledger(&job).await;
        assert_eq!(ledger.accounted_usage, 12);
        assert_eq!(ledger.reservations.len(), 1);
        drop(guard);
        drop(waiter);
        let (waiter, receiver) = V1RecountWaiter::register(key.clone()).expect("next recount");
        drop(receiver);
        reservation.abort().await;
        drop(waiter);
        assert!(!v1_ledger_lanes().recounts.contains_key(&key));
        assert_eq!(read_test_ledger_synchronized(&job).await.accounted_usage, 10);
    }

    #[tokio::test]
    #[serial]
    async fn v1_failed_batch_does_not_pass_a_guard_to_reconciliation() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let key = V1LedgerKey::new(&job.store, ledger_object(&job.bucket));
        let (waiter, mut receiver) = V1RecountWaiter::register(key.clone()).expect("recount turn");
        fail_next_quota_ledger_save_for_test();
        assert!(matches!(quota_reservation(&job, 0, 2).await, Err(StorageError::Unexpected)));
        assert!(matches!(receiver.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        drop(waiter);
        assert!(!v1_ledger_lanes().recounts.contains_key(&key));
        assert_eq!(read_test_ledger_synchronized(&job).await.accounted_usage, 10);
    }

    #[tokio::test]
    #[serial]
    async fn v1_recount_does_not_share_batches_or_locks_across_store_generations() {
        let (directories, old) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        let current = metadata_sys::test_support::open_store_over_temp_disks(&directories).await;
        assert_eq!(old.id, current.id);
        assert!(!Arc::ptr_eq(&old, &current));
        let object = ledger_object("reloaded");
        let old_key = V1LedgerKey::new(&old, object.clone());
        let current_key = V1LedgerKey::new(&current, object.clone());
        let (old_waiter, mut old_receiver) = V1RecountWaiter::register(old_key.clone()).expect("old store");
        let (current_waiter, mut current_receiver) =
            V1RecountWaiter::register(current_key.clone()).expect("independent store generation");
        let guard = lock_v1_ledger(&old, &object, "quota_test", get_lock_acquire_timeout())
            .await
            .expect("old ledger");
        release_v1_batch_guard(&old, &object, guard);
        drop(old_receiver.try_recv().expect("old store takes its own lock"));
        assert!(matches!(current_receiver.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        drop(old_waiter);
        assert!(!v1_ledger_lanes().recounts.contains_key(&old_key));
        assert!(v1_ledger_lanes().recounts.contains_key(&current_key));
        drop(current_waiter);
    }

    #[tokio::test]
    #[serial]
    async fn v1_recount_wait_is_keyed_cancellable_and_reuses_only_the_held_guard() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        let key = V1LedgerKey::new(&job.store, object.clone());
        let guard = lock_v1_ledger(&job.store, &object, "quota_test", get_lock_acquire_timeout())
            .await
            .expect("hold ledger");
        let mut cancelled = Box::pin(lock_v1_recount(&job.store, &object));
        assert!(futures::poll!(cancelled.as_mut()).is_pending());
        assert!(v1_ledger_lanes().recounts.contains_key(&key));
        drop(cancelled);
        assert!(!v1_ledger_lanes().recounts.contains_key(&key));

        let mut waiting = Box::pin(lock_v1_recount(&job.store, &object));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        let other = ledger_object("unrelated");
        let unrelated = lock_v1_ledger(&job.store, &other, "quota_test", get_lock_acquire_timeout())
            .await
            .expect("unrelated ledger");
        release_v1_batch_guard(&job.store, &other, unrelated);
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        release_v1_batch_guard(&job.store, &object, Arc::clone(&guard));
        let acquired = waiting.await.expect("same exclusive guard");
        assert!(Arc::ptr_eq(&guard, &acquired));
        assert!(!v1_ledger_lanes().recounts.contains_key(&key));
    }

    #[tokio::test]
    #[serial]
    async fn v1_recount_wait_ignores_released_batch_guard() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        let lock = job.store.new_ns_lock(RUSTFS_META_BUCKET, &object).await.expect("ledger lock");
        let mut released = lock.get_write_lock(get_lock_acquire_timeout()).await.expect("initial writer");
        assert!(released.release());
        let released = Arc::new(released);

        let guard = lock_v1_ledger(&job.store, &object, "quota_test", get_lock_acquire_timeout())
            .await
            .expect("hold ledger");
        let mut waiting = Box::pin(lock_v1_recount(&job.store, &object));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        release_v1_batch_guard(&job.store, &object, released);
        assert!(
            futures::poll!(waiting.as_mut()).is_pending(),
            "released guard must not consume or fail the waiting recount"
        );
        release_v1_batch_guard(&job.store, &object, Arc::clone(&guard));
        let acquired = waiting.await.expect("healthy exclusive guard");
        assert!(Arc::ptr_eq(&guard, &acquired));
    }

    #[tokio::test]
    #[serial]
    async fn v1_mixed_batch_shares_a_single_durable_save() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let first = quota_reservation(&job, 0, 2).await.expect("first reservation");
        let Some(ReservationLedgerData::Single(data)) = first.ledger.as_ref() else {
            panic!("first v1 reservation");
        };
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("hold ledger while admission and commit queue together");
        let admission = queue_v1_test_admissions(&job, &["next"])
            .await
            .pop()
            .expect("queued admission");
        let mark = enqueue_v1_ledger_update(
            data,
            LedgerUpdateKind::MarkCommitStarted,
            first.metadata_guard.as_ref(),
            get_lock_acquire_timeout(),
        );
        fail_next_quota_ledger_save_for_test();
        drop(guard);
        let (admission, mark) = tokio::join!(admission, mark);
        assert!(matches!(admission.expect("admission task"), Err(StorageError::Unexpected)));
        assert!(matches!(mark.expect("marker response"), Err(StorageError::Unexpected)));
        let ledger = read_test_ledger(&job).await;
        assert_eq!(ledger.accounted_usage, 12);
        assert_eq!(ledger.reservations.len(), 1);
        assert!(!ledger.reservations[&data.operation_id].commit_started);
        first.abort().await;
    }

    #[tokio::test]
    #[serial]
    async fn v1_mixed_batch_keeps_unowned_recovery_independent_of_commit() {
        let (_directories, job) = reconciliation_fixture(13).await;
        job.run().await.expect("bootstrap");
        let first = quota_reservation(&job, 0, 2).await.expect("first reservation");
        let Some(ReservationLedgerData::Single(data)) = first.ledger.as_ref() else {
            panic!("first v1 reservation");
        };
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("hold ledger while seeding an orphan");
        let mut ledger = read_test_ledger(&job).await;
        let orphan = Uuid::new_v4();
        ledger
            .reserve(
                orphan,
                PersistedReservation {
                    object: "abandoned".into(),
                    new_size: 1,
                    created_at: now_unix() - 60,
                    ..data.reservation.clone()
                },
            )
            .expect("reserve last byte");
        save_ledger_locked(Arc::clone(&job.store), &object, &mut ledger, &guard)
            .await
            .expect("persist orphan");
        let admission = queue_v1_test_admissions(&job, &["next"])
            .await
            .pop()
            .expect("queued admission");
        let mark = enqueue_v1_ledger_update(
            data,
            LedgerUpdateKind::MarkCommitStarted,
            first.metadata_guard.as_ref(),
            get_lock_acquire_timeout(),
        );
        fail_next_quota_ledger_save_for_test();
        drop(guard);
        assert!(matches!(mark.await.expect("marker response"), Err(StorageError::Unexpected)));
        let next = admission.await.expect("admission task").expect("recover last byte");
        let ledger = read_test_ledger(&job).await;
        assert_eq!(ledger.accounted_usage, 13);
        assert!(!ledger.reservations.contains_key(&orphan));
        assert!(!ledger.reservations[&data.operation_id].commit_started);
        next.abort().await;
        first.abort().await;
    }

    #[tokio::test]
    #[serial]
    async fn v1_group_commit_shares_durability_and_isolates_rejected_updates() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let first = quota_reservation(&job, 0, 2).await.expect("first reservation");
        let second = quota_reservation(&job, 0, 3).await.expect("second reservation");
        let Some(ReservationLedgerData::Single(first_data)) = first.ledger.as_ref() else {
            panic!("first v1 reservation");
        };
        let Some(ReservationLedgerData::Single(second_data)) = second.ledger.as_ref() else {
            panic!("second v1 reservation");
        };
        let object = ledger_object(&job.bucket);
        let mark = LedgerUpdateKind::MarkCommitStarted;
        let enqueue = |reservation: &QuotaReservation, data, kind| {
            enqueue_v1_ledger_update(data, kind, reservation.metadata_guard.as_ref(), get_lock_acquire_timeout())
        };

        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("hold the ledger while submitting both markers");
        let mut first_result = enqueue(&first, first_data, mark);
        let mut second_result = enqueue(&second, second_data, mark);
        assert!(matches!(first_result.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        assert!(matches!(second_result.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        fail_next_quota_ledger_save_for_test();
        drop(guard);
        assert!(matches!(first_result.await.expect("first response"), Err(StorageError::Unexpected)));
        assert!(matches!(second_result.await.expect("second response"), Err(StorageError::Unexpected)));
        let ledger = read_test_ledger(&job).await;
        assert_eq!(ledger.accounted_usage, 15);
        assert!(ledger.reservations.values().all(|reservation| !reservation.commit_started));

        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("hold the ledger across the first request's deadline");
        let expired = enqueue_v1_ledger_update(first_data, mark, first.metadata_guard.as_ref(), Duration::from_millis(25));
        let mut follower = enqueue(&second, second_data, mark);
        assert!(matches!(
            expired.await.expect("leader timeout response"),
            Err(StorageError::Lock(rustfs_lock::error::LockError::Timeout { .. }))
        ));
        assert!(matches!(follower.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        drop(guard);
        follower
            .await
            .expect("follower response")
            .expect("follower retains its own deadline");
        let ledger = read_test_ledger(&job).await;
        assert!(!ledger.reservations[&first_data.operation_id].commit_started);
        assert!(ledger.reservations[&second_data.operation_id].commit_started);

        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("hold the ledger while submitting invalid and valid updates");
        let mut ledger = read_test_ledger(&job).await;
        ledger
            .reservations
            .get_mut(&first_data.operation_id)
            .expect("first record")
            .object = "different-object".to_owned();
        save_ledger_locked(Arc::clone(&job.store), &object, &mut ledger, &guard)
            .await
            .expect("persist a record that mismatches the first settlement");
        let invalid = enqueue(&first, first_data, LedgerUpdateKind::Settle { committed: false });
        let valid = enqueue(&second, second_data, LedgerUpdateKind::Settle { committed: false });
        drop(guard);
        assert!(matches!(
            invalid.await.expect("rejected update response"),
            Err(StorageError::PartMissingOrCorrupt)
        ));
        valid.await.expect("valid update response").expect("durable settlement");
        let ledger = read_test_ledger(&job).await;
        assert_eq!(ledger.accounted_usage, 12);
        assert!(!ledger.reservations[&first_data.operation_id].commit_started);
        assert!(!ledger.reservations.contains_key(&second_data.operation_id));
        assert_eq!(ledger.reservations[&first_data.operation_id].object, "different-object");
        first.defer_after_fence();
        second.defer_after_fence();
    }

    #[tokio::test]
    #[serial]
    async fn v1_group_commit_keeps_operation_owner_after_waiter_cancellation() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let reservation = quota_reservation(&job, 0, 2).await.expect("reserve");
        let Some(ReservationLedgerData::Single(data)) = reservation.ledger.as_ref() else {
            panic!("v1 reservation");
        };
        let operation_id = data.operation_id;
        let operation_lock = job
            .store
            .new_ns_lock(RUSTFS_META_BUCKET, &operation_lock_object(&data.ledger_object, operation_id))
            .await
            .expect("operation lock");
        let guard = lock_v1_ledger(&job.store, &data.ledger_object, "quota_ledger_test_hold", get_lock_acquire_timeout())
            .await
            .expect("hold the ledger during cancellation");
        let result = enqueue_v1_ledger_update(
            data,
            LedgerUpdateKind::MarkCommitStarted,
            reservation.metadata_guard.as_ref(),
            get_lock_acquire_timeout(),
        );
        drop(result);
        reservation.defer_after_fence();
        assert!(
            operation_lock.get_write_lock_quiet(Duration::from_millis(10)).await.is_err(),
            "the batch must retain the reservation owner while the marker is in flight"
        );
        drop(guard);
        let _operation_owner = operation_lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("batch releases the operation owner after persistence");
        assert!(read_test_ledger(&job).await.reservations[&operation_id].commit_started);
    }

    #[tokio::test]
    #[serial]
    async fn v1_admission_reaps_an_old_revision_before_bootstrapping() {
        let (_directories, job) = reconciliation_fixture(11).await;
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_seed", get_lock_acquire_timeout())
            .await
            .expect("ledger lock");
        let previous_revision = job.quota_revision - time::Duration::seconds(1);
        let mut ledger = QuotaLedger::new(job.bucket_incarnation, previous_revision, 10);
        ledger
            .reserve(
                Uuid::new_v4(),
                PersistedReservation {
                    object: "abandoned".to_owned(),
                    old_size: 0,
                    new_size: 1,
                    created_at: now_unix() - 60,
                    pool_index: Some(0),
                    set_index: Some(0),
                    commit_started: false,
                },
            )
            .expect("precharge the old reservation");
        save_ledger_locked(Arc::clone(&job.store), &object, &mut ledger, &guard)
            .await
            .expect("persist the old ledger");
        drop(guard);

        assert!(matches!(quota_reservation(&job, 0, 1).await, Err(StorageError::SlowDown)));
        drain_reconciliation_scheduler(&job).await;
        let ledger = read_test_ledger(&job).await;
        assert!(ledger.matches(job.bucket_incarnation, job.quota_revision));
        assert!(ledger.reservations.is_empty());
        assert_eq!(ledger.accounted_usage, 10);

        let reservation = quota_reservation(&job, 0, 1).await.expect("admit the remaining byte");
        assert!(matches!(
            quota_reservation(&job, 0, 1).await,
            Err(StorageError::QuotaExceeded { current: 11, limit: 11 })
        ));
        reservation.abort().await;
        let ledger = read_test_ledger(&job).await;
        assert_eq!(ledger.accounted_usage, 10);
        assert!(ledger.reservations.is_empty());
    }

    #[tokio::test]
    #[serial]
    async fn quota_reconciliation_bootstrap_is_single_flight_without_request_guards() {
        use std::sync::atomic::Ordering;
        let (_directories, job) = reconciliation_fixture(10).await;
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        assert!(
            matches!(quota_reservation(&job, 0, 1).await, Err(StorageError::SlowDown)),
            "unknown usage cannot admit a reservation"
        );
        pause.reached().await;
        assert!(
            matches!(
                load_ledger_locked(Arc::clone(&job.store), &ledger_object(&job.bucket)).await,
                Err(StorageError::ConfigNotFound)
            ),
            "bootstrap must not publish zero usage"
        );
        assert!(matches!(quota_reservation(&job, 0, 1).await, Err(StorageError::SlowDown)));
        // Bypass the local scheduler, exercising the cross-node ownership boundary.
        tokio::time::timeout(Duration::from_secs(2), job.run())
            .await
            .expect("contender must not wait for a scan")
            .expect("another owner is active");
        let lifecycle = tokio::time::timeout(Duration::from_secs(2), job.store.acquire_bucket_lifecycle_write_lock(&job.bucket))
            .await
            .expect("scan does not retain lifecycle readers")
            .expect("lifecycle writer");
        let metadata = tokio::time::timeout(
            Duration::from_secs(2),
            metadata_sys::acquire_bucket_metadata_transaction_lock_in(&job.store.ctx, &job.bucket),
        )
        .await
        .expect("scan does not retain metadata readers")
        .expect("metadata writer");
        drop(metadata);
        drop(lifecycle);
        pause.0.release.notify_one();
        wait_for_reconcile_owner(&job).await;
        let ledger = read_test_ledger(&job).await;
        assert_eq!(ledger.accounted_usage, 10);
        assert!(ledger.reservations.is_empty());
        assert!(!ledger.writer_revision.is_nil());
        for _ in 0..3 {
            assert!(matches!(quota_reservation(&job, 0, 1).await, Err(StorageError::QuotaExceeded { .. })));
            job.run().await.expect("persisted cooldown");
        }
        drain_reconciliation_scheduler(&job).await;
        assert_eq!(
            pause.0.scans.load(Ordering::SeqCst),
            1,
            "denied requests cannot repeatedly scan a full bucket"
        );
    }

    async fn put_test_object(job: &ReconcileJob, key: &str, size: usize, opts: &ObjectOptions) -> Result<()> {
        use crate::object_api::PutObjReader;
        use crate::storage_api_contracts::object::ObjectIO;
        let mut data = PutObjReader::from_vec(vec![1; size]);
        job.store.put_object(&job.bucket, key, &mut data, opts).await.map(drop)
    }

    /// GHSA-jgc7-6p8w-c944: both recount paths must include objects sharing a version directory.
    #[tokio::test]
    #[serial]
    async fn ghsa_jgc7_quota_recounts_include_keys_inside_a_parent_data_dir() {
        let seed = 2 * 1024 * 1024;
        let (directories, job) = reconciliation_fixture_with_usage(10 * 1024 * 1024, seed, 0).await;
        initialize_quota_ledger_for_test(Arc::clone(&job.store), &job.bucket)
            .await
            .expect("initial quota reconciliation");
        let parent = directories[0].path().join(&job.bucket).join("seed");
        let raw = tokio::fs::read(parent.join(crate::disk::STORAGE_FORMAT_FILE))
            .await
            .expect("parent metadata");
        let data_dir = rustfs_filemeta::FileMeta::load(&raw)
            .expect("decode parent")
            .get_data_dirs()
            .expect("version directories")
            .into_iter()
            .flatten()
            .next()
            .expect("non-inline parent");
        assert!(parent.join(data_dir.to_string()).join("part.1").is_file());
        let exact = format!("seed/{data_dir}");
        let nested = format!("{exact}/prefix/key");
        let opts = ObjectOptions::default();
        put_test_object(&job, &exact, 23, &opts).await.expect("write UUID child");
        let seed_bytes = u64::try_from(seed).expect("seed size");
        assert_eq!(
            exact_bucket_usage(&job.store, &job.bucket, None)
                .await
                .expect("single key recount"),
            seed_bytes + 23,
            "the UUID itself must count before it has children"
        );
        put_test_object(&job, &nested, 17, &opts).await.expect("write nested child");

        let page = Arc::clone(&job.store)
            .list_objects_v2(&job.bucket, "seed/", None, Some("/".to_owned()), 100, false, None, false)
            .await
            .expect("prefix listing with delimiter");
        assert_eq!(page.objects.iter().map(|obj| obj.name.as_str()).collect::<Vec<_>>(), [exact.as_str()]);
        assert_eq!(page.prefixes, [format!("{exact}/")]);

        let mut expected = [0_u64; SHARDED_LEDGER_COUNT as usize];
        for (name, size) in [("seed", seed_bytes), (&exact, 23), (&nested, 17)] {
            expected[usize::from(shard_index(name))] += size;
        }
        let mut actual = [0_u64; SHARDED_LEDGER_COUNT as usize];
        let total = exact_bucket_usage(&job.store, &job.bucket, Some(&mut actual))
            .await
            .expect("authoritative recount");
        assert_eq!(total, expected.iter().sum::<u64>());
        assert_eq!(actual, expected, "authoritative shard accounting");
        assert_eq!(exact_shard_usages(&job.store, &job.bucket).await.expect("version listing"), expected);

        // Rebuild the disk registry and the listing cache from the same media.
        use crate::storage_api_contracts::object::ObjectIO;
        use tokio::io::AsyncReadExt;
        let bucket = job.bucket.clone();
        job.store.ctx.background_cancel_token().expect("background token").cancel();
        drop(job);
        let reopened = metadata_sys::test_support::open_store_over_temp_disks(&directories).await;
        metadata_sys::init_bucket_metadata_sys(Arc::clone(&reopened), Vec::new()).await;
        assert_eq!(exact_shard_usages(&reopened, &bucket).await.expect("cold recount"), expected);
        for (name, size) in [("seed", seed), (exact.as_str(), 23), (nested.as_str(), 17)] {
            let mut reader = reopened
                .get_object_reader(&bucket, name, None, Default::default(), &opts)
                .await
                .expect("reopen object");
            let mut data = Vec::new();
            reader.stream.read_to_end(&mut data).await.expect("read the entire object");
            assert_eq!(data.len(), size);
            assert!(data.iter().all(|byte| *byte == 1));
        }
        reopened.ctx.background_cancel_token().expect("background token").cancel();
    }

    async fn delete_test_object(job: &ReconcileJob, key: &str) {
        job.store
            .delete_object(&job.bucket, key, ObjectOptions::default())
            .await
            .expect("delete stored usage");
    }

    /// Rewrite the ledger the way a node without overlapping recounts does:
    /// it does not know `scan_seed` and saves a fresh writer revision.
    async fn rewrite_ledger_as_older_node(job: &ReconcileJob) {
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_older_node", get_lock_acquire_timeout())
            .await
            .expect("ledger lock");
        let mut document = serde_json::to_value(read_test_ledger(job).await).expect("ledger JSON");
        let fields = document.as_object_mut().expect("ledger map");
        fields.remove("scan_seed");
        fields.insert("writer_revision".to_owned(), serde_json::json!(Uuid::new_v4()));
        let mut opts = ObjectOptions {
            max_parity: true,
            no_lock: true,
            ..Default::default()
        };
        let _ = opts.set_quota_admission(0, u64::MAX);
        opts.add_owned_write_lock(Arc::clone(&guard), RUSTFS_META_BUCKET, &object);
        opts.write_completion = crate::object_api::WriteCompletion::TailDrained;
        save_config_with_opts(
            Arc::clone(&job.store),
            &object,
            serde_json::to_vec(&document).expect("older node JSON"),
            &opts,
        )
        .await
        .expect("older node rewrites the ledger");
    }

    #[tokio::test]
    #[serial]
    async fn quota_recount_counts_a_concurrent_put_twice_and_still_admits_after_deletes() {
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let plain = ObjectOptions::default();
        put_test_object(&job, "a", 40, &plain).await.expect("a");
        put_test_object(&job, "b", 35, &plain).await.expect("b");
        put_test_object(&job, "w", 1, &plain).await.expect("w");
        // Deletes give no credit: 46 bytes stay live while the ledger keeps 86.
        delete_test_object(&job, "a").await;
        drain_reconciliation_scheduler(&job).await;
        expire_reconciliation_backoff(&job).await;

        let stop = Arc::new(AtomicBool::new(false));
        let overwrites = Arc::new(AtomicU64::new(0));
        let writer = tokio::spawn({
            let job = job.clone();
            let stop = Arc::clone(&stop);
            let overwrites = Arc::clone(&overwrites);
            async move {
                while !stop.load(Ordering::SeqCst) {
                    put_test_object(&job, "w", 1, &ObjectOptions::default()).await?;
                    overwrites.fetch_add(1, Ordering::SeqCst);
                }
                Ok::<(), StorageError>(())
            }
        });

        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        assert!(matches!(
            put_test_object(&job, "fit", 30, &plain).await,
            Err(StorageError::QuotaExceeded { .. })
        ));
        // The refused PUT started a recount that seeded while other writes kept landing.
        pause.reached().await;
        let at_seed = overwrites.load(Ordering::SeqCst);
        assert!(
            read_test_ledger_synchronized(&job).await.scan_seed.is_some(),
            "the recount seeded over in-flight writes"
        );
        // Admitted after the seed and visible to the walk: counted twice.
        put_test_object(&job, "hot", 5, &plain)
            .await
            .expect("hot fits the stale ledger");
        pause.0.release.notify_one();
        drain_reconciliation_scheduler(&job).await;

        let published = read_test_ledger_synchronized(&job).await;
        let live = 10 + 35 + 1 + 5;
        assert!(published.scan_seed.is_none(), "the overlapping recount published");
        assert_eq!(
            published.accounted_usage,
            live + 5,
            "the walk and the growth since the seed both count hot"
        );
        // No other recount can publish before this retry: the retry interval is persisted.
        put_test_object(&job, "fit", 30, &plain)
            .await
            .expect("a fitting PUT is admitted from that recount");
        // 81 bytes are live, so 20 more exceed the limit even with an exact count.
        assert!(matches!(
            put_test_object(&job, "over", 20, &plain).await,
            Err(StorageError::QuotaExceeded { .. })
        ));

        stop.store(true, Ordering::SeqCst);
        writer.await.expect("writer join").expect("overwrites are never refused");
        assert!(overwrites.load(Ordering::SeqCst) > at_seed, "overwrites stayed active across the recount");
    }

    #[tokio::test]
    #[serial]
    async fn quota_recount_is_refused_when_an_older_writer_rewrites_the_ledger() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        put_test_object(&job, "a", 40, &ObjectOptions::default()).await.expect("a");
        delete_test_object(&job, "a").await;
        drain_reconciliation_scheduler(&job).await;
        expire_reconciliation_backoff(&job).await;
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforePublish);
        let worker = tokio::spawn({
            let job = job.clone();
            async move { job.run().await }
        });
        pause.reached().await;
        rewrite_ledger_as_older_node(&job).await;
        let written = read_test_ledger(&job).await;
        assert!(written.scan_seed.is_none());
        pause.0.release.notify_one();
        worker.await.expect("worker join").expect("stale recount discarded");
        let current = read_test_ledger(&job).await;
        assert_eq!(
            current.writer_revision, written.writer_revision,
            "a stale recount must not replace the older writer"
        );
        assert_eq!(current.accounted_usage, 50);
    }

    #[tokio::test]
    #[serial]
    async fn quota_recount_keeps_growth_and_follow_up_work_from_concurrent_settlement() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        for (settlement, published, follow_up) in [
            ("pending", 15, false),
            ("abort", 10, false),
            ("shrink", 10, true),
            ("reap", 15, true),
            ("grow", 15, false),
        ] {
            // Deleted bytes stay charged, so a discarded recount keeps 7 bytes
            // more than a published one.
            put_test_object(&job, "stale", 7, &ObjectOptions::default())
                .await
                .expect("stale");
            delete_test_object(&job, "stale").await;
            drain_reconciliation_scheduler(&job).await;
            assert_eq!(read_test_ledger(&job).await.accounted_usage, 17, "{settlement}: stale balance");
            expire_reconciliation_backoff(&job).await;
            let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforePublish);
            let worker = tokio::spawn({
                let job = job.clone();
                async move { job.run().await }
            });
            pause.reached().await;
            let (old, new) = if settlement == "shrink" { (10, 4) } else { (0, 5) };
            let mut reservation = quota_reservation(&job, old, new).await.expect("admission while scanning");
            let pending = match settlement {
                "pending" => Some(reservation),
                "abort" => {
                    reservation.abort().await;
                    None
                }
                "shrink" | "grow" => {
                    reservation.mark_commit_started().await.expect("commit marker");
                    reservation.commit().await;
                    assert!(job.store.ctx.wait_for_detached_mutations(Duration::from_secs(10)).await);
                    None
                }
                "reap" => {
                    reservation.mark_commit_started().await.expect("commit marker");
                    reservation.defer_after_fence();
                    drop(
                        lock_and_reap_v1_ledger(&job.store, &job.bucket, &ledger_object(&job.bucket))
                            .await
                            .expect("reap orphan"),
                    );
                    None
                }
                _ => unreachable!(),
            };
            pause.0.release.notify_one();
            worker.await.expect("worker join").expect("recount publishes");
            let ledger = read_test_ledger(&job).await;
            assert_eq!(ledger.accounted_usage, published, "{settlement}: published balance");
            assert_eq!(ledger.reservations.len(), usize::from(pending.is_some()), "{settlement}: reservations");
            assert_eq!(ledger.reconcile_required, follow_up, "{settlement}: follow-up recount request");
            let stored = read_config_no_lock(Arc::clone(&job.store), &ledger_object(&job.bucket))
                .await
                .expect("stored ledger");
            assert!(
                !String::from_utf8_lossy(&stored).contains("scan_seed"),
                "{settlement}: an idle ledger keeps the format older nodes write"
            );
            if let Some(reservation) = pending {
                reservation.abort().await;
                assert_eq!(read_test_ledger(&job).await.accounted_usage, 10);
            }
            // Clear the follow-up so each case starts from an exact balance.
            if follow_up {
                expire_reconciliation_backoff(&job).await;
                job.run().await.expect("follow-up recount");
                assert!(!read_test_ledger(&job).await.reconcile_required);
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn quota_recount_counts_a_suspended_null_overwrite_at_a_listing_page_boundary() {
        use crate::bucket::metadata::BUCKET_VERSIONING_CONFIG;
        let versioning = |status: &str| {
            format!("<VersioningConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>{status}</Status></VersioningConfiguration>")
                .into_bytes()
        };
        // 999 keys list before "k", so a 1,000-entry version page ends after the
        // newest version of "k" and before its null version.
        let (_directories, job) = reconciliation_fixture_with_usage(1_000_000, 10, 999).await;
        job.run().await.expect("bootstrap");
        let plain = ObjectOptions::default();
        put_test_object(&job, "k", 20, &plain).await.expect("null version");
        // Deleted bytes stay charged, so only a published recount drops these 7.
        put_test_object(&job, "z", 7, &plain).await.expect("stale");
        delete_test_object(&job, "z").await;
        metadata_sys::update_in(&job.store.ctx, &job.bucket, BUCKET_VERSIONING_CONFIG, versioning("Enabled"))
            .await
            .expect("enable versioning");
        let versioned = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        put_test_object(&job, "k", 1, &versioned).await.expect("versioned M");
        metadata_sys::update_in(&job.store.ctx, &job.bucket, BUCKET_VERSIONING_CONFIG, versioning("Suspended"))
            .await
            .expect("suspend versioning");
        drain_reconciliation_scheduler(&job).await;
        expire_reconciliation_backoff(&job).await;
        assert_eq!(read_test_ledger(&job).await.accounted_usage, 1_037, "stale balance before the walk");

        let pause = ReconcilePauseGuard::install_after(&job.bucket, ReconcilePauseStage::DuringScan, 1_000);
        let worker = tokio::spawn({
            let job = job.clone();
            async move { job.run().await }
        });
        pause.reached().await;
        // A same-size null overwrite charges nothing and becomes the newest version of "k".
        let suspended = ObjectOptions {
            version_suspended: true,
            ..Default::default()
        };
        put_test_object(&job, "k", 20, &suspended).await.expect("null overwrite");
        pause.0.release.notify_one();
        worker.await.expect("worker join").expect("recount publishes");

        let ledger = read_test_ledger(&job).await;
        assert!(ledger.scan_seed.is_none(), "the overlapping recount published");
        // seed 10 + 999 fillers + null 20 + M 1
        assert_eq!(ledger.accounted_usage, 1_030, "every live version of k is counted");
    }

    #[tokio::test]
    #[serial]
    async fn quota_denial_with_a_write_in_flight_still_reclaims_deleted_usage() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        put_test_object(&job, "a", 60, &ObjectOptions::default()).await.expect("a");
        delete_test_object(&job, "a").await;
        drain_reconciliation_scheduler(&job).await;
        expire_reconciliation_backoff(&job).await;
        let in_flight = quota_reservation(&job, 0, 1).await.expect("a write in flight");
        assert!(matches!(quota_reservation(&job, 0, 40).await, Err(StorageError::QuotaExceeded { .. })));
        drain_reconciliation_scheduler(&job).await;
        quota_reservation(&job, 0, 40)
            .await
            .expect("the denial reclaimed deleted usage despite the write in flight")
            .abort()
            .await;
        in_flight.abort().await;
        assert_eq!(read_test_ledger(&job).await.accounted_usage, 10);
    }

    #[test]
    fn v1_quota_pressure_respects_failed_legacy_and_unchanged_recounts() {
        let mut control: ReconcileControl = serde_json::from_value(serde_json::json!({
            "bucket_incarnation": Uuid::new_v4(), "quota_revision_unix_nanos": 42, "next_attempt_at": 90,
        }))
        .expect("legacy throttle");
        assert!(!control.early_v1_walk);
        assert!(!control.admits_new_pressure(Some((100, 100))));
        control.published_v1_usage = Some(100);
        assert!(!control.admits_new_pressure(Some((100, 100))));
        assert!(!control.admits_new_pressure(Some((90, 100))));
        control.published_v1_usage = Some(0);
        assert!(!control.admits_new_pressure(None));
        assert!(!control.admits_new_pressure(Some((50, 101))));
        assert!(control.admits_new_pressure(Some((51, 101))));
        assert!(!control.admits_new_pressure(Some((u64::MAX / 2, u64::MAX))));
        assert!(control.admits_new_pressure(Some((u64::MAX, u64::MAX))));
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_activation_counts_existing_bytes_before_the_first_writer() {
        use super::super::{BucketQuota, checker::BucketQuotaSnapshot};

        let (_directories, mut job) = reconciliation_fixture(100).await;
        let old = BucketQuotaSnapshot::read(Arc::clone(&job.store), &job.bucket, false)
            .await
            .expect("quota before the admin update");
        job.quota_revision = old
            .replace_if_current(&job.store, &job.bucket, &BucketQuota::new(Some(12)))
            .await
            .expect("activate a fresh v1 hard quota");
        drain_reconciliation_scheduler(&job).await;
        assert_eq!(read_test_ledger(&job).await.accounted_usage, 10);
        assert!(matches!(quota_reservation(&job, 0, 3).await, Err(StorageError::QuotaExceeded { .. })));
        quota_reservation(&job, 0, 2)
            .await
            .expect("the first writer may use the actual headroom")
            .abort()
            .await;
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_delayed_pressure_cannot_repeat_another_nodes_recount() {
        let (_directories, mut job) = reconciliation_fixture(100).await;
        job.run().await.expect("published ten bytes");
        let before = read_test_ledger(&job).await;
        // A delayed request had seen 80 charged bytes before the winning
        // owner's scan. It must recheck the new balance before walking again.
        job.v1_pressure = Some(V1Pressure {
            settled: 80,
            limit: 100,
            retry_usage: Some(90),
        });
        job.run().await.expect("stale pressure");
        let after = read_test_ledger(&job).await;
        assert_eq!(after.writer_revision, before.writer_revision);
        assert_eq!(after.accounted_usage, 10);
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_import_and_replication_bootstrap_the_committed_revision() {
        use super::super::BucketQuota;
        let (_directories, mut job) = reconciliation_fixture(100).await;
        let sys = metadata_sys::require_bucket_metadata_sys_in(&job.store.ctx).expect("metadata system");
        let proof = crate::services::notification_sys::acquire_cross_pool_fence_fleet_proof().expect("fleet proof");
        for stamp in [None, Some(OffsetDateTime::now_utc() + time::Duration::seconds(5))] {
            job.quota_revision = metadata_sys::update_quota_if_incarnation_stamped(
                sys.clone(),
                &job.bucket,
                serde_json::to_vec(&BucketQuota::new(Some(20))).expect("quota"),
                job.bucket_incarnation,
                &proof,
                stamp,
            )
            .await
            .expect("import or replicate");
            drain_reconciliation_scheduler(&job).await;
            let ledger = read_test_ledger(&job).await;
            assert!(ledger.matches(job.bucket_incarnation, job.quota_revision));
            assert_eq!(ledger.accounted_usage, 10);
        }
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_churn_reclaims_new_growth_during_the_bootstrap_cooldown() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let opts = ObjectOptions::default();
        // Account for 80 new bytes within the cooldown. The last PUT crosses
        // the high-water mark with only the original ten bytes still live.
        for i in 0..8 {
            let key = format!("churn-{i}");
            put_test_object(&job, &key, 10, &opts)
                .await
                .expect("churn PUT below the live limit");
            delete_test_object(&job, &key).await;
            drain_reconciliation_scheduler(&job).await;
            wait_for_v1_settlement(&job).await;
        }
        let usage = read_test_ledger_synchronized(&job).await.accounted_usage;
        // A recount may include the last PUT both as a live key and as pending growth.
        assert!(
            (10..=30).contains(&usage),
            "deleted growth still charged after a new high-water crossing: {usage}"
        );
        assert!(matches!(quota_reservation(&job, 0, 91).await, Err(StorageError::QuotaExceeded { .. })));
    }

    async fn wait_for_v1_settlement(job: &ReconcileJob) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !read_test_ledger_synchronized(job).await.reservations.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("settled growth");
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_churn_starts_recount_with_room_for_four_more_writes() {
        let (_directories, job) = reconciliation_fixture_with_usage(64, 2, 0).await;
        job.run().await.expect("bootstrap");
        let opts = ObjectOptions::default();
        put_test_object(&job, "removed", 42, &opts).await.expect("first PUT");
        delete_test_object(&job, "removed").await;
        wait_for_v1_settlement(&job).await;
        assert_eq!(read_test_ledger_synchronized(&job).await.accounted_usage, 44);

        // At 60/64 even a single background byte prevents the next 4-byte PUT.
        // Start the walk at 48/64 while foreground traffic can still progress.
        put_test_object(&job, "current", 4, &opts).await.expect("crossing PUT");
        drain_reconciliation_scheduler(&job).await;
        let usage = read_test_ledger_synchronized(&job).await.accounted_usage;
        // The live PUT can also be pending at the scan seed.
        assert!((6..=10).contains(&usage), "recount left deleted bytes charged at {usage}");
        assert!(matches!(quota_reservation(&job, 0, 59).await, Err(StorageError::QuotaExceeded { .. })));
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_early_walk_does_not_inflate_a_concurrently_updated_ledger() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let opts = ObjectOptions::default();
        put_test_object(&job, "large", 60, &opts).await.expect("first PUT");
        wait_for_v1_settlement(&job).await;
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        put_test_object(&job, "small", 5, &opts).await.expect("early crossing");
        pause.reached().await;
        // This PUT is visible both to the walk and in growth since its seed.
        put_test_object(&job, "during", 10, &opts).await.expect("concurrent PUT");
        pause.0.release.notify_one();
        drain_reconciliation_scheduler(&job).await;
        drop(pause);
        let ledger = read_test_ledger_synchronized(&job).await;
        assert!(ledger.scan_seed.is_none());
        assert_eq!(ledger.accounted_usage, 85, "early walk charged a concurrent PUT twice");
        put_test_object(&job, "fits", 10, &opts).await.expect("still within the cap");
        assert!(matches!(
            put_test_object(&job, "over", 6, &opts).await,
            Err(StorageError::QuotaExceeded { .. })
        ));
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_recount_charges_a_visible_unsettled_overwrite_once() {
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (_directories, job) = reconciliation_fixture_with_usage(6200, 0, 0).await;
        job.run().await.expect("bootstrap");
        let versioned = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let suspended = ObjectOptions {
            version_suspended: true,
            ..Default::default()
        };
        put_test_object(&job, "key", 4096, &versioned).await.expect("UUID version");
        put_test_object(&job, "key", 1024, &suspended).await.expect("null version");
        wait_for_v1_settlement(&job).await;

        // The 90% scan sees the replacement before the writer can settle
        // its reservation. Release the writer while the scanner owns the ledger.
        let scan = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        let put = PutObjectCommitBarrier::install(&job.bucket, "key", PutObjectCommitPause::AfterRenameHandoff);
        let overwrite = tokio::spawn({
            let job = job.clone();
            async move { put_test_object(&job, "key", 2048, &suspended).await }
        });
        put.wait_until_paused().await;
        scan.reached().await;
        let loaded = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::LedgerLoaded);
        drop(scan);
        loaded.reached().await;
        put.release();
        drop(loaded);
        overwrite.await.expect("join").expect("replace null version");
        wait_for_v1_settlement(&job).await;
        drain_reconciliation_scheduler(&job).await;

        let charged = read_test_ledger_synchronized(&job).await.accounted_usage;
        assert_eq!(charged, 6144, "the walk counted the replacement growth twice");
        let opts = ObjectOptions::default();
        put_test_object(&job, "fits", 56, &opts).await.expect("remaining capacity");
        assert!(matches!(
            put_test_object(&job, "over", 1, &opts).await,
            Err(StorageError::QuotaExceeded {
                current: 6200,
                limit: 6200
            })
        ));
    }

    async fn undercounted_v1_ledger() -> (Vec<tempfile::TempDir>, ReconcileJob) {
        let (directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        expire_reconciliation_backoff(&job).await;
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_seed", get_lock_acquire_timeout())
            .await
            .expect("ledger lock");
        let mut ledger = read_test_ledger(&job).await;
        assert_eq!(ledger.accounted_usage, 10);
        // A stale ledger missed five bytes that the scan will observe.
        ledger.accounted_usage = 5;
        save_ledger_locked(Arc::clone(&job.store), &object, &mut ledger, &guard)
            .await
            .expect("persist stale ledger");
        drop(guard);
        (directories, job)
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_recount_charges_a_put_that_publishes_after_the_walk() {
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (_directories, job) = undercounted_v1_ledger().await;
        let scan = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        let put = PutObjectCommitBarrier::install(&job.bucket, "new", PutObjectCommitPause::BeforeQuotaRename);
        let writer = tokio::spawn({
            let job = job.clone();
            async move { put_test_object(&job, "new", 85, &ObjectOptions::default()).await }
        });
        put.wait_until_paused().await;
        scan.reached().await;
        let loaded = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::LedgerLoaded);
        drop(scan);
        loaded.reached().await;
        put.release();
        drop(loaded);
        writer.await.expect("join").expect("publish new object");
        wait_for_v1_settlement(&job).await;
        drain_reconciliation_scheduler(&job).await;

        let ledger = read_test_ledger_synchronized(&job).await;
        assert_eq!(ledger.accounted_usage, 95, "the first walk could not see the new object");
        assert!(matches!(
            quota_reservation(&job, 0, 10).await,
            Err(StorageError::QuotaExceeded { current: 95, limit: 100 })
        ));
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_recount_keeps_live_usage_when_a_reservation_aborts() {
        let (_directories, job) = undercounted_v1_ledger().await;
        let scan = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        let pending = quota_reservation(&job, 0, 85).await.expect("cross 90%");
        scan.reached().await;
        scan.0.release.notify_one();
        drain_reconciliation_scheduler(&job).await;
        drop(scan);
        pending.abort().await;

        let ledger = read_test_ledger_synchronized(&job).await;
        assert!(ledger.reservations.is_empty());
        assert_eq!(ledger.accounted_usage, 10, "aborting the reservation must not erase observed usage");
        assert!(matches!(
            quota_reservation(&job, 0, 95).await,
            Err(StorageError::QuotaExceeded { current: 10, limit: 100 })
        ));
        quota_reservation(&job, 0, 90)
            .await
            .expect("the remaining bytes fit")
            .abort()
            .await;
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_ninety_percent_walk_does_not_inflate_a_concurrently_updated_ledger() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let opts = ObjectOptions::default();
        put_test_object(&job, "first", 70, &opts).await.expect("first PUT");
        wait_for_v1_settlement(&job).await;
        expire_reconciliation_backoff(&job).await;

        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        put_test_object(&job, "crossing", 12, &opts).await.expect("90% crossing PUT");
        pause.reached().await;
        assert!(
            read_test_ledger_synchronized(&job).await.scan_seed.is_some(),
            "90% crossing recount must seed an overlapping walk"
        );
        // Admitted after the seed and visible to the walk with no deletes.
        put_test_object(&job, "during", 5, &opts).await.expect("concurrent PUT");
        pause.0.release.notify_one();
        drain_reconciliation_scheduler(&job).await;
        drop(pause);

        let ledger = read_test_ledger_synchronized(&job).await;
        assert!(ledger.scan_seed.is_none());
        assert_eq!(
            ledger.accounted_usage, 97,
            "90% crossing walk must not double-count concurrent growth above live usage"
        );
        let control_bytes = read_config_no_lock(Arc::clone(&job.store), &job.control_object())
            .await
            .expect("control");
        let control: ReconcileControl = serde_json::from_slice(&control_bytes).expect("decode control");
        assert!(!control.early_v1_walk);
        assert_eq!(control.published_v1_usage, Some(97));

        put_test_object(&job, "fits", 3, &opts)
            .await
            .expect("remaining headroom up to the cap must still be admitted");
        assert!(matches!(
            put_test_object(&job, "over", 1, &opts).await,
            Err(StorageError::QuotaExceeded {
                current: 100,
                limit: 100
            })
        ));
        drain_reconciliation_scheduler(&job).await;
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_bootstrap_deferral_on_old_revision_orphan_does_not_block_recovery() {
        use super::super::{BucketQuota, checker::BucketQuotaSnapshot};

        let (_directories, mut job) = reconciliation_fixture(100).await;
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_seed", get_lock_acquire_timeout())
            .await
            .expect("ledger lock");
        let mut stale = QuotaLedger::new(job.bucket_incarnation, job.quota_revision, 10);
        stale
            .reserve(
                Uuid::new_v4(),
                PersistedReservation {
                    object: "abandoned".to_owned(),
                    old_size: 0,
                    new_size: 1,
                    created_at: now_unix() - 60,
                    pool_index: Some(0),
                    set_index: Some(0),
                    commit_started: false,
                },
            )
            .expect("precharge the old revision orphan");
        save_ledger_locked(Arc::clone(&job.store), &object, &mut stale, &guard)
            .await
            .expect("persist the old revision ledger");
        drop(guard);

        let old = BucketQuotaSnapshot::read(Arc::clone(&job.store), &job.bucket, false)
            .await
            .expect("quota before update");
        job.quota_revision = old
            .replace_if_current(&job.store, &job.bucket, &BucketQuota::new(Some(12)))
            .await
            .expect("update v1 quota while old revision still has an orphan");
        drain_reconciliation_scheduler(&job).await;

        let control_bytes = read_config_no_lock(Arc::clone(&job.store), &job.control_object())
            .await
            .expect("control written by deferred bootstrap");
        let control: ReconcileControl = serde_json::from_slice(&control_bytes).expect("decode control");
        assert_eq!(control.quota_revision_unix_nanos, job.quota_revision.unix_timestamp_nanos());
        assert_eq!(control.next_attempt_at, 0, "deferred bootstrap must not persist a 30s cooldown");
        assert_eq!(control.published_v1_usage, None);

        // Without expiring backoff, an admission reaps the old-revision orphan
        // and immediately triggers the new revision's bootstrap scan.
        assert!(matches!(quota_reservation(&job, 0, 1).await, Err(StorageError::SlowDown)));
        drain_reconciliation_scheduler(&job).await;

        let ledger = read_test_ledger(&job).await;
        assert!(ledger.matches(job.bucket_incarnation, job.quota_revision));
        assert!(ledger.reservations.is_empty());
        assert_eq!(ledger.accounted_usage, 10);

        let reservation = quota_reservation(&job, 0, 2)
            .await
            .expect("immediate admission after reaping old-revision orphan");
        assert!(matches!(
            quota_reservation(&job, 0, 1).await,
            Err(StorageError::QuotaExceeded { current: 12, limit: 12 })
        ));
        reservation.abort().await;
        drain_reconciliation_scheduler(&job).await;

        // Also verify initialize_quota_ledger_for_test waits for an in-flight
        // background bootstrap instead of losing the 50ms owner lock race.
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        let current = BucketQuotaSnapshot::read(Arc::clone(&job.store), &job.bucket, false)
            .await
            .expect("quota before second update");
        job.quota_revision = current
            .replace_if_current(&job.store, &job.bucket, &BucketQuota::new(Some(15)))
            .await
            .expect("second quota update triggers background bootstrap");
        pause.reached().await;

        let init = tokio::spawn({
            let store = Arc::clone(&job.store);
            let bucket = job.bucket.clone();
            async move { initialize_quota_ledger_for_test(store, &bucket).await }
        });
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert!(
            !init.is_finished(),
            "initialize_quota_ledger_for_test must wait for active bootstrap instead of failing early"
        );
        pause.0.release.notify_one();
        init.await
            .expect("init task join")
            .expect("initialize_quota_ledger_for_test succeeds after active bootstrap");
        drop(pause);

        let refreshed = read_test_ledger(&job).await;
        assert!(refreshed.matches(job.bucket_incarnation, job.quota_revision));
        assert_eq!(refreshed.accounted_usage, 10);
    }

    #[tokio::test]
    #[serial]
    async fn v1_quota_early_walk_does_not_spend_the_ninety_percent_retry() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let opts = ObjectOptions::default();
        put_test_object(&job, "large", 60, &opts).await.expect("first PUT");
        wait_for_v1_settlement(&job).await;
        put_test_object(&job, "small", 5, &opts).await.expect("early crossing");
        drain_reconciliation_scheduler(&job).await;
        wait_for_v1_settlement(&job).await;
        let charged = read_test_ledger_synchronized(&job).await.accounted_usage;
        assert!((75..=80).contains(&charged));
        let control = || async {
            let bytes = read_config_no_lock(Arc::clone(&job.store), &job.control_object())
                .await
                .expect("control");
            serde_json::from_slice::<ReconcileControl>(&bytes).expect("decode control")
        };
        assert!(control().await.early_v1_walk);
        delete_test_object(&job, "large").await;
        delete_test_object(&job, "small").await;

        // Without expiring the cooldown, cross 90% after deleting the data
        // that the earlier walk correctly counted at the time.
        put_test_object(&job, "crossing", (90 - charged) as usize, &opts)
            .await
            .expect("high-water crossing");
        drain_reconciliation_scheduler(&job).await;
        let usage = read_test_ledger_synchronized(&job).await.accounted_usage;
        assert!((20..=40).contains(&usage), "early walk blocked the high-water retry at {usage}");
        assert!(!control().await.early_v1_walk);
        put_test_object(&job, "next", 11, &opts)
            .await
            .expect("deleted usage reclaimed");
    }

    #[tokio::test]
    #[serial]
    async fn quota_admission_crossing_ninety_percent_reclaims_deleted_usage() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let plain = ObjectOptions::default();
        put_test_object(&job, "a", 50, &plain).await.expect("a");
        delete_test_object(&job, "a").await;
        drain_reconciliation_scheduler(&job).await;
        expire_reconciliation_backoff(&job).await;
        // 60 -> 90 crosses the high-water mark without any refused write.
        put_test_object(&job, "b", 30, &plain).await.expect("b");
        drain_reconciliation_scheduler(&job).await;
        // The published PUT can still be settling its reservation under the ledger lock.
        let accounted = read_test_ledger_synchronized(&job).await.accounted_usage;
        // 40 bytes are live; the triggering PUT may also count as growth since the seed.
        assert!((40..=70).contains(&accounted), "stale balance 90 was not reclaimed: {accounted}");
        put_test_object(&job, "c", 25, &plain)
            .await
            .expect("deleted usage was reclaimed before any denial");
    }

    #[tokio::test]
    #[serial]
    async fn quota_admission_already_above_ninety_percent_does_not_recount() {
        let (_directories, job) = reconciliation_fixture(100).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_seed", get_lock_acquire_timeout())
            .await
            .expect("ledger lock");
        let mut ledger = read_test_ledger(&job).await;
        // 10 bytes are live; a recount would publish about 11.
        ledger.accounted_usage = 91;
        ledger.reconcile_required = false;
        save_ledger_locked(Arc::clone(&job.store), &object, &mut ledger, &guard)
            .await
            .expect("persist a stale balance above the high-water mark");
        drop(guard);
        drain_reconciliation_scheduler(&job).await;
        expire_reconciliation_backoff(&job).await;
        put_test_object(&job, "b", 1, &ObjectOptions::default())
            .await
            .expect("91 -> 92 fits");
        drain_reconciliation_scheduler(&job).await;
        assert_eq!(
            read_test_ledger_synchronized(&job).await.accounted_usage,
            92,
            "an admission that starts above 90% does not schedule a recount"
        );
    }

    #[tokio::test]
    #[serial]
    async fn quota_admission_past_the_u64_range_is_refused_not_corrupt() {
        let (_directories, job) = reconciliation_fixture(u64::MAX - 1).await;
        job.run().await.expect("bootstrap");
        let object = ledger_object(&job.bucket);
        let guard = lock_v1_ledger(&job.store, &object, "quota_ledger_test_seed", get_lock_acquire_timeout())
            .await
            .expect("ledger lock");
        let mut ledger = read_test_ledger(&job).await;
        ledger.accounted_usage = u64::MAX - 6;
        save_ledger_locked(Arc::clone(&job.store), &object, &mut ledger, &guard)
            .await
            .expect("persist a stale balance near the limit");
        drop(guard);
        assert!(matches!(quota_reservation(&job, 0, 10).await, Err(StorageError::QuotaExceeded { .. })));
    }

    #[tokio::test]
    #[serial]
    async fn quota_reconciliation_failure_is_throttled_and_deletions_eventually_reclaim_usage() {
        use std::sync::atomic::Ordering;
        let (_directories, job) = reconciliation_fixture(10).await;
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        pause.0.fail_scan.store(true, Ordering::SeqCst);
        pause.0.release.notify_one();
        assert!(job.run().await.is_err());
        assert!(matches!(
            load_ledger_locked(Arc::clone(&job.store), &ledger_object(&job.bucket)).await,
            Err(StorageError::ConfigNotFound)
        ));
        job.run().await.expect("failure cooldown");
        assert_eq!(pause.0.scans.load(Ordering::SeqCst), 1);
        pause.0.fail_scan.store(false, Ordering::SeqCst);
        expire_reconciliation_backoff(&job).await;
        job.run().await.expect("recover after failure");
        assert_eq!(read_test_ledger(&job).await.accounted_usage, 10);
        job.store
            .delete_object(&job.bucket, "seed", ObjectOptions::default())
            .await
            .expect("delete stored usage");
        assert!(
            matches!(quota_reservation(&job, 0, 1).await, Err(StorageError::QuotaExceeded { .. })),
            "stale usage remains conservative during cooldown"
        );
        expire_reconciliation_backoff(&job).await;
        job.run().await.expect("refresh deleted usage");
        assert_eq!(read_test_ledger(&job).await.accounted_usage, 0);
        quota_reservation(&job, 0, 1)
            .await
            .expect("delete must not leave bucket permanently full")
            .abort()
            .await;
    }

    #[tokio::test]
    #[serial]
    async fn quota_reconciliation_survives_waiter_cancellation_and_rechecks_configuration() {
        let (_directories, job) = reconciliation_fixture(100).await;
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforePublish);
        let caller = tokio::spawn({
            let job = job.clone();
            async move {
                job.schedule();
                std::future::pending::<()>().await
            }
        });
        pause.reached().await;
        caller.abort();
        assert!(caller.await.expect_err("cancel caller").is_cancelled());
        job.store
            .update_bucket_metadata_config(
                &job.bucket,
                "quota.json",
                serde_json::to_vec(&super::super::BucketQuota::new(Some(200))).expect("updated quota"),
            )
            .await
            .expect("quota changes while scanning");
        pause.0.release.notify_one();
        wait_for_reconcile_owner(&job).await;
        assert!(
            matches!(
                load_ledger_locked(Arc::clone(&job.store), &ledger_object(&job.bucket)).await,
                Err(StorageError::ConfigNotFound)
            ),
            "old config cannot publish bootstrap usage"
        );
        drop(pause);
        let (_, incarnation, revision) = job
            .store
            .bucket_quota_and_incarnation_from_disk(&job.bucket)
            .await
            .expect("current configuration");
        let current = ReconcileJob::new(Arc::clone(&job.store), job.bucket.clone(), incarnation, revision);
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforeScan);
        let caller = tokio::spawn({
            let job = current.clone();
            async move {
                job.schedule();
                std::future::pending::<()>().await
            }
        });
        pause.reached().await;
        caller.abort();
        assert!(caller.await.expect_err("cancel new caller").is_cancelled());
        pause.0.release.notify_one();
        wait_for_reconcile_owner(&current).await;
        assert!(
            read_test_ledger(&current).await.matches(incarnation, revision),
            "owned scan publishes after its waiter is canceled"
        );
    }

    #[tokio::test]
    #[serial]
    async fn quota_reconciliation_cannot_publish_into_recreated_bucket() {
        use crate::storage_api_contracts::bucket::DeleteBucketOptions;
        let (_directories, job) = reconciliation_fixture(100).await;
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforePublish);
        let worker = tokio::spawn({
            let job = job.clone();
            async move { job.run().await }
        });
        pause.reached().await;
        let owner = job
            .store
            .new_ns_lock(RUSTFS_META_BUCKET, &job.owner_object())
            .await
            .expect("scan owner lock");
        assert!(
            matches!(
                owner.get_write_lock_quiet(Duration::from_millis(50)).await,
                Err(rustfs_lock::LockError::Timeout { .. } | rustfs_lock::LockError::AlreadyLocked { .. })
            ),
            "the paused worker must retain exclusive scan ownership"
        );
        let control = job.control_object();
        {
            let lock = job
                .store
                .new_ns_lock(RUSTFS_META_BUCKET, &control)
                .await
                .expect("control lock");
            let _writer = lock
                .get_write_lock_quiet(Duration::from_secs(1))
                .await
                .expect("the scan must not hold the control key");
            let bytes = read_ledger_record(Arc::clone(&job.store), &control)
                .await
                .expect("initial throttle");
            let throttle: ReconcileControl = serde_json::from_slice(&bytes).expect("valid throttle");
            assert_eq!(throttle.bucket_incarnation, job.bucket_incarnation);
        }
        let assert_old_control_absent = async || {
            for pool in &job.store.pools {
                assert!(
                    pool.get_disks_by_key(&control)
                        .load_file_info_versions_exact(RUSTFS_META_BUCKET, &control)
                        .await
                        .expect("check the retired throttle on every drive")
                        .is_none(),
                    "retired throttle must remain absent"
                );
            }
        };
        job.store
            .delete_object(&job.bucket, "seed", ObjectOptions::default())
            .await
            .expect("empty old bucket");
        job.store
            .delete_bucket(&job.bucket, &DeleteBucketOptions::default())
            .await
            .expect("retire bucket while scan is paused");
        assert_old_control_absent().await;
        job.store
            .make_bucket(&job.bucket, &MakeBucketOptions::default())
            .await
            .expect("replacement bucket");
        job.store
            .update_bucket_metadata_config(
                &job.bucket,
                "quota.json",
                serde_json::to_vec(&super::super::BucketQuota::new(Some(100))).expect("new quota"),
            )
            .await
            .expect("replacement quota");
        pause.0.release.notify_one();
        assert!(worker.await.expect("old worker join").is_err(), "old incarnation must not publish");
        assert!(
            matches!(job.run().await, Err(StorageError::PreconditionFailed)),
            "a queued job cannot recreate a retired control"
        );
        assert_old_control_absent().await;
        assert!(matches!(
            load_ledger_locked(Arc::clone(&job.store), &ledger_object(&job.bucket)).await,
            Err(StorageError::ConfigNotFound)
        ));
        drop(pause);
        initialize_quota_ledger_for_test(Arc::clone(&job.store), &job.bucket)
            .await
            .expect("replacement can bootstrap independently");
        let replacement = read_test_ledger(&job).await;
        assert_ne!(replacement.bucket_incarnation, job.bucket_incarnation);
        assert_eq!(replacement.accounted_usage, 0);
    }

    fn ledger(accounted_usage: u64) -> QuotaLedger {
        QuotaLedger::new(Uuid::new_v4(), OffsetDateTime::now_utc(), accounted_usage)
    }

    #[test]
    fn ledger_rejects_reserved_growth_overflow() {
        let mut ledger = ledger(u64::MAX);
        let result = ledger.reserve(
            Uuid::new_v4(),
            PersistedReservation {
                object: "object".to_string(),
                old_size: 0,
                new_size: 1,
                created_at: 0,
                pool_index: Some(0),
                set_index: Some(0),
                commit_started: false,
            },
        );

        assert!(matches!(result, Err(StorageError::PartMissingOrCorrupt)));
    }

    #[test]
    fn legacy_reservation_without_topology_uses_conservative_fallback() {
        let reservation: PersistedReservation =
            serde_json::from_str(r#"{"object":"object","old_size":0,"new_size":1,"created_at":0,"commit_started":true}"#)
                .expect("legacy reservation should deserialize");

        assert_eq!(reservation.target(), None);
    }

    #[test]
    fn ledger_rejects_persisted_reservations_larger_than_accounted_usage() {
        let mut ledger = ledger(0);
        ledger.reservations.insert(
            Uuid::new_v4(),
            PersistedReservation {
                object: "object".to_string(),
                old_size: 0,
                new_size: 1,
                created_at: 0,
                pool_index: Some(0),
                set_index: Some(0),
                commit_started: false,
            },
        );

        assert!(matches!(ledger.admitted_usage(), Err(StorageError::PartMissingOrCorrupt)));
    }

    #[tokio::test]
    #[serial]
    async fn retired_bucket_cleanup_removes_stale_v1_reservation_before_new_admission() {
        let (_directories, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        let bucket = format!("quota-orphan-recovery-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create old bucket generation");
        let old_incarnation = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("old bucket incarnation");
        let new_incarnation = Uuid::new_v4();
        let ledger_path = ledger_object(&bucket);
        let mut stale = QuotaLedger::new(old_incarnation, OffsetDateTime::now_utc(), 0);
        stale
            .reserve(
                Uuid::new_v4(),
                PersistedReservation {
                    object: "crashed-put".to_string(),
                    old_size: 0,
                    new_size: 100,
                    created_at: now_unix(),
                    pool_index: Some(0),
                    set_index: Some(0),
                    commit_started: false,
                },
            )
            .expect("crash-left reservation is structurally valid");
        crate::config::com::save_config(Arc::clone(&store), &ledger_path, serde_json::to_vec(&stale).expect("encode ledger"))
            .await
            .expect("persist crash-left reservation fixture");
        // A throttled reconciliation of the old generation left its control object behind.
        let stale_control =
            ReconcileJob::new(Arc::clone(&store), bucket.clone(), old_incarnation, OffsetDateTime::now_utc()).control_object();
        let control = ReconcileControl {
            bucket_incarnation: old_incarnation,
            quota_revision_unix_nanos: 0,
            next_attempt_at: i64::MAX,
            published_v1_usage: None,
            early_v1_walk: false,
        };
        crate::config::com::save_config(
            Arc::clone(&store),
            &stale_control,
            serde_json::to_vec(&control).expect("encode control"),
        )
        .await
        .expect("persist stale reconciliation control");

        assert!(matches!(
            current_v1_ledger(
                load_v1_ledger_if_present(&store, &ledger_path)
                    .await
                    .expect("load ledger")
                    .as_mut(),
                new_incarnation,
                OffsetDateTime::now_utc(),
            ),
            Err(StorageError::PartMissingOrCorrupt)
        ));
        assert!(matches!(
            cleanup_retired_bucket_ledger(Arc::clone(&store), &bucket, Uuid::new_v4()).await,
            Err(StorageError::PreconditionFailed)
        ));
        crate::bucket::retirement::commit_retirement(Arc::clone(&store), &bucket, old_incarnation, &ObjectOptions::default())
            .await
            .expect("publish predecessor generation retirement proof");
        cleanup_retired_bucket_ledger(Arc::clone(&store), &bucket, new_incarnation)
            .await
            .expect("a proven retired predecessor ledger cannot block the replacement generation");
        assert!(matches!(
            load_ledger_locked(Arc::clone(&store), &ledger_path).await,
            Err(StorageError::ConfigNotFound)
        ));
        assert!(
            matches!(
                read_config_no_lock(Arc::clone(&store), &stale_control).await,
                Err(StorageError::ConfigNotFound)
            ),
            "the retired generation's reconciliation control object goes with its ledger"
        );
        // A control object written back after the ledger was already gone (a scan
        // that was mid-flight during retirement) is removed by the next cleanup.
        crate::config::com::save_config(
            Arc::clone(&store),
            &stale_control,
            serde_json::to_vec(&control).expect("encode control"),
        )
        .await
        .expect("persist late reconciliation control");
        cleanup_retired_bucket_ledger(Arc::clone(&store), &bucket, old_incarnation)
            .await
            .expect("cleanup without a ledger still removes the generation's control object");
        assert!(matches!(
            read_config_no_lock(Arc::clone(&store), &stale_control).await,
            Err(StorageError::ConfigNotFound)
        ));
        let mut replacement = load_v1_ledger_if_present(&store, &ledger_path).await.expect("load ledger");
        let replacement = current_v1_ledger(replacement.as_mut(), new_incarnation, OffsetDateTime::now_utc())
            .expect("new quota admission must not inherit a fresh stale reservation");
        assert!(replacement.is_none(), "replacement must await authoritative bootstrap before admission");
    }

    #[test]
    fn ledger_accounts_overwrite_delta_and_reserved_growth() {
        let mut ledger = ledger(10);
        let operation_id = Uuid::new_v4();
        let overwrite = PersistedReservation {
            object: "object".to_string(),
            old_size: 8,
            new_size: 5,
            created_at: 0,
            pool_index: Some(0),
            set_index: Some(0),
            commit_started: false,
        };
        ledger
            .reserve(operation_id, overwrite.clone())
            .expect("shrinking overwrite should reserve");
        ledger
            .reserve(
                Uuid::new_v4(),
                PersistedReservation {
                    object: "new-object".to_string(),
                    old_size: 0,
                    new_size: 7,
                    created_at: 0,
                    pool_index: Some(0),
                    set_index: Some(0),
                    commit_started: false,
                },
            )
            .expect("new object should reserve positive growth");

        assert_eq!(
            ledger
                .admitted_usage()
                .expect("ledger usage should count positive growth only"),
            17
        );
        ledger
            .commit(operation_id, &overwrite)
            .expect("overwrite should settle exactly");
        assert_eq!(ledger.accounted_usage, 17);
        assert!(ledger.reconcile_required);
        assert_eq!(ledger.admitted_usage().expect("remaining reservation should stay counted"), 17);
    }

    #[test]
    fn commit_started_reservation_stays_precharged_until_reconciled() {
        let mut ledger = ledger(10);
        let operation_id = Uuid::new_v4();
        ledger
            .reserve(
                operation_id,
                PersistedReservation {
                    object: "object".to_string(),
                    old_size: 0,
                    new_size: 7,
                    created_at: 0,
                    pool_index: Some(0),
                    set_index: Some(0),
                    commit_started: false,
                },
            )
            .expect("new object should reserve positive growth");
        assert_eq!(ledger.accounted_usage, 17);

        let expected = ledger
            .reservations
            .get(&operation_id)
            .expect("reservation should exist")
            .clone();
        ledger
            .mark_commit_started(operation_id, &expected)
            .expect("commit marker should persist");

        assert_eq!(ledger.accounted_usage, 17);
    }

    #[test]
    fn commit_started_orphans_make_progress_across_bounded_batches() {
        let mut ledger = ledger(65);
        let operation_ids = (0..65).map(|_| Uuid::new_v4()).collect::<Vec<_>>();
        for operation_id in &operation_ids {
            ledger.reservations.insert(
                *operation_id,
                PersistedReservation {
                    object: format!("object-{operation_id}"),
                    old_size: 0,
                    new_size: 1,
                    created_at: 0,
                    pool_index: Some(0),
                    set_index: Some(0),
                    commit_started: true,
                },
            );
        }

        assert!(remove_orphan_reservations(&mut ledger, &operation_ids[..64]).expect("first orphan batch should apply"));
        assert_eq!(ledger.reservations.len(), 1);
        assert!(ledger.reconcile_required);
        assert!(remove_orphan_reservations(&mut ledger, &operation_ids[64..]).expect("final orphan batch should apply"));
        assert!(ledger.reservations.is_empty());
    }

    #[test]
    fn orphan_probe_cursor_rotates_across_the_bounded_window() {
        let mut ledger = ledger(129);
        let operation_ids = (1..=129).map(Uuid::from_u128).collect::<Vec<_>>();
        for operation_id in &operation_ids {
            ledger.reservations.insert(
                *operation_id,
                PersistedReservation {
                    object: format!("object-{operation_id}"),
                    old_size: 0,
                    new_size: 1,
                    created_at: 0,
                    pool_index: Some(0),
                    set_index: Some(0),
                    commit_started: false,
                },
            );
        }

        let (first, cursor) = ledger.reap_candidates(1);
        assert_eq!(first.len(), MAX_ORPHAN_PROBES_PER_WRITE);
        assert_eq!(first.first(), operation_ids.first());
        ledger.reap_cursor = cursor;

        let (second, _) = ledger.reap_candidates(1);
        assert_eq!(second.first(), operation_ids.last());
        assert_eq!(&second[1..], &first[..first.len() - 1]);

        let low = operation_ids[0];
        let high = *operation_ids.last().expect("last operation");
        ledger.reservations.retain(|id, _| *id == low || *id == high);
        assert_eq!(ledger.reap_candidates(1), (vec![high, low], Some(low)));
        ledger.reap_cursor = Some(high);
        assert_eq!(ledger.reap_candidates(1), (vec![low, high], Some(high)));
    }

    #[test]
    fn uncertain_fence_release_does_not_schedule_abort_on_drop() {
        assert!(!should_settle_on_drop(ReservationState::FenceReleaseUncertain));
        assert!(!should_settle_on_drop(ReservationState::CommitStarted));
        assert!(should_settle_on_drop(ReservationState::Pending));
        assert!(should_settle_on_drop(ReservationState::Committed));
    }

    #[tokio::test]
    #[serial]
    async fn sharded_recount_does_not_refund_a_write_settled_after_the_walk() {
        let (_directories, job) = sharded_reconciliation_fixture(100).await;
        let opts = ObjectOptions::default();
        put_test_object(&job, "key", 50, &opts).await.expect("initial write");
        delete_test_object(&job, "key").await;
        let pause = ReconcilePauseGuard::install(&job.bucket, ReconcilePauseStage::BeforePublish);
        let worker = tokio::spawn({
            let job = job.clone();
            async move { job.run().await }
        });
        pause.reached().await;
        put_test_object(&job, "key", 40, &opts)
            .await
            .expect("the walk holds no writer locks");
        drop(pause);
        worker.await.expect("recount joined").expect("recount");
        // No reservation is pending now, but the new 40 bytes were absent from the walk.
        assert!(matches!(
            put_test_object(&job, "overflow", 51, &opts).await,
            Err(StorageError::QuotaExceeded {
                current: 100,
                limit: 100
            })
        ));
        expire_reconciliation_backoff(&job).await;
        job.run().await.expect("fresh recount");
        put_test_object(&job, "exact", 50, &opts)
            .await
            .expect("fill the remaining bytes");
    }

    #[tokio::test]
    #[serial]
    async fn sharded_recount_reclaims_lazy_bootstrap_usage_but_keeps_pending_growth() {
        let (_directories, job) = sharded_reconciliation_fixture(100).await;
        let key = (0..100)
            .map(|index| format!("new-{index}"))
            .find(|key| shard_index(key) != shard_index("seed"))
            .expect("another shard");
        let opts = ObjectOptions::default();
        put_test_object(&job, &key, 80, &opts).await.expect("bootstrap");
        delete_test_object(&job, "seed").await;
        delete_test_object(&job, &key).await;
        let pending = begin(&job.store.ctx, &job.bucket, &key, &opts, 0, 0)
            .await
            .expect("begin")
            .reserve(0, 10)
            .await
            .expect("pending growth");
        job.run().await.expect("shard recount");
        let quota = super::super::BucketQuota::new_sharded(100);
        assert_eq!(
            read_durable_accounted_usage(Arc::clone(&job.store), &job.bucket, job.bucket_incarnation, job.quota_revision, &quota)
                .await,
            Some(90),
            "only the untouched bootstrap shard can be reclaimed"
        );
        pending.abort().await;
        expire_reconciliation_backoff(&job).await;
        job.run().await.expect("rescan after abort");
        put_test_object(&job, &key, 100, &opts).await.expect("fully reclaimed");
    }

    async fn sharded_reconciliation_fixture(limit: u64) -> (Vec<tempfile::TempDir>, ReconcileJob) {
        let (directories, mut job) = reconciliation_fixture(limit).await;
        enable_sharded_quota(&mut job, limit).await;
        (directories, job)
    }

    async fn enable_sharded_quota(job: &mut ReconcileJob, limit: u64) {
        let quota = super::super::BucketQuota::new_sharded(limit);
        job.store
            .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&quota).expect("serialize v2 quota"))
            .await
            .expect("enable v2 quota");
        (_, job.bucket_incarnation, job.quota_revision) = job
            .store
            .bucket_quota_and_incarnation_from_disk(&job.bucket)
            .await
            .expect("quota revision");
        job.sharded = Some(ShardedRecount {
            limit,
            metadata_guard: std::sync::Weak::new(),
            refunded: tokio::sync::watch::channel(()).0,
        });
    }

    #[tokio::test]
    #[serial]
    async fn startup_repairs_readable_stale_quota_replicas_v1() {
        assert_quota_replica_repair(false).await;
    }

    #[tokio::test]
    #[serial]
    async fn startup_repairs_readable_stale_quota_replicas_v2() {
        assert_quota_replica_repair(true).await;
    }

    async fn assert_quota_replica_repair(sharded: bool) {
        use crate::disk::STORAGE_FORMAT_FILE;
        use tokio_util::sync::CancellationToken;

        let (dirs, job) = if sharded {
            sharded_reconciliation_fixture(128).await
        } else {
            reconciliation_fixture(128).await
        };
        if !sharded {
            job.run().await.expect("bootstrap v1");
        }
        let opts = ObjectOptions::default();
        put_test_object(&job, "seed", 11, &opts).await.expect("first growth");
        // V1 can publish before its tracked settlement writes the final ledger.
        assert!(job.store.ctx.wait_for_detached_mutations(Duration::from_secs(10)).await);
        drain_reconciliation_scheduler(&job).await;
        if !sharded {
            let settled = read_test_ledger_synchronized(&job).await;
            assert_eq!(settled.accounted_usage, 11);
            assert!(settled.reservations.is_empty());
        }
        let base = ledger_object(&job.bucket);
        let records = if sharded {
            vec![
                allocator_object(&base, job.bucket_incarnation, job.quota_revision),
                shard_object(&base, shard_index("seed"), job.bucket_incarnation, job.quota_revision),
            ]
        } else {
            vec![base]
        };
        let disk = job.store.pools[0].disk_set[0].disks.read().await[0].clone().expect("disk");
        let version = async |object: &str| {
            disk.read_version("", RUSTFS_META_BUCKET, object, "", &Default::default())
                .await
                .expect("readable replica")
                .mod_time
                .expect("record version")
        };
        let mut stale = Vec::new();
        for object in &records {
            let path = dirs[0].path().join(RUSTFS_META_BUCKET).join(object).join(STORAGE_FORMAT_FILE);
            let bytes = tokio::fs::read(&path).await.expect("initial metadata");
            stale.push((path, bytes, version(object).await));
        }
        put_test_object(&job, "seed", 128, &opts).await.expect("fill quota");
        assert!(job.store.ctx.wait_for_detached_mutations(Duration::from_secs(10)).await);
        drain_reconciliation_scheduler(&job).await;
        if !sharded {
            let settled = read_test_ledger_synchronized(&job).await;
            assert_eq!(settled.accounted_usage, 128);
            assert!(settled.reservations.is_empty());
        }
        let mut current = Vec::new();
        for (object, (path, bytes, old)) in records.iter().zip(&stale) {
            let latest = version(object).await;
            assert!(latest > *old, "record did not advance: {object}");
            current.push(latest);
            tokio::fs::write(path, bytes).await.expect("restore stale replica");
        }

        let cancelled = CancellationToken::new();
        cancelled.cancel();
        job.store.repair_quota_replicas_on_startup(&cancelled, None).await;
        for (object, (_, _, old)) in records.iter().zip(&stale) {
            assert_eq!(version(object).await, *old, "cancelled repair touched a replica");
        }
        job.store
            .repair_quota_replicas_on_startup(&CancellationToken::new(), None)
            .await;
        for (object, expected) in records.iter().zip(current) {
            assert_eq!(version(object).await, expected, "stale replica after rejoin: {object}");
        }
        assert!(matches!(
            put_test_object(&job, "extra", 1, &opts).await,
            Err(StorageError::QuotaExceeded {
                current: 128,
                limit: 128
            })
        ));
        drain_reconciliation_scheduler(&job).await;
    }

    #[tokio::test]
    #[serial]
    async fn sharded_bootstrap_growth_is_not_reissued_after_requester_loss() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        let opts = ObjectOptions::default();
        put_test_object(&job, "seed", 100, &opts).await.expect("fill quota");
        let index = shard_index("seed");
        let object = shard_object(&ledger_object(&job.bucket), index, job.bucket_incarnation, job.quota_revision);
        assert_eq!(
            load_shard_locked(Arc::clone(&job.store), &object)
                .await
                .expect("materialized")
                .accounted_usage,
            100
        );
        crate::config::com::delete_config(Arc::clone(&job.store), &object)
            .await
            .expect("simulate losing the funded shard");
        let key = (0..1000)
            .map(|i| format!("other-{i}"))
            .find(|key| shard_index(key) == index)
            .expect("same shard");
        let result = put_test_object(&job, &key, 1, &opts).await;
        let actual = exact_shard_usage(&job.store, &job.bucket, index).await.expect("usage");
        assert_eq!(actual, 100, "unexpected write after losing a shard: {result:?}");
        assert!(matches!(result, Err(StorageError::PartMissingOrCorrupt)));
        let quota = super::super::BucketQuota::new_sharded(100);
        assert_eq!(
            read_durable_accounted_usage(Arc::clone(&job.store), &job.bucket, job.bucket_incarnation, job.quota_revision, &quota)
                .await,
            None,
            "a missing requester cannot establish durable usage"
        );
        assert!(matches!(job.run().await, Err(StorageError::PartMissingOrCorrupt)));
        assert!(matches!(
            load_shard_locked(Arc::clone(&job.store), &object).await,
            Err(StorageError::ConfigNotFound)
        ));
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_reuses_bootstrap_credit_after_shrinking_an_existing_object() {
        let opts = ObjectOptions::default();
        let other = (0..100)
            .map(|i| format!("other-{i}"))
            .find(|key| shard_index(key) != shard_index("seed"))
            .expect("a different shard");
        for (capacity, filled, retained) in [(10, 10, 5), (12, 10, 9), (100, 100, 75), (4096, 4096, 2048)] {
            // The fixture writes a ten-byte seed before enabling sharded quotas.
            let limit = capacity as u64;
            let (_dirs, job) = sharded_reconciliation_fixture(limit).await;
            if filled > 10 {
                put_test_object(&job, "seed", filled, &opts)
                    .await
                    .expect("grow during bootstrap");
            }
            put_test_object(&job, "seed", retained, &opts).await.expect("shrink");
            put_test_object(&job, &other, capacity - retained, &opts)
                .await
                .expect("reuse bootstrap credit on another shard");
            assert_eq!(exact_bucket_usage(&job.store, &job.bucket, None).await.expect("usage"), limit);
            assert!(matches!(
                put_test_object(&job, "extra", 1, &opts).await,
                Err(StorageError::QuotaExceeded { current, limit: cap }) if current == limit && cap == limit
            ));
            drain_reconciliation_scheduler(&job).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn sharded_bootstrap_reclaims_small_grants_after_other_shards_spend_headroom() {
        let mut shards = HashSet::from([shard_index("seed")]);
        let mut keys = (0..100)
            .map(|index| format!("bootstrap-destination-{index}"))
            .filter(|key| shards.insert(shard_index(key)));
        let filler = keys.next().expect("filler on a second shard");
        let destination = keys.next().expect("destination on a third shard");
        let opts = ObjectOptions::default();
        // In the last two cases the first overwrite grows an existing shard by
        // one quantum or just under it. The shrink releases one more byte than
        // the entire original grant, after another shard has filled the bucket.
        for (initial, filled, retained, headroom) in [
            (256, 256, 100, 32),
            (256, 256, 100, 0),
            (128, 384, 255, 0),
            (128, 383, 254, 0),
        ] {
            let (_dirs, mut job) = reconciliation_fixture_with_usage(4096, initial, 0).await;
            enable_sharded_quota(&mut job, 4096).await;
            put_test_object(&job, "seed", filled, &opts)
                .await
                .expect("bootstrap while ample headroom remains");
            put_test_object(&job, &filler, 4096 - filled - headroom, &opts)
                .await
                .expect("spend the headroom on another shard");
            let path = allocator_object(&ledger_object(&job.bucket), job.bucket_incarnation, job.quota_revision);
            let allocator = load_allocator_locked(Arc::clone(&job.store), &path)
                .await
                .expect("read allocator");
            assert_eq!(allocator.issued_bytes().expect("issued credit"), (4096 - headroom) as u64);

            put_test_object(&job, "seed", retained, &opts)
                .await
                .expect("shrink the object on the original shard");
            let free = filled - retained + headroom;
            assert!(matches!(
                put_test_object(&job, &destination, free + 1, &opts).await,
                Err(StorageError::QuotaExceeded { current, limit: 4096 }) if current == (4096 - free) as u64
            ));
            put_test_object(&job, &destination, free, &opts)
                .await
                .expect("reclaim every released bootstrap byte on a different shard");
            assert_eq!(exact_bucket_usage(&job.store, &job.bucket, None).await.expect("live usage"), 4096);
            drain_reconciliation_scheduler(&job).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn sharded_bootstrap_recovers_unspent_growth_after_interruption() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        let path = allocator_object(&ledger_object(&job.bucket), job.bucket_incarnation, job.quota_revision);
        let mut allocator = QuotaAllocatorLedger::new(job.bucket_incarnation, job.quota_revision, 100);
        allocator.generation = SHARDED_BOOTSTRAP_GENERATION;
        allocator.grants.insert(
            Uuid::new_v4(),
            AllocatorGrant {
                shard_index: shard_index("seed"),
                amount: 100,
                initial_usage: 10,
            },
        );
        crate::config::com::save_config(Arc::clone(&job.store), &path, serde_json::to_vec(&allocator).expect("encode allocator"))
            .await
            .expect("simulate interruption before the first shard write");
        put_test_object(&job, "seed", 100, &ObjectOptions::default())
            .await
            .expect("retry growth");
        assert_eq!(
            exact_shard_usage(&job.store, &job.bucket, shard_index("seed"))
                .await
                .expect("usage"),
            100
        );
    }

    #[tokio::test]
    #[serial]
    async fn sharded_bootstrap_admits_concurrent_growth_on_the_same_empty_shard() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        let target_shard = (shard_index("seed") + 1) % SHARDED_LEDGER_COUNT;
        let mut keys = (0..1000)
            .map(|index| format!("bootstrap-growth-{index}"))
            .filter(|key| shard_index(key) == target_shard);
        let first = keys.next().expect("first object on an empty shard");
        let second = keys.next().expect("second object on the same shard");
        let allocator = allocator_object(&ledger_object(&job.bucket), job.bucket_incarnation, job.quota_revision);
        assert!(matches!(
            load_allocator_locked(Arc::clone(&job.store), &allocator).await,
            Err(StorageError::ConfigNotFound)
        ));

        let opts = ObjectOptions::default();
        let (first, second) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(put_test_object(&job, &first, 40, &opts), put_test_object(&job, &second, 50, &opts))
        })
        .await
        .expect("both writes complete through bootstrap and refill");
        first.expect("admit the first write");
        second.expect("admit the second write");
        assert_eq!(exact_bucket_usage(&job.store, &job.bucket, None).await.expect("live usage"), 100);
        let extra = keys.next().expect("third object on the same shard");
        assert!(matches!(
            put_test_object(&job, &extra, 1, &opts).await,
            Err(StorageError::QuotaExceeded {
                current: 100,
                limit: 100
            })
        ));
        drain_reconciliation_scheduler(&job).await;
    }

    #[tokio::test]
    #[serial]
    async fn sharded_same_size_overwrite_keeps_the_funded_ledger_at_capacity() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        let opts = ObjectOptions::default();
        put_test_object(&job, "candidate", 90, &opts).await.expect("fill quota");
        let index = shard_index("candidate");
        let object = shard_object(&ledger_object(&job.bucket), index, job.bucket_incarnation, job.quota_revision);
        let read = || read_ledger_record(Arc::clone(&job.store), &object);
        let before = read().await.expect("initial ledger");
        let mut reservation = quota_reservation(&job, 90, 90).await.expect("replace at capacity");
        assert!(reservation.metadata_guard.is_some() && reservation.shard_operation_guard.is_some());
        assert_eq!(
            read().await.expect("after admission"),
            before,
            "unchanged size must not rewrite the shard"
        );
        reservation.mark_commit_started().await.expect("check before publication");
        assert_eq!(read().await.expect("after marker"), before);
        reservation.abort().await;
        put_test_object(&job, "candidate", 90, &opts).await.expect("overwrite");
        assert_eq!(read().await.expect("after settlement"), before);
        assert!(matches!(
            put_test_object(&job, "candidate", 91, &opts).await,
            Err(StorageError::QuotaExceeded { .. })
        ));
        put_test_object(&job, "candidate", 89, &opts).await.expect("shrink");
        assert_ne!(read().await.expect("after shrink"), before);
        put_test_object(&job, "candidate", 90, &opts).await.expect("grow back");
    }

    #[tokio::test]
    #[serial]
    async fn sharded_same_size_overwrite_rechecks_the_allocator_before_publication() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        put_test_object(&job, "candidate", 25, &ObjectOptions::default())
            .await
            .expect("seed");
        let mut reservation = quota_reservation(&job, 25, 25).await.expect("overwrite");
        let path = allocator_object(&ledger_object(&job.bucket), job.bucket_incarnation, job.quota_revision);
        let original = read_ledger_record(Arc::clone(&job.store), &path).await.expect("allocator");
        let mut allocator: QuotaAllocatorLedger = serde_json::from_slice(&original).expect("decode allocator");
        allocator.quota_revision_unix_nanos += 1;
        crate::config::com::save_config(
            Arc::clone(&job.store),
            &path,
            serde_json::to_vec(&allocator).expect("encode changed revision"),
        )
        .await
        .expect("replace allocator");
        assert!(matches!(reservation.mark_commit_started().await, Err(StorageError::PartMissingOrCorrupt)));
        crate::config::com::save_config(Arc::clone(&job.store), &path, original)
            .await
            .expect("restore allocator");
        reservation.abort().await;
    }

    #[tokio::test]
    #[serial]
    async fn sharded_updates_reject_an_allocator_from_another_revision() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        let mut reservation = quota_reservation(&job, 0, 1).await.expect("reserve");
        let Some(ReservationLedgerData::Sharded(data)) = &reservation.ledger else { panic!("v2") };
        let data = Arc::clone(data);
        let path = &data.allocator_object;
        let original = read_ledger_record(Arc::clone(&job.store), path)
            .await
            .expect("read allocator");
        let before = read_ledger_record(Arc::clone(&job.store), &data.shard_object)
            .await
            .expect("read reservation");
        let mut allocator: QuotaAllocatorLedger = serde_json::from_slice(&original).expect("decode allocator");
        allocator.quota_revision_unix_nanos += 1;
        crate::config::com::save_config(
            Arc::clone(&job.store),
            path,
            serde_json::to_vec(&allocator).expect("encode changed revision"),
        )
        .await
        .expect("replace allocator");
        assert!(matches!(reservation.mark_commit_started().await, Err(StorageError::PartMissingOrCorrupt)));

        allocator.quota_revision_unix_nanos -= 1;
        allocator.quota_limit += 1;
        crate::config::com::save_config(
            Arc::clone(&job.store),
            path,
            serde_json::to_vec(&allocator).expect("encode changed limit"),
        )
        .await
        .expect("change limit");
        assert!(matches!(
            update_sharded(&data, LedgerUpdateKind::Settle { committed: false }).await,
            Err(StorageError::PartMissingOrCorrupt)
        ));
        assert_eq!(
            read_ledger_record(Arc::clone(&job.store), &data.shard_object)
                .await
                .expect("reread reservation"),
            before
        );
        crate::config::com::save_config(Arc::clone(&job.store), path, original)
            .await
            .expect("restore allocator");
        reservation.abort().await;
    }

    #[tokio::test]
    #[serial]
    async fn empty_quota_ledger_is_not_replaced_by_a_recount() {
        let (_dirs, job) = reconciliation_fixture(100).await;
        let object = ledger_object(&job.bucket);
        crate::config::com::save_config(Arc::clone(&job.store), &object, Vec::new())
            .await
            .expect("empty v1 ledger");
        assert!(matches!(job.run().await, Err(StorageError::PartMissingOrCorrupt)));
        let (bytes, _) = crate::config::com::read_config_no_lock_preserve_empty_with_metadata(Arc::clone(&job.store), &object)
            .await
            .expect("original record");
        assert!(bytes.is_empty());
    }

    #[tokio::test]
    #[serial]
    async fn empty_quota_records_block_sharded_bootstrap() {
        let (_dirs, job) = sharded_reconciliation_fixture(100).await;
        let ledger = ledger_object(&job.bucket);
        let allocator = allocator_object(&ledger, job.bucket_incarnation, job.quota_revision);
        let last = shard_object(&ledger, SHARDED_LEDGER_COUNT - 1, job.bucket_incarnation, job.quota_revision);
        for object in [&last, &allocator] {
            crate::config::com::save_config(Arc::clone(&job.store), object, Vec::new())
                .await
                .expect("empty v2 record");
            assert!(
                matches!(
                    put_test_object(&job, "new", 1, &ObjectOptions::default()).await,
                    Err(StorageError::PartMissingOrCorrupt)
                ),
                "unexpected admission for {object}"
            );
            crate::config::com::delete_config(Arc::clone(&job.store), object)
                .await
                .expect("remove empty record");
        }
        put_test_object(&job, "new", 1, &ObjectOptions::default())
            .await
            .expect("genuinely missing records allow bootstrap");
        crate::config::com::save_config(Arc::clone(&job.store), &last, Vec::new())
            .await
            .expect("empty shard");
        assert!(matches!(
            load_shard_locked(Arc::clone(&job.store), &last).await,
            Err(StorageError::PartMissingOrCorrupt)
        ));
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_keeps_one_grant_for_a_regular_quantum() {
        let (_dirs, job) = sharded_reconciliation_fixture(1 << 20).await;
        delete_test_object(&job, "seed").await;
        put_test_object(&job, "first", 65_536, &ObjectOptions::default())
            .await
            .expect("write one quantum");
        let path = allocator_object(&ledger_object(&job.bucket), job.bucket_incarnation, job.quota_revision);
        let allocator = load_allocator_locked(Arc::clone(&job.store), &path).await.expect("allocator");
        assert_eq!(allocator.grants.len(), 1);
        assert_eq!(allocator.issued_bytes().expect("issued"), 65_536);
        drain_reconciliation_scheduler(&job).await;
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_reuses_a_full_bucket_grant_after_a_shrinking_overwrite() {
        let opts = ObjectOptions::default();
        let other = (0..100)
            .map(|index| format!("other-{index}"))
            .find(|key| shard_index(key) != shard_index("first"))
            .expect("a different shard");
        for retained in [4096, 3073, 8191] {
            let (_dirs, job) = sharded_reconciliation_fixture(8192).await;
            delete_test_object(&job, "seed").await;
            put_test_object(&job, "first", 8192, &opts).await.expect("fill bucket");
            put_test_object(&job, "first", retained, &opts).await.expect("shrink");
            put_test_object(&job, &other, 8192 - retained, &opts)
                .await
                .expect("reuse the freed bytes without unissued credit");
            assert_eq!(exact_bucket_usage(&job.store, &job.bucket, None).await.expect("usage"), 8192);
            assert!(matches!(
                put_test_object(&job, "extra", 1, &opts).await,
                Err(StorageError::QuotaExceeded {
                    current: 8192,
                    limit: 8192
                })
            ));
            drain_reconciliation_scheduler(&job).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_reuses_an_earlier_large_grant_after_another_shard_fills_the_bucket() {
        let opts = ObjectOptions::default();
        let mut shards = HashSet::from([shard_index("seed")]);
        let mut keys = (0..100)
            .map(|i| format!("key-{i}"))
            .filter(|key| shards.insert(shard_index(key)));
        let filler = keys.next().expect("second shard");
        let other = keys.next().expect("third shard");
        for (existing, retained) in [(false, 5), (false, 9), (true, 7)] {
            let (_dirs, job) = sharded_reconciliation_fixture(25).await;
            if !existing {
                delete_test_object(&job, "seed").await;
            }
            // The first ten bytes are fully funded before a second shard takes the rest.
            put_test_object(&job, "seed", 10, &opts).await.expect("fund the first shard");
            put_test_object(&job, &filler, 15, &opts).await.expect("fill the bucket");
            put_test_object(&job, "seed", retained, &opts)
                .await
                .expect("shrink the first object");
            put_test_object(&job, &other, 10 - retained, &opts)
                .await
                .expect("reuse every released byte on a third shard");
            assert_eq!(exact_bucket_usage(&job.store, &job.bucket, None).await.expect("usage"), 25);
            assert!(matches!(
                put_test_object(&job, "extra", 1, &opts).await,
                Err(StorageError::QuotaExceeded { current: 25, limit: 25 })
            ));
            drain_reconciliation_scheduler(&job).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_reuses_requester_credit_to_fund_a_donor_swap() {
        let (_directories, job) = sharded_reconciliation_fixture(160).await;
        delete_test_object(&job, "seed").await;
        let mut shards = HashSet::from([shard_index("seed")]);
        let mut keys = (0..100)
            .map(|i| format!("requester-{i}"))
            .filter(|key| shards.insert(shard_index(key)));
        let requester = keys.next().expect("requester shard");
        let filler = keys.next().expect("filler shard");
        let opts = ObjectOptions::default();
        for (key, size) in [
            ("seed", 10),
            (requester.as_str(), 20),
            (&filler, 130),
            (&requester, 10),
            ("seed", 5),
        ] {
            put_test_object(&job, key, size, &opts)
                .await
                .expect("prepare a full allocator");
        }

        // The requester can return a whole ten-byte grant to stage the donor's
        // five-byte replacement. Those ten bytes must not count as new credit.
        assert!(matches!(
            put_test_object(&job, &requester, 26, &opts).await,
            Err(StorageError::QuotaExceeded {
                current: 145,
                limit: 160
            })
        ));
        put_test_object(&job, &requester, 25, &opts)
            .await
            .expect("use all fifteen spare bytes");
        assert_eq!(exact_bucket_usage(&job.store, &job.bucket, None).await.expect("usage"), 160);
        assert!(matches!(
            put_test_object(&job, "extra", 1, &opts).await,
            Err(StorageError::QuotaExceeded {
                current: 160,
                limit: 160
            })
        ));
        drain_reconciliation_scheduler(&job).await;
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_reuses_the_last_refill_after_a_shrinking_overwrite() {
        let opts = ObjectOptions::default();
        let other = (0..100)
            .map(|index| format!("other-{index}"))
            .find(|key| ![shard_index("prefix"), shard_index("last")].contains(&shard_index(key)))
            .expect("a third shard");
        assert_ne!(shard_index("prefix"), shard_index("last"));
        for (prefix, headroom, retained) in [(2048, 0, 4096), (2048, 1, 4096), (2048, 4095, 8191), (153_600, 2048, 4096)] {
            let limit = (prefix + 8192 + headroom) as u64;
            let (_dirs, job) = sharded_reconciliation_fixture(limit).await;
            delete_test_object(&job, "seed").await;
            put_test_object(&job, "prefix", prefix, &opts).await.expect("pre-fill");
            put_test_object(&job, "last", 8192, &opts).await.expect("last large refill");
            put_test_object(&job, "last", retained, &opts).await.expect("shrink");
            put_test_object(&job, &other, 8192 - retained + headroom, &opts)
                .await
                .expect("reuse the freed bytes and all remaining credit");
            assert_eq!(exact_bucket_usage(&job.store, &job.bucket, None).await.expect("usage"), limit);
            assert!(matches!(
                put_test_object(&job, "extra", 1, &opts).await,
                Err(StorageError::QuotaExceeded { current, limit: cap }) if current == limit && cap == limit
            ));
            drain_reconciliation_scheduler(&job).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_denial_reclaims_deleted_usage() {
        let (_directories, job) = sharded_reconciliation_fixture(100).await;
        let opts = ObjectOptions::default();
        put_test_object(&job, "deleted", 90, &opts)
            .await
            .expect("fill with the 10-byte seed");
        delete_test_object(&job, "deleted").await;
        put_test_object(&job, "replacement", 90, &opts)
            .await
            .expect("reclaimed all deleted bytes on the first write");
        assert!(matches!(
            put_test_object(&job, "overflow", 1, &opts).await,
            Err(StorageError::QuotaExceeded {
                current: 100,
                limit: 100
            })
        ));
        drain_reconciliation_scheduler(&job).await;
    }

    async fn fill_sharded_quota(sizes: &[usize]) {
        let limit = sizes.iter().sum::<usize>() as u64;
        let (_dirs, job) = sharded_reconciliation_fixture(limit).await;
        delete_test_object(&job, "seed").await;
        let opts = ObjectOptions::default();
        for (index, &size) in sizes.iter().enumerate() {
            put_test_object(&job, &format!("part-{index}"), size, &opts)
                .await
                .expect("write fits the remaining quota");
        }
        assert_eq!(exact_bucket_usage(&job.store, &job.bucket, None).await.expect("usage"), limit);
        assert!(matches!(
            put_test_object(&job, "extra", 1, &opts).await,
            Err(StorageError::QuotaExceeded { current, limit: cap }) if current == limit && cap == limit
        ));
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_accepts_the_final_write_and_rejects_one_extra_byte() {
        fill_sharded_quota(&[4096; 26]).await;
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_returns_sub_write_credit_for_mixed_sizes() {
        fill_sharded_quota(&[8192, 4096].repeat(22)).await;
    }

    #[test]
    fn sharded_full_bucket_grant_covers_every_partial_return() {
        assert!(split_issued_grant_amounts(0, 0, 0).is_empty());
        for amount in [1, 2, 3, 99, 100, 8192, 8193, u64::MAX] {
            let grants = split_issued_grant_amounts(amount, amount, amount);
            assert!(grants.len() <= u64::BITS as usize);
            let mut covered = 0_u64;
            for grant in grants.iter().rev().copied() {
                assert!(grant > 0 && grant <= covered + 1);
                covered += grant;
            }
            assert_eq!(covered, amount);
        }
        let mut donor = QuotaShardLedger::new(Uuid::new_v4(), OffsetDateTime::UNIX_EPOCH, 0);
        donor.grants = split_issued_grant_amounts(257, 257, 257)
            .into_iter()
            .map(|amount| (Uuid::new_v4(), amount))
            .collect();
        for spare in 1..=257 {
            donor.accounted_usage = 257 - spare;
            let (_, credit) = select_returned_grants(&donor, spare).expect("select");
            assert_eq!(credit, spare);
        }
    }

    #[test]
    fn sharded_quota_keeps_enough_credit_for_the_last_partial_swap() {
        assert_eq!(split_issued_grant_amounts(8192, 8960, 10_240), [4480, 2240, 1120, 1120]);
        assert_eq!(split_issued_grant_amounts(99, 99, 197), [99]);
        assert_eq!(split_issued_grant_amounts(99, 99, 196), [50, 49]);
        assert_eq!(split_issued_grant_amounts(99, 99, 100), [50, 25, 12, 6, 3, 2, 1]);
        let mut donor = QuotaShardLedger::new(Uuid::new_v4(), OffsetDateTime::UNIX_EPOCH, 0);
        for (shortfall, amount) in [(2, 2), (3, 3), (31, 31), (32, 32), (99, 99), (55, 64), (31, 99)] {
            // Extra headroom is only issued if a swap slot stays unallocated.
            let minimum = if amount == shortfall {
                0
            } else {
                u64::div_ceil(amount, 1 << (MAX_HEADROOM_GRANTS - 1))
            };
            for budget in minimum..=amount {
                donor.grants = split_issued_grant_amounts(shortfall, amount, amount + budget)
                    .into_iter()
                    .map(|bytes| (Uuid::new_v4(), bytes))
                    .collect();
                assert_eq!(donor.credit_limit().expect("credit"), amount);
                for freed in 1..=amount {
                    donor.accounted_usage = amount - freed;
                    let (returned, credit) = select_returned_grants(&donor, freed).expect("select");
                    if credit != freed {
                        let (keep, rest) = snapshot_swap_after_whole(&donor, &returned)
                            .expect("plan")
                            .expect("partial swap");
                        assert!(keep <= budget + credit);
                        assert_eq!(credit + rest, freed);
                    }
                }
            }
        }
    }

    #[test]
    fn sharded_headroom_can_still_fund_a_partial_swap_after_small_returns() {
        let mut donor = QuotaShardLedger::new(Uuid::new_v4(), OffsetDateTime::UNIX_EPOCH, 0);
        let quantum = 16_384;
        let issued = split_issued_grant_amounts(4096, quantum, quantum * u64::from(SHARDED_LEDGER_COUNT));
        donor.grants = issued.iter().map(|&amount| (Uuid::new_v4(), amount)).collect();
        donor.accounted_usage = 5120;
        for expected in [6144, 4096] {
            let (ids, credit) = select_returned_grants(&donor, 1024).expect("select");
            assert_eq!(credit, expected);
            for id in ids {
                donor.grants.remove(&id);
            }
        }
        let swap = plan_donor_grant_swap(&donor).expect("swap plan").expect("partial credit");
        assert_eq!(swap.freed, 1024);
        assert!(swap.keep_amount <= quantum / 8, "the final grant has to fit inside the swap budget");
    }

    #[tokio::test]
    #[serial]
    async fn sharded_quota_keeps_the_last_small_write_after_alternating_uploads() {
        let mut sizes = [4096, 8192].repeat(16);
        sizes.push(4096);
        fill_sharded_quota(&sizes).await;
    }

    #[tokio::test]
    #[serial]
    async fn sharded_reservation_reclaims_stranded_credit_in_a_populated_bucket() {
        let (_directories, job) = reconciliation_fixture(4096).await;
        let disabled = super::super::BucketQuota::new(None);
        job.store
            .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&disabled).unwrap())
            .await
            .expect("clear quota during prefill");
        delete_test_object(&job, "seed").await;
        for index in 1..=32 {
            put_test_object(&job, &format!("prefill/{index:02}"), 32, &ObjectOptions::default())
                .await
                .expect("prefill bucket");
        }
        let quota = super::super::BucketQuota::new_sharded(4096);
        job.store
            .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&quota).unwrap())
            .await
            .expect("enable v2 quota");

        assert!(matches!(
            put_test_object(&job, "too-large-at-bootstrap", 3073, &ObjectOptions::default()).await,
            Err(StorageError::QuotaExceeded {
                current: 1024,
                limit: 4096
            })
        ));
        // The first 24 PUTs touch twelve shards. Their grants exhaust the allocator;
        // w/025 is the first write to shard 8 and had no local credit.
        for index in 1..=200 {
            put_test_object(&job, &format!("w/{index:03}"), 1, &ObjectOptions::default())
                .await
                .unwrap_or_else(|err| panic!("PUT w/{index:03} failed: {err}"));
        }
        assert!(matches!(
            put_test_object(&job, "too-large-after-reclaims", 2873, &ObjectOptions::default()).await,
            Err(StorageError::QuotaExceeded {
                current: 1224,
                limit: 4096
            })
        ));
    }

    #[test]
    fn sharded_reservation_replays_credit_reclaim_after_either_ledger_write() {
        let revision = OffsetDateTime::now_utc();
        let incarnation = Uuid::new_v4();
        let donor_id = Uuid::new_v4();
        let retained_id = Uuid::new_v4();
        let recipient_id = Uuid::new_v4();
        let mut allocator = QuotaAllocatorLedger::new(incarnation, revision, 64);
        allocator.grants.insert(
            donor_id,
            AllocatorGrant {
                shard_index: 0,
                amount: 16,
                initial_usage: 16,
            },
        );
        allocator.grants.insert(
            retained_id,
            AllocatorGrant {
                shard_index: 0,
                amount: 48,
                initial_usage: 0,
            },
        );
        let mut donor = QuotaShardLedger::new(incarnation, revision, 0);
        donor.adopt_grants(&allocator).expect("bootstrap donor");
        donor.accounted_usage = 20;
        allocator.grants.get_mut(&donor_id).expect("bootstrap grant").initial_usage = 0;
        donor.grants.remove(&donor_id);

        // Crash after the donor save still permits adoption of the old issued credit.
        let saved_donor = serde_json::to_vec(&donor).expect("serialize donor after reclaim");
        let mut interrupted: QuotaShardLedger = serde_json::from_slice(&saved_donor).expect("read donor after crash");
        interrupted.adopt_grants(&allocator).expect("replay pre-transfer allocator");
        assert_eq!(interrupted.accounted_usage, 20);
        assert_eq!(interrupted.available_credit().expect("old donor credit"), 44);

        // Once the allocator is durable, the smaller donor and empty recipient can
        // independently restart with exactly the credit assigned to each.
        allocator.grants.remove(&donor_id);
        allocator.grants.insert(
            recipient_id,
            AllocatorGrant {
                shard_index: 1,
                amount: 16,
                initial_usage: 0,
            },
        );
        let mut donor: QuotaShardLedger = serde_json::from_slice(&saved_donor).expect("read donor after transfer");
        donor.adopt_grants(&allocator).expect("replay post-transfer allocator");
        assert_eq!(donor.available_credit().expect("new donor credit"), 28);
        let mut recipient = QuotaShardLedger::new(incarnation, revision, 1);
        recipient.adopt_grants(&allocator).expect("recipient adopts issued credit");
        assert_eq!(recipient.available_credit().expect("recipient credit"), 16);
        assert_eq!(allocator.issued_bytes().expect("issued credit"), allocator.quota_limit);
    }

    #[test]
    fn shard_adopts_a_durable_grant_after_allocator_crash_window() {
        let revision = OffsetDateTime::now_utc();
        let incarnation = Uuid::new_v4();
        let grant_id = Uuid::new_v4();
        let mut allocator = QuotaAllocatorLedger::new(incarnation, revision, 1024);
        allocator.grants.insert(
            grant_id,
            AllocatorGrant {
                shard_index: 3,
                amount: 128,
                initial_usage: 0,
            },
        );
        allocator.generation = 7;
        let mut shard = QuotaShardLedger::new(incarnation, revision, 3);
        shard.adopt_grants(&allocator).expect("shard should recover the issued grant");
        assert_eq!(shard.grants.get(&grant_id), Some(&128));
        assert_eq!(shard.allocator_generation, 7);

        let operation_id = Uuid::new_v4();
        let reservation = PersistedReservation {
            object: "object".to_string(),
            old_size: 0,
            new_size: 64,
            created_at: 0,
            pool_index: None,
            set_index: None,
            commit_started: false,
        };
        shard
            .reserve(operation_id, reservation.clone())
            .expect("credit should admit reservation");
        assert_eq!(shard.available_credit().expect("available credit"), 64);
        shard
            .abort(operation_id, &reservation)
            .expect("abort should release shard credit");
        assert_eq!(shard.available_credit().expect("available credit"), 128);
    }

    #[test]
    fn shard_bootstrap_usage_stays_partitioned_by_object_shard() {
        let revision = OffsetDateTime::now_utc();
        let incarnation = Uuid::new_v4();
        let mut allocator = QuotaAllocatorLedger::new(incarnation, revision, 100_000);
        allocator.grants.insert(
            Uuid::new_v4(),
            AllocatorGrant {
                shard_index: 1,
                amount: 60_000,
                initial_usage: 60_000,
            },
        );
        allocator.grants.insert(
            Uuid::new_v4(),
            AllocatorGrant {
                shard_index: 7,
                amount: 30_000,
                initial_usage: 30_000,
            },
        );

        let mut first = QuotaShardLedger::new(incarnation, revision, 1);
        first.adopt_grants(&allocator).expect("first shard should adopt its grant");
        let mut second = QuotaShardLedger::new(incarnation, revision, 7);
        second.adopt_grants(&allocator).expect("second shard should adopt its grant");

        assert_eq!(first.accounted_usage, 60_000);
        assert_eq!(second.accounted_usage, 30_000);
        assert_eq!(first.available_credit().expect("first shard credit"), 0);
        assert_eq!(second.available_credit().expect("second shard credit"), 0);
    }

    #[test]
    fn untouched_bootstrap_shard_remains_creatable_after_allocator_refill() {
        let revision = OffsetDateTime::now_utc();
        let incarnation = Uuid::new_v4();
        let mut allocator = QuotaAllocatorLedger::new(incarnation, revision, 100_000);
        allocator.generation = 2;
        allocator.grants.insert(
            Uuid::new_v4(),
            AllocatorGrant {
                shard_index: 7,
                amount: 100,
                initial_usage: 100,
            },
        );
        assert!(shard_may_be_created(&allocator, 7));

        allocator.grants.insert(
            Uuid::new_v4(),
            AllocatorGrant {
                shard_index: 7,
                amount: 100,
                initial_usage: 0,
            },
        );
        assert!(!shard_may_be_created(&allocator, 7));
        assert!(shard_may_be_created(&allocator, 1));
    }

    #[test]
    fn shard_rejects_a_grant_not_owned_by_the_allocator_epoch() {
        let revision = OffsetDateTime::now_utc();
        let incarnation = Uuid::new_v4();
        let mut allocator = QuotaAllocatorLedger::new(incarnation, revision, 1024);
        allocator.generation = 2;
        let mut shard = QuotaShardLedger::new(incarnation, revision, 1);
        shard.grants.insert(Uuid::new_v4(), 64);
        assert!(matches!(shard.adopt_grants(&allocator), Err(StorageError::PartMissingOrCorrupt)));
    }

    #[test]
    fn shard_commit_started_shrink_requires_exact_reconciliation() {
        let revision = OffsetDateTime::now_utc();
        let incarnation = Uuid::new_v4();
        let mut allocator = QuotaAllocatorLedger::new(incarnation, revision, 256);
        let grant_id = Uuid::new_v4();
        allocator.grants.insert(
            grant_id,
            AllocatorGrant {
                shard_index: 0,
                amount: 256,
                initial_usage: 128,
            },
        );
        let mut shard = QuotaShardLedger::new(incarnation, revision, 0);
        shard.adopt_grants(&allocator).expect("grant should be adopted");
        let operation_id = Uuid::new_v4();
        let reservation = PersistedReservation {
            object: "object".to_string(),
            old_size: 128,
            new_size: 1,
            created_at: 0,
            pool_index: None,
            set_index: None,
            commit_started: true,
        };
        shard.reservations.insert(operation_id, reservation.clone());
        shard.commit(operation_id, &reservation).expect("commit marker should settle");
        assert!(shard.reconcile_required);
    }

    struct AllocatorPause {
        bucket: String,
        object: String,
        reached: tokio::sync::Notify,
        release: tokio::sync::Notify,
    }

    static ALLOCATOR_PAUSE: std::sync::Mutex<Option<Arc<AllocatorPause>>> = std::sync::Mutex::new(None);

    struct AllocatorPauseGuard(Arc<AllocatorPause>);

    impl Drop for AllocatorPauseGuard {
        fn drop(&mut self) {
            self.0.release.notify_one();
            let mut pause = ALLOCATOR_PAUSE.lock().expect("allocator pause registry");
            if pause.as_ref().is_some_and(|current| Arc::ptr_eq(current, &self.0)) {
                *pause = None;
            }
        }
    }

    pub(super) async fn pause_before_allocator_refill(bucket: &str, object: &str) {
        let pause = ALLOCATOR_PAUSE
            .lock()
            .expect("allocator pause registry")
            .as_ref()
            .filter(|pause| pause.bucket == bucket && pause.object == object)
            .cloned();
        if let Some(pause) = pause {
            pause.reached.notify_one();
            pause.release.notified().await;
        }
    }

    // Its writes read the process-wide usage snapshot cache through the
    // degraded-baseline fallback, which the data-usage cache tests rewrite.
    #[tokio::test]
    #[serial_test::serial]
    async fn sharded_quota_diagnostics_identify_the_contended_admission_lock() {
        use crate::diagnostics::object_lock::tests::CapturedLockEvents;
        let (_directories, job) = reconciliation_fixture(100).await;
        let quota = super::super::BucketQuota::new_sharded(100);
        job.store
            .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&quota).expect("quota"))
            .await
            .expect("enable v2 quota");
        let (_, incarnation, revision) = job
            .store
            .bucket_quota_and_incarnation_from_disk(&job.bucket)
            .await
            .expect("epoch");
        let object = allocator_object(&ledger_object(&job.bucket), incarnation, revision);
        let lock = job.store.new_ns_lock(RUSTFS_META_BUCKET, &object).await.expect("allocator");
        let held = lock.get_write_lock(get_lock_acquire_timeout()).await.expect("hold allocator");

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_OBJECT_LOCK_DIAG_ENABLE, Some("true")),
                (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1")),
            ],
            async {
                let capture = CapturedLockEvents::default();
                let _subscriber = tracing::subscriber::set_default(capture.subscriber());
                let opts = ObjectOptions::default();
                let reserve = || async {
                    begin(&job.store.ctx, &job.bucket, "key", &opts, 0, 0)
                        .await
                        .expect("context")
                        .reserve(0, 1)
                        .await
                };
                let denied = reserve().await;
                drop(held);
                assert!(matches!(denied, Err(StorageError::Lock(rustfs_lock::error::LockError::Timeout { .. }))));
                let rows = capture.rows();
                assert!(
                    rows.iter().any(|row| {
                        let f = &row["fields"];
                        f["op"] == "quota_allocator_admission"
                            && f["mode"] == "read"
                            && f["object"] == object
                            && f["state"] == "failed"
                            && f["failure"] == "timeout"
                    }),
                    "missing allocator timeout"
                );
                let request = tracing::info_span!("request", request_id = "sharded-write");
                let mut reservation = reserve().instrument(request).await.expect("reserve after release");
                let Some(ReservationLedgerData::Sharded(data)) = &reservation.ledger else {
                    panic!("expected a sharded reservation");
                };
                let lock = job
                    .store
                    .new_ns_lock(RUSTFS_META_BUCKET, &data.shard_object)
                    .await
                    .expect("shard");
                let held = lock.get_write_lock(get_lock_acquire_timeout()).await.expect("hold shard");
                let blocked = reservation.mark_commit_started().await;
                drop(held);
                assert!(matches!(blocked, Err(StorageError::Lock(rustfs_lock::error::LockError::Timeout { .. }))));
                reservation.mark_commit_started().await.expect("retry commit marker");
                reservation.abort().await;
                let rows = capture.rows();
                for (op, mode, state) in [
                    ("quota_allocator_admission", "write", "acquired"),
                    ("quota_shard_admission", "write", "acquired"),
                    ("quota_allocator_mark_commit_started", "read", "acquired"),
                    ("quota_shard_mark_commit_started", "write", "failed"),
                    ("quota_shard_mark_commit_started", "write", "acquired"),
                    ("quota_allocator_settlement", "read", "acquired"),
                    ("quota_shard_settlement", "write", "acquired"),
                ] {
                    assert!(
                        rows.iter().any(|row| {
                            let f = &row["fields"];
                            f["op"] == op
                                && f["mode"] == mode
                                && f["state"] == state
                                && (state != "failed" || f["failure"] == "timeout")
                                && row["spans"]
                                    .as_array()
                                    .is_some_and(|s| s.iter().any(|span| span["request_id"] == "sharded-write"))
                        }),
                        "missing {state} {mode} for {op} in the original request"
                    );
                }
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn sharded_reservation_reloads_allocator_after_concurrent_refill() {
        use crate::object_api::PutObjReader;
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::ObjectIO;

        let (_directories, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let bucket = format!("quota-refill-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create quota bucket");
        store
            .update_bucket_metadata_config(
                &bucket,
                "quota.json",
                serde_json::to_vec(&super::super::BucketQuota::new_sharded(100_000)).expect("serialize v2 quota"),
            )
            .await
            .expect("enable v2 quota");
        let names = (0..1000)
            .map(|index| format!("quota-object-{index}"))
            .filter(|name| shard_index(name) == 0)
            .take(3)
            .collect::<Vec<_>>();
        assert_eq!(names.len(), 3);
        let mut seed = PutObjReader::from_vec(vec![1]);
        store
            .put_object(&bucket, &names[0], &mut seed, &ObjectOptions::default())
            .await
            .expect("consume the initial one-byte grant");
        let (_, incarnation, revision) = store
            .bucket_quota_and_incarnation_from_disk(&bucket)
            .await
            .expect("quota identity");
        let allocator_object = allocator_object(&ledger_object(&bucket), incarnation, revision);
        let initial_generation = load_allocator_locked(Arc::clone(&store), &allocator_object)
            .await
            .expect("read initial allocator")
            .generation;

        let pause = Arc::new(AllocatorPause {
            bucket: bucket.clone(),
            object: names[1].clone(),
            reached: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        });
        let _pause_guard = AllocatorPauseGuard(Arc::clone(&pause));
        *ALLOCATOR_PAUSE.lock().expect("install allocator pause") = Some(Arc::clone(&pause));
        let waiting_put = tokio::spawn({
            let store = Arc::clone(&store);
            let bucket = bucket.clone();
            let object = names[1].clone();
            async move {
                let mut body = PutObjReader::from_vec(vec![2]);
                store.put_object(&bucket, &object, &mut body, &ObjectOptions::default()).await
            }
        });
        tokio::time::timeout(Duration::from_secs(30), pause.reached.notified())
            .await
            .expect("first PUT released the shared allocator before refill");

        // This PUT refills the allocator and persists the new grant in the same shard.
        let mut body = PutObjReader::from_vec(vec![3, 4]);
        let refill_result = store
            .put_object(&bucket, &names[2], &mut body, &ObjectOptions::default())
            .await;
        pause.release.notify_one();
        let waiting_result = tokio::time::timeout(Duration::from_secs(30), waiting_put)
            .await
            .expect("paused PUT completed")
            .expect("paused PUT task joined");
        assert_eq!(refill_result.expect("refill PUT remains below quota").size, 2);
        assert_eq!(
            waiting_result
                .expect("paused PUT must adopt the current allocator grants")
                .size,
            1
        );
        let allocator = load_allocator_locked(Arc::clone(&store), &allocator_object)
            .await
            .expect("read refilled allocator");
        assert_eq!(allocator.generation, initial_generation + 1, "both PUTs must share the same refill");
    }

    #[tokio::test]
    #[serial]
    async fn sharded_recount_reclaims_orphan_credit_from_another_shard() {
        assert_ne!(shard_index("orphan"), shard_index("writer"));
        for commit_started in [false, true] {
            let (_dirs, job) = sharded_reconciliation_fixture(16).await;
            let opts = ObjectOptions::default();
            let mut abandoned = begin(&job.store.ctx, &job.bucket, "orphan", &opts, 0, 0)
                .await
                .expect("begin")
                .reserve(0, 6)
                .await
                .expect("reserve the six bytes left by the seed");
            if commit_started {
                abandoned.mark_commit_started().await.expect("start publication");
            }
            abandoned.defer_after_fence();

            put_test_object(&job, "writer", 6, &opts)
                .await
                .expect("reclaim the abandoned reservation without another write to its shard");
            assert!(matches!(
                put_test_object(&job, "extra", 1, &opts).await,
                Err(StorageError::QuotaExceeded { current: 16, limit: 16 })
            ));
            drain_reconciliation_scheduler(&job).await;
        }
    }

    #[tokio::test]
    #[serial]
    async fn sharded_recount_keeps_live_and_published_growth_on_another_shard() {
        let (_dirs, job) = sharded_reconciliation_fixture(16).await;
        let opts = ObjectOptions::default();
        let mut reservation = begin(&job.store.ctx, &job.bucket, "orphan", &opts, 0, 0)
            .await
            .expect("begin")
            .reserve(0, 6)
            .await
            .expect("reserve");
        reservation.mark_commit_started().await.expect("start publication");
        assert!(matches!(
            put_test_object(&job, "writer", 1, &opts).await,
            Err(StorageError::QuotaExceeded { current: 16, limit: 16 })
        ));
        drain_reconciliation_scheduler(&job).await;

        let path = shard_object(
            &ledger_object(&job.bucket),
            shard_index("orphan"),
            job.bucket_incarnation,
            job.quota_revision,
        );
        let live = load_shard_locked(Arc::clone(&job.store), &path).await.expect("active donor");
        assert_eq!(live.reservations.len(), 1);
        assert_eq!(live.accounted_usage, 6);

        // Publish under the existing admission, then lose the settlement.
        let mut admitted = ObjectOptions::default();
        assert!(admitted.set_quota_admission(10, 16));
        put_test_object(&job, "orphan", 6, &admitted).await.expect("publish");
        reservation.defer_after_fence();
        expire_reconciliation_backoff(&job).await;
        assert!(matches!(
            put_test_object(&job, "writer", 1, &opts).await,
            Err(StorageError::QuotaExceeded { current: 16, limit: 16 })
        ));
        drain_reconciliation_scheduler(&job).await;
        let shard = load_shard_locked(Arc::clone(&job.store), &path).await.expect("donor");
        assert!(shard.reservations.is_empty());
        assert_eq!(shard.accounted_usage, 6);
    }

    #[tokio::test]
    #[serial]
    async fn sharded_reservation_reuses_orphan_credit_under_the_shared_allocator_lock() {
        for commit_started in [false, true] {
            let (_directories, job) = reconciliation_fixture(16).await;
            let quota = super::super::BucketQuota::new_sharded(16);
            job.store
                .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&quota).expect("serialize v2 quota"))
                .await
                .expect("enable v2 quota");
            let mut keys = (0..1000)
                .map(|index| format!("orphan-credit-{index}"))
                .filter(|key| shard_index(key) == (shard_index("seed") + 1) % SHARDED_LEDGER_COUNT);
            let orphan_key = keys.next().expect("find an orphan key");
            let writer_key = keys.next().expect("find a writer key in the same shard");
            let opts = ObjectOptions::default();
            let mut abandoned = begin(&job.store.ctx, &job.bucket, &orphan_key, &opts, 0, 0)
                .await
                .expect("open quota context")
                .reserve(0, 6)
                .await
                .expect("reserve the remaining six bytes");
            let publication = if commit_started {
                abandoned.mark_commit_started().await.expect("mark the old publication");
                let disk = job.store.pools[0].disk_set[0].disks.read().await[0]
                    .clone()
                    .expect("fixture disk");
                let fence = crate::disk::quota_mutation_fence_path(&job.bucket, &orphan_key);
                let token = disk
                    .acquire_snapshot_lease(RUSTFS_META_BUCKET, &fence)
                    .await
                    .expect("old publication token");
                Some((disk, fence, token))
            } else {
                None
            };
            abandoned.defer_after_fence();
            let (_, incarnation, revision) = job
                .store
                .bucket_quota_and_incarnation_from_disk(&job.bucket)
                .await
                .expect("quota identity");
            let allocator_path = allocator_object(&ledger_object(&job.bucket), incarnation, revision);
            let lock = job
                .store
                .new_ns_lock(RUSTFS_META_BUCKET, &allocator_path)
                .await
                .expect("allocator lock");
            let other_reader = lock
                .get_read_lock(get_lock_acquire_timeout())
                .await
                .expect("hold a shared allocator lock");

            // A refill requiring an exclusive allocator lock cannot proceed while this reader is held.
            let write = tokio::time::timeout(Duration::from_secs(30), put_test_object(&job, &writer_key, 6, &opts)).await;
            drop(other_reader);
            write
                .expect("PUT completes while the other allocator reader is held")
                .expect("reuse the orphan's credit");
            let shard_path = shard_object(&ledger_object(&job.bucket), shard_index(&writer_key), incarnation, revision);
            let shard = load_shard_locked(Arc::clone(&job.store), &shard_path)
                .await
                .expect("read settled shard");
            assert_eq!(shard.accounted_usage, 6);
            assert!(shard.reservations.is_empty());
            if let Some((disk, fence, token)) = publication {
                assert!(matches!(
                    disk.renew_snapshot_lease(RUSTFS_META_BUCKET, &fence, token).await,
                    Err(DiskError::FileNotFound)
                ));
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn sharded_reservation_recovers_an_empty_requester_after_bootstrap() {
        let (_directories, job) = reconciliation_fixture(1024).await;
        let store = &job.store;
        let quota = super::super::BucketQuota::new_sharded(1024);
        store
            .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&quota).expect("serialize v2 quota"))
            .await
            .expect("enable v2 quota");
        let (_, incarnation, revision) = store
            .bucket_quota_and_incarnation_from_disk(&job.bucket)
            .await
            .expect("quota identity");
        let key = (0..100)
            .map(|index| format!("new-{index}"))
            .find(|key| shard_index(key) != shard_index("seed"))
            .expect("find an empty shard");
        let ledger_object = ledger_object(&job.bucket);
        let shard_index = shard_index(&key);
        let data = ShardedReservationData {
            diagnostic_span: quota_diagnostic_span(),
            ledger_unchanged: false,
            store: Arc::clone(store),
            bucket: job.bucket.clone(),
            allocator_object: allocator_object(&ledger_object, incarnation, revision),
            shard_object: shard_object(&ledger_object, shard_index, incarnation, revision),
            ledger_object,
            shard_index,
            bucket_incarnation: incarnation,
            quota_revision: revision,
            quota_limit: 1024,
            operation_id: Uuid::new_v4(),
            reservation: PersistedReservation {
                object: key.clone(),
                old_size: 0,
                new_size: 1,
                created_at: now_unix(),
                pool_index: None,
                set_index: None,
                commit_started: false,
            },
        };
        let lock = store
            .new_ns_lock(RUSTFS_META_BUCKET, &data.allocator_object)
            .await
            .expect("allocator lock");
        let guard = Arc::new(
            lock.get_write_lock(get_lock_acquire_timeout())
                .await
                .expect("exclusive allocator"),
        );
        let bootstrap = bootstrap_sharded_allocator(&data, &guard)
            .await
            .expect("persist only the allocator");
        assert_eq!(bootstrap.issued_bytes().expect("bootstrap bytes"), 10);
        assert!(!bootstrap.grants.values().any(|grant| grant.shard_index == shard_index));
        drop(guard);

        // A denial after the interruption must not materialize the requester either.
        assert!(matches!(
            put_test_object(&job, &key, 1015, &ObjectOptions::default()).await,
            Err(StorageError::QuotaExceeded {
                current: 10,
                limit: 1024
            })
        ));
        assert!(matches!(
            read_config_no_lock(Arc::clone(store), &data.shard_object).await,
            Err(StorageError::ConfigNotFound)
        ));
        put_test_object(&job, &key, 1, &ObjectOptions::default())
            .await
            .expect("retry must materialize the empty requester and reserve credit");
        let other_key = (0..100)
            .map(|index| format!("other-{index}"))
            .find(|key| ![shard_index, super::shard_index("seed")].contains(&super::shard_index(key)))
            .expect("find a third shard");
        put_test_object(&job, &other_key, 1013, &ObjectOptions::default())
            .await
            .expect("the initial one-byte grant must leave enough capacity to fill the bucket from another shard");
    }

    #[tokio::test]
    #[serial]
    async fn sharded_reservation_skips_donor_fences_for_an_insufficient_plan() {
        let (_directories, job) = reconciliation_fixture(160).await;
        let quota = super::super::BucketQuota::new_sharded(160);
        job.store
            .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&quota).expect("serialize v2 quota"))
            .await
            .expect("enable v2 quota");
        let mut shards = HashSet::from([shard_index("seed")]);
        let mut keys = (0..100)
            .map(|index| format!("quota-denial-{index}"))
            .filter(|key| shards.insert(shard_index(key)));
        let other_donor = keys.next().expect("find a second donor shard");
        let full_key = keys.next().expect("find a third shard");
        let rejected_key = keys.next().expect("find a fourth shard");
        let opts = ObjectOptions::default();
        put_test_object(&job, "seed", 30, &opts)
            .await
            .expect("create the first donor grant");
        put_test_object(&job, &other_donor, 34, &opts)
            .await
            .expect("create the second donor grant");
        put_test_object(&job, &full_key, 96, &opts)
            .await
            .expect("consume the remaining credit");
        put_test_object(&job, "seed", 0, &opts)
            .await
            .expect("free the first donor's bytes");
        put_test_object(&job, &other_donor, 0, &opts)
            .await
            .expect("free the second donor's bytes");

        let (_, incarnation, revision) = job
            .store
            .bucket_quota_and_incarnation_from_disk(&job.bucket)
            .await
            .expect("quota identity");
        let donor = shard_object(&ledger_object(&job.bucket), shard_index("seed"), incarnation, revision);
        let fence = crate::disk::quota_mutation_fence_path(RUSTFS_META_BUCKET, &donor);
        let disk = job.store.pools[0].disk_set[0].disks.read().await[0]
            .clone()
            .expect("fixture disk");
        let token = disk
            .acquire_snapshot_lease(RUSTFS_META_BUCKET, &fence)
            .await
            .expect("donor fence token");

        assert!(matches!(
            put_test_object(&job, &rejected_key, 65, &opts).await,
            Err(StorageError::QuotaExceeded { current: 96, limit: 160 })
        ));
        let token = disk
            .renew_snapshot_lease(RUSTFS_META_BUCKET, &fence, token)
            .await
            .expect("denial must leave the donor untouched");
        disk.release_snapshot_lease(RUSTFS_META_BUCKET, &fence, token)
            .await
            .expect("release donor token");
        put_test_object(&job, &rejected_key, 64, &opts)
            .await
            .expect("the exact fitting PUT combines both donor grants");
    }

    #[tokio::test]
    #[serial]
    async fn sharded_reservation_leaves_excess_donor_credit_unissued_after_replay() {
        let (_directories, job) = reconciliation_fixture(160).await;
        let quota = super::super::BucketQuota::new_sharded(160);
        job.store
            .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&quota).expect("serialize v2 quota"))
            .await
            .expect("enable v2 quota");
        put_test_object(&job, "seed", 160, &ObjectOptions::default())
            .await
            .expect("bootstrap takes exactly the full quota");
        put_test_object(&job, "seed", 0, &ObjectOptions::default())
            .await
            .expect("shrink the bootstrap donor while retaining its grant");
        let (_, incarnation, revision) = job
            .store
            .bucket_quota_and_incarnation_from_disk(&job.bucket)
            .await
            .expect("quota identity");
        let allocator_path = allocator_object(&ledger_object(&job.bucket), incarnation, revision);
        let lock = job
            .store
            .new_ns_lock(RUSTFS_META_BUCKET, &allocator_path)
            .await
            .expect("allocator lock");
        let guard = Arc::new(
            lock.get_write_lock(get_lock_acquire_timeout())
                .await
                .expect("exclusive allocator"),
        );
        let mut allocator = load_allocator_locked(Arc::clone(&job.store), &allocator_path)
            .await
            .expect("read allocator before preparation");
        assert_eq!(allocator.issued_bytes().expect("original donor credit"), 160);
        assert!(allocator.grants.values().any(|grant| grant.initial_usage != 0));
        for grant in allocator.grants.values_mut() {
            grant.initial_usage = 0;
        }
        allocator.generation += 1;
        save_allocator_locked(Arc::clone(&job.store), &allocator_path, &allocator, &guard)
            .await
            .expect("persist the preparation stage before the donor write");
        drop(guard);
        let mut shards = HashSet::from([shard_index("seed")]);
        let keys = (0..100)
            .map(|index| format!("cold-donor-{index}"))
            .filter(|key| shards.insert(shard_index(key)))
            .take(2)
            .collect::<Vec<_>>();
        put_test_object(&job, &keys[0], 1, &ObjectOptions::default())
            .await
            .expect("reclaim the original bootstrap grant");
        put_test_object(&job, &keys[1], 151, &ObjectOptions::default())
            .await
            .expect("the returned donor credit must remain available to other shards after replay");
    }

    #[tokio::test]
    #[serial]
    async fn sharded_reservation_persists_a_populated_lazy_shard_before_refill() {
        use crate::object_api::PutObjReader;
        use crate::storage_api_contracts::object::ObjectIO;

        let (_directories, store) = metadata_sys::test_support::isolated_store_over_temp_disks().await;
        metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let bucket = format!("quota-populated-bootstrap-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create quota bucket");

        let mut seed_shard = None;
        let mut seed_name = None;
        let mut candidate_name = None;
        let mut bootstrap_name = None;
        for index in 0..10_000 {
            let object = format!("quota-populated-object-{index}");
            let object_shard = shard_index(&object);
            if seed_shard.is_none() {
                seed_shard = Some(object_shard);
                seed_name = Some(object);
            } else if Some(object_shard) == seed_shard && candidate_name.is_none() {
                candidate_name = Some(object);
            } else if Some(object_shard) != seed_shard && bootstrap_name.is_none() {
                bootstrap_name = Some(object);
            }
            if candidate_name.is_some() && bootstrap_name.is_some() {
                break;
            }
        }
        let seed_name = seed_name.expect("find a seeded shard");
        let candidate_name = candidate_name.expect("find a second object in the seeded shard");
        let bootstrap_name = bootstrap_name.expect("find an empty bootstrap shard");

        let mut seed = PutObjReader::from_vec(vec![1]);
        store
            .put_object(&bucket, &seed_name, &mut seed, &ObjectOptions::default())
            .await
            .expect("seed existing usage before enabling v2");
        store
            .update_bucket_metadata_config(
                &bucket,
                "quota.json",
                serde_json::to_vec(&super::super::BucketQuota::new_sharded(100_000)).expect("serialize v2 quota"),
            )
            .await
            .expect("enable v2 quota");

        let mut bootstrap = PutObjReader::from_vec(vec![2]);
        store
            .put_object(&bucket, &bootstrap_name, &mut bootstrap, &ObjectOptions::default())
            .await
            .expect("bootstrap an empty shard");

        let mut candidate = PutObjReader::from_vec(vec![3]);
        let result = store
            .put_object(&bucket, &candidate_name, &mut candidate, &ObjectOptions::default())
            .await
            .expect("a populated shard must persist before refill and accept its first growth");
        assert_eq!(result.size, 1);
    }

    #[test]
    fn sharded_partial_reclaim_swap_preserves_old_reader_exact_amount_at_every_write() {
        fn assert_old_reader_compatible(stage: &str, allocator_json: &[u8], donor_jsons: &[&[u8]], expected_usages: &[u64]) {
            let allocator: QuotaAllocatorLedger = serde_json::from_slice(allocator_json).expect("deserialize allocator snapshot");
            assert_eq!(allocator.version, SHARDED_LEDGER_FORMAT_VERSION, "{stage}: allocator version");
            assert!(
                allocator.issued_bytes().expect("allocator issued bytes") <= allocator.quota_limit,
                "{stage}: allocator issued_bytes exceeded quota_limit"
            );
            for (idx, (donor_json, &expected_usage)) in donor_jsons.iter().zip(expected_usages).enumerate() {
                let mut shard: QuotaShardLedger = serde_json::from_slice(donor_json).expect("deserialize donor shard");
                assert_eq!(shard.version, SHARDED_LEDGER_FORMAT_VERSION, "{stage}: shard {idx} version");
                assert!(
                    shard.credit_limit().expect("shard credit") >= shard.accounted_usage,
                    "{stage}: shard {idx} credit_limit fell below accounted_usage"
                );
                // Enforce the exact-amount invariant checked by older binaries.
                for (grant_id, amount) in &shard.grants {
                    let alloc_grant = allocator
                        .grants
                        .get(grant_id)
                        .unwrap_or_else(|| panic!("{stage}: shard {idx} references missing grant {grant_id}"));
                    assert_eq!(alloc_grant.shard_index, shard.shard_index, "{stage}: shard {idx} grant owner mismatch");
                    assert_eq!(
                        alloc_grant.amount, *amount,
                        "{stage}: shard {idx} grant {grant_id} amount mutated in-place (breaks old reader)"
                    );
                }
                shard
                    .adopt_grants(&allocator)
                    .unwrap_or_else(|err| panic!("{stage}: old reader rejected shard {idx}: {err:?}"));
                assert_eq!(shard.accounted_usage, expected_usage, "{stage}: shard {idx} accounted_usage drifted");
                assert!(shard.credit_limit().expect("post-adopt credit") >= expected_usage);
            }
        }

        let revision = OffsetDateTime::now_utc();
        let incarnation = Uuid::new_v4();
        let g0 = Uuid::new_v4();
        let g1 = Uuid::new_v4();
        let mut allocator = QuotaAllocatorLedger::new(incarnation, revision, 100);
        allocator.generation = SHARDED_BOOTSTRAP_GENERATION;
        allocator.grants.insert(
            g0,
            AllocatorGrant {
                shard_index: 0,
                amount: 40,
                initial_usage: 40,
            },
        );
        allocator.grants.insert(
            g1,
            AllocatorGrant {
                shard_index: 1,
                amount: 45,
                initial_usage: 0,
            },
        );
        // Unissued = 15. Donor 0 needs keep=10 (<= 15) and frees 30; Donor 1 needs
        // keep=20 (> 15, <= 15+30) and frees 25 -> requires a 2-wave snowball for shortfall=60.
        let mut donor0 = QuotaShardLedger::new(incarnation, revision, 0);
        donor0.adopt_grants(&allocator).expect("bootstrap donor 0");
        donor0.accounted_usage = 10;
        let mut donor1 = QuotaShardLedger::new(incarnation, revision, 1);
        donor1.adopt_grants(&allocator).expect("adopt donor 1");
        donor1.accounted_usage = 20;

        // Verify exact-amount rejection catches any in-place grant shrink.
        let mut corrupted = serde_json::from_slice::<QuotaShardLedger>(&serde_json::to_vec(&donor0).expect("serialize donor 0"))
            .expect("deserialize donor 0");
        *corrupted.grants.get_mut(&g0).expect("donor 0 grant") = 10;
        assert!(matches!(corrupted.adopt_grants(&allocator), Err(StorageError::PartMissingOrCorrupt)));

        let swap0 = plan_donor_grant_swap(&donor0).expect("plan swap 0").expect("donor 0 swap");
        let swap1 = plan_donor_grant_swap(&donor1).expect("plan swap 1").expect("donor 1 swap");
        assert_eq!((swap0.keep_amount, swap0.freed), (10, 30));
        assert_eq!((swap1.keep_amount, swap1.freed), (20, 25));
        let swaps = [(swap0.keep_amount, swap0.freed), (swap1.keep_amount, swap1.freed)];
        assert_eq!(projected_swap_credit(&swaps, 15, 60), 70);
        assert_eq!(projected_swap_credit(&swaps, 15, 75), 70);
        assert_eq!(projected_swap_credit(&swaps, 9, 60), 9);

        let mut donor0_disk = serde_json::to_vec(&donor0).expect("initial donor 0");
        let mut donor1_disk = serde_json::to_vec(&donor1).expect("initial donor 1");

        // Phase 0: clear bootstrap initial_usage on donor 0 before replacing its grant.
        allocator.grants.get_mut(&g0).expect("g0").initial_usage = 0;
        allocator.generation += 1;
        let alloc_disk = serde_json::to_vec(&allocator).expect("phase 0 allocator");
        assert_old_reader_compatible("phase0_clear_bootstrap", &alloc_disk, &[&donor0_disk, &donor1_disk], &[10, 20]);

        // Wave 0, write 1 (allocator): publish fresh replacement grant for donor 0 while keeping g0.
        allocator.grants.insert(
            swap0.keep_id,
            AllocatorGrant {
                shard_index: 0,
                amount: swap0.keep_amount,
                initial_usage: 0,
            },
        );
        allocator.generation += 1;
        let alloc_disk = serde_json::to_vec(&allocator).expect("wave 0 allocator");
        assert_old_reader_compatible("wave0_after_first_write", &alloc_disk, &[&donor0_disk, &donor1_disk], &[10, 20]);

        // Wave 0, write 2 (donor 0): swap g0 -> keep0 on donor 0 before removing g0 from allocator.
        donor0.grants.remove(&swap0.old_id);
        donor0.grants.insert(swap0.keep_id, swap0.keep_amount);
        donor0.allocator_generation = allocator.generation;
        donor0_disk = serde_json::to_vec(&donor0).expect("wave 0 donor 0");
        assert_old_reader_compatible(
            "wave0_after_donor_before_allocator_remove",
            &alloc_disk,
            &[&donor0_disk, &donor1_disk],
            &[10, 20],
        );

        // Wave 1, write 1 (allocator): remove g0 and publish fresh replacement grant for donor 1.
        allocator.grants.remove(&swap0.old_id);
        allocator.grants.insert(
            swap1.keep_id,
            AllocatorGrant {
                shard_index: 1,
                amount: swap1.keep_amount,
                initial_usage: 0,
            },
        );
        allocator.generation += 1;
        let alloc_disk = serde_json::to_vec(&allocator).expect("wave 1 allocator");
        assert_old_reader_compatible("wave1_after_allocator_write", &alloc_disk, &[&donor0_disk, &donor1_disk], &[10, 20]);

        // Wave 1, write 2 (donor 1): swap g1 -> keep1 on donor 1 before removing g1 from allocator.
        donor1.grants.remove(&swap1.old_id);
        donor1.grants.insert(swap1.keep_id, swap1.keep_amount);
        donor1.allocator_generation = allocator.generation;
        donor1_disk = serde_json::to_vec(&donor1).expect("wave 1 donor 1");
        assert_old_reader_compatible(
            "wave1_after_donor_before_final_allocator",
            &alloc_disk,
            &[&donor0_disk, &donor1_disk],
            &[10, 20],
        );

        // Phase 3 (final allocator): remove g1 and grant 60 to requester shard 2.
        allocator.grants.remove(&swap1.old_id);
        let available = allocator.quota_limit - allocator.issued_bytes().expect("issued after swaps");
        for grant_amount in split_issued_grant_amounts(60, 60, available) {
            allocator.grants.insert(
                Uuid::new_v4(),
                AllocatorGrant {
                    shard_index: 2,
                    amount: grant_amount,
                    initial_usage: 0,
                },
            );
        }
        allocator.generation += 1;
        let alloc_disk = serde_json::to_vec(&allocator).expect("final allocator");
        assert_old_reader_compatible("phase3_final", &alloc_disk, &[&donor0_disk, &donor1_disk], &[10, 20]);

        let mut requester = QuotaShardLedger::new(incarnation, revision, 2);
        requester.adopt_grants(&allocator).expect("requester adopts reclaimed credit");
        assert_eq!(requester.available_credit().expect("requester credit"), 60);
        assert_eq!(allocator.issued_bytes().expect("final issued bytes"), 90);
    }

    #[tokio::test]
    #[serial]
    async fn sharded_reservation_reclaims_partial_stranded_credit_via_grant_swap_end_to_end() {
        // Exercise a whole return followed by a swap, and a standalone swap
        // from an indivisible grant left by an older bootstrap.
        let combined = reclaim_sharded_credit(&[50, 25, 25], 50, 30, 110).await;
        let mut retained = combined.grants.values().copied().collect::<Vec<_>>();
        retained.sort_unstable();
        assert_eq!(retained, [5, 25]);
        let swapped = reclaim_sharded_credit(&[12], 138, 5, 57).await;
        assert_eq!(swapped.grants.values().copied().collect::<Vec<_>>(), [5]);
    }

    async fn reclaim_sharded_credit(donor_grants: &[usize], holder: usize, retained: usize, request: usize) -> QuotaShardLedger {
        let (_directories, mut job) = reconciliation_fixture(200).await;
        let disabled = super::super::BucketQuota::new(None);
        job.store
            .update_bucket_metadata_config(&job.bucket, "quota.json", serde_json::to_vec(&disabled).unwrap())
            .await
            .expect("clear quota during prefill");
        delete_test_object(&job, "seed").await;

        let mut shards = HashSet::new();
        let mut keys = (0..200)
            .map(|index| format!("partial-swap-{index}"))
            .filter(|key| shards.insert(shard_index(key)));
        let donor_key = keys.next().expect("find donor shard");
        let holder_key = keys.next().expect("find holder shard");
        let requester_key = keys.next().expect("find requester shard");
        let opts = ObjectOptions::default();

        put_test_object(&job, &donor_key, donor_grants.iter().sum(), &opts)
            .await
            .expect("prefill donor");
        put_test_object(&job, &holder_key, holder, &opts)
            .await
            .expect("prefill holder");

        enable_sharded_quota(&mut job, 200).await;
        let (incarnation, revision) = (job.bucket_incarnation, job.quota_revision);
        let base = ledger_object(&job.bucket);
        let allocator_path = allocator_object(&base, incarnation, revision);
        let donor_index = shard_index(&donor_key);
        let mut allocator = QuotaAllocatorLedger::new(incarnation, revision, 200);
        allocator.generation = SHARDED_BOOTSTRAP_GENERATION;
        // Persist the earlier grant layout before either shard is materialized.
        // The current bootstrap would otherwise split the indivisible grant.
        for (shard_index, amount) in donor_grants
            .iter()
            .map(|&amount| (donor_index, amount))
            .chain(std::iter::once((shard_index(&holder_key), holder)))
        {
            let amount = u64::try_from(amount).expect("fixture grant size");
            allocator.grants.insert(
                Uuid::new_v4(),
                AllocatorGrant {
                    shard_index,
                    amount,
                    initial_usage: amount,
                },
            );
        }
        crate::config::com::save_config(
            Arc::clone(&job.store),
            &allocator_path,
            serde_json::to_vec(&allocator).expect("encode earlier allocator"),
        )
        .await
        .expect("persist the earlier bootstrap allocator");

        put_test_object(&job, &donor_key, retained, &opts)
            .await
            .expect("shrink donor");
        put_test_object(&job, &requester_key, request, &opts)
            .await
            .expect("reuse donor credit");

        let allocator = load_allocator_locked(Arc::clone(&job.store), &allocator_path)
            .await
            .expect("load allocator after partial swap");
        assert!(allocator.issued_bytes().expect("issued bytes") <= 200);

        let donor_shard = load_shard_locked(Arc::clone(&job.store), &shard_object(&base, donor_index, incarnation, revision))
            .await
            .expect("load donor shard after partial swap");
        assert_eq!(donor_shard.accounted_usage, retained as u64);
        assert!(donor_shard.credit_limit().expect("donor credit") <= (200 - holder - request) as u64);
        for (grant_id, amount) in &donor_shard.grants {
            let alloc_grant = allocator.grants.get(grant_id).expect("donor grant must exist in allocator");
            assert_eq!(alloc_grant.shard_index, donor_shard.shard_index);
            assert_eq!(alloc_grant.amount, *amount);
        }
        donor_shard
    }

    #[tokio::test]
    #[serial]
    async fn multipool_sharded_quota_recounts_and_reclaims_deleted_bytes() {
        use crate::object_api::PutObjReader;
        use crate::storage_api_contracts::object::ObjectIO as _;

        let (_dirs, store, _peer) = crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None).await;
        assert!(!store.single_pool(), "fixture must be multi-pool");
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();

        let bucket = format!("multipool-v2-recount-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create multi-pool bucket");
        let limit = 128_u64;
        let quota = super::super::BucketQuota::new_sharded(limit);
        store
            .update_bucket_metadata_config(&bucket, "quota.json", serde_json::to_vec(&quota).expect("encode quota"))
            .await
            .expect("enable v2 sharded quota");

        let opts = ObjectOptions::default();
        let mut fill = PutObjReader::from_vec(vec![0x41; limit as usize]);
        store
            .put_object(&bucket, "fill-object", &mut fill, &opts)
            .await
            .expect("initial write fills multi-pool sharded quota");

        store
            .delete_object(&bucket, "fill-object", opts.clone())
            .await
            .expect("delete frees quota bytes");

        // Writing a new object on a different shard forces a refill + recount across pools.
        let mut after_delete = PutObjReader::from_vec(vec![0x42; 64]);
        store
            .put_object(&bucket, "after-delete-object", &mut after_delete, &opts)
            .await
            .expect("multi-pool sharded quota must recount and reclaim deleted bytes instead of permanent lockout");
    }

    #[tokio::test]
    #[serial]
    async fn issue_11028_retired_quota_control_requires_all_drives_and_live_guards() {
        let (_dirs, store, _peer) =
            Box::pin(crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None)).await;
        store
            .ctx
            .update_erasure_type(crate::layout::endpoints::SetupType::Erasure)
            .await;
        let ledger = ledger_object("retired-control");
        let control = reconcile_control_object(&ledger, Uuid::new_v4());
        let lock = store.new_ns_lock(RUSTFS_META_BUCKET, &ledger).await.expect("ledger lock");
        let mut guard = lock.get_write_lock(get_lock_acquire_timeout()).await.expect("ledger writer");
        confirm_retired_quota_child_absent(&store, &control, &guard)
            .await
            .expect("all drives report missing");

        let set = store.pools[0].get_disks_by_key(&control);
        let disk = set.disks.write().await[1].take().expect("second source disk");
        let unavailable = confirm_retired_quota_child_absent(&store, &control, &guard).await;
        set.disks.write().await[1] = Some(disk);
        assert!(matches!(unavailable, Err(StorageError::DiskNotFound)), "{unavailable:?}");

        assert!(guard.release());
        assert!(matches!(
            confirm_retired_quota_child_absent(&store, &control, &guard).await,
            Err(StorageError::SlowDown)
        ));
        let guard = lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("new ledger writer");
        crate::config::com::save_config(Arc::clone(&store.pools[1]), &control, b"{}".to_vec())
            .await
            .expect("seed only the other pool");
        assert!(matches!(
            confirm_retired_quota_child_absent(&store, &control, &guard).await,
            Err(StorageError::SlowDown)
        ));
        assert_eq!(
            read_config_no_lock(Arc::clone(&store.pools[1]), &control)
                .await
                .expect("preserved control"),
            b"{}"
        );
    }

    #[tokio::test]
    #[serial]
    async fn cleanup_retired_bucket_ledger_removes_v2_allocator_and_shard_objects() {
        let (_dirs, job) = sharded_reconciliation_fixture(128).await;
        let store = Arc::clone(&job.store);
        let bucket = job.bucket.clone();
        let old_incarnation = job.bucket_incarnation;
        let revision1 = job.quota_revision;
        let revision2 = revision1 + time::Duration::seconds(1);

        let opts = ObjectOptions::default();
        put_test_object(&job, "seed-a", 32, &opts).await.expect("seed shard a");
        put_test_object(&job, "seed-b", 32, &opts).await.expect("seed shard b");

        let base = ledger_object(&bucket);
        let alloc1 = allocator_object(&base, old_incarnation, revision1);
        let shard1_a = shard_object(&base, shard_index("seed-a"), old_incarnation, revision1);
        let shard1_b = shard_object(&base, shard_index("seed-b"), old_incarnation, revision1);

        // Also seed a second revision under the retiring incarnation and an active sibling incarnation.
        let alloc2 = allocator_object(&base, old_incarnation, revision2);
        let shard2 = shard_object(&base, shard_index("seed-a"), old_incarnation, revision2);
        let other_incarnation = Uuid::new_v4();
        let other_alloc = allocator_object(&base, other_incarnation, revision1);
        let other_shard = shard_object(&base, shard_index("seed-a"), other_incarnation, revision1);
        for extra in [&alloc2, &shard2, &other_alloc, &other_shard] {
            crate::config::com::save_config(Arc::clone(&store), extra, b"{}".to_vec())
                .await
                .expect("seed extra v2 object");
        }

        // Verify V2 objects exist before cleanup.
        for path in [&alloc1, &shard1_a, &shard1_b, &alloc2, &shard2, &other_alloc, &other_shard] {
            read_config_no_lock(Arc::clone(&store), path)
                .await
                .unwrap_or_else(|err| panic!("expected v2 ledger object {path} before cleanup: {err:?}"));
        }

        crate::bucket::retirement::commit_retirement(Arc::clone(&store), &bucket, old_incarnation, &ObjectOptions::default())
            .await
            .expect("commit retirement proof");
        cleanup_retired_bucket_ledger(Arc::clone(&store), &bucket, old_incarnation)
            .await
            .expect("cleanup retired bucket ledger should succeed");

        for retired_path in [&alloc1, &shard1_a, &shard1_b, &alloc2, &shard2] {
            assert!(
                matches!(
                    read_config_no_lock(Arc::clone(&store), retired_path).await,
                    Err(StorageError::ConfigNotFound)
                ),
                "retired v2 ledger object must be deleted: {retired_path}"
            );
        }
        for active_path in [&other_alloc, &other_shard] {
            read_config_no_lock(Arc::clone(&store), active_path)
                .await
                .unwrap_or_else(|err| panic!("active incarnation v2 object {active_path} must remain intact: {err:?}"));
        }
    }
}
