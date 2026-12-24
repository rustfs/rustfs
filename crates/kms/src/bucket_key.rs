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

//! Process-local Vault bucket-key reuse, owned by the active KMS manager.

use crate::config::KmsBackend;
use crate::encryption::dek::DataKeyEnvelope;
use crate::error::{KmsError, Result};
use crate::service::{DataKey, ObjectEncryptionService, request_encryption_context};
use crate::types::{ObjectEncryptionContext, RewrapDataKeyResponse};
use moka::future::Cache;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::Instant;

const BUCKET_KEY_TTL: Duration = Duration::from_secs(60);
const MAX_BUCKET_KEYS: u64 = 1024;
const MAX_WRAPS: u64 = 1 << 20;
const ENV_WRITE_REUSE: &str = "RUSTFS_KMS_BUCKET_KEY_WRITE_REUSE";

#[derive(Clone, Hash, PartialEq, Eq)]
struct Scope {
    generation: u64,
    key_id: String,
    requester: Option<String>,
    context: BTreeMap<String, String>,
}

struct BucketKey {
    data_key: DataKey,
    wrapped: Vec<u8>,
    wraps: AtomicU64,
}

impl BucketKey {
    fn reserve_nonce(&self) -> Option<[u8; 12]> {
        reserve_nonce(&self.wraps)
    }
}

fn reserve_nonce(wraps: &AtomicU64) -> Option<[u8; 12]> {
    let sequence = wraps
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| (n < MAX_WRAPS).then(|| n + 1))
        .ok()?;
    let mut nonce = [0; 12];
    nonce[4..].copy_from_slice(&sequence.to_be_bytes());
    Some(nonce)
}

type WriteSlot = Arc<OnceCell<Result<BucketKey>>>;
type ReservedWriteKey = (DataKey, Vec<u8>, [u8; 12]);

struct BucketKeyWrite {
    data_key: DataKey,
    wrapped: Vec<u8>,
    nonce: [u8; 12],
}

struct WriteCandidate {
    wrapped: Vec<u8>,
    wraps: AtomicU64,
}

impl WriteCandidate {
    fn new(wrapped: Vec<u8>) -> Self {
        Self {
            wrapped,
            wraps: AtomicU64::new(0),
        }
    }

    fn has_wrap_budget(&self) -> bool {
        self.wraps.load(Ordering::Relaxed) < MAX_WRAPS
    }
}

struct OpenWriteKey {
    candidate: Arc<WriteCandidate>,
    data_key: DataKey,
    validated_at: Instant,
}

impl OpenWriteKey {
    fn new(candidate: Arc<WriteCandidate>, data_key: DataKey, validated_at: Instant) -> Self {
        Self {
            candidate,
            data_key,
            validated_at,
        }
    }

    fn is_validated(&self) -> bool {
        self.validated_at.elapsed() < BUCKET_KEY_TTL
    }

    fn can_reserve(&self) -> bool {
        self.candidate.has_wrap_budget() && self.is_validated()
    }
}

type OpenWriteResult = Arc<Result<Option<OpenWriteKey>>>;

struct RetainedWrites {
    candidates: Cache<Scope, Arc<WriteCandidate>>,
    opened: Cache<Scope, OpenWriteResult>,
}

impl RetainedWrites {
    fn new() -> Self {
        Self {
            candidates: Cache::builder().max_capacity(MAX_BUCKET_KEYS).build(),
            opened: Cache::builder()
                .max_capacity(MAX_BUCKET_KEYS)
                .time_to_live(BUCKET_KEY_TTL)
                .build(),
        }
    }

    async fn reserve<F>(
        &self,
        scope: &Scope,
        generation: &AtomicU64,
        refresh: impl Fn(Option<Arc<WriteCandidate>>) -> F + Send + Sync,
    ) -> Result<BucketKeyWrite>
    where
        F: Future<Output = Result<OpenWriteKey>> + Send,
    {
        if let Some(reservation) = self.try_reserve(scope, generation, &refresh).await? {
            return Ok(reservation);
        }
        let current = Scope {
            generation: generation.load(Ordering::Acquire),
            ..scope.clone()
        };
        self.try_reserve(&current, generation, &refresh)
            .await?
            .ok_or_else(|| KmsError::backend_error("SSE-KMS bucket key cache invalidated again during write"))
    }

    // None is reserved for invalidation; backend errors must not trigger a retry.
    async fn try_reserve<F>(
        &self,
        scope: &Scope,
        generation: &AtomicU64,
        refresh: &(impl Fn(Option<Arc<WriteCandidate>>) -> F + Send + Sync),
    ) -> Result<Option<BucketKeyWrite>>
    where
        F: Future<Output = Result<OpenWriteKey>> + Send,
    {
        let mut prior = None;
        for _ in 0..2 {
            if scope.generation != generation.load(Ordering::Acquire) {
                return Ok(None);
            }
            // Moka coalesces the initializer without a cache entry, so Vault
            // latency cannot use up the completed entry's TTL.
            let result = self
                .opened
                .entry_by_ref(scope)
                .or_insert_with_if(async { Arc::new(self.refresh_opened(scope, generation, refresh).await) }, |cached| {
                    match &prior {
                        Some(prior) => Arc::ptr_eq(cached, prior),
                        None => !matches!(cached.as_ref(), Ok(Some(opened)) if opened.can_reserve()),
                    }
                })
                .await
                .into_value();
            let Some(opened) = result.as_ref().as_ref().map_err(Clone::clone)? else {
                return Ok(None);
            };
            if scope.generation != generation.load(Ordering::Acquire) {
                return Ok(None);
            }
            if opened.is_validated()
                && let Some(nonce) = reserve_nonce(&opened.candidate.wraps)
            {
                if scope.generation != generation.load(Ordering::Acquire) {
                    return Ok(None);
                }
                if opened.is_validated() {
                    return Ok(Some(BucketKeyWrite {
                        data_key: opened.data_key.clone(),
                        wrapped: opened.candidate.wrapped.clone(),
                        nonce,
                    }));
                }
            }
            prior = Some(result);
        }
        Err(KmsError::backend_error("SSE-KMS bucket key write reservation expired or exhausted"))
    }

    async fn refresh_opened<F>(
        &self,
        scope: &Scope,
        generation: &AtomicU64,
        refresh: &(impl Fn(Option<Arc<WriteCandidate>>) -> F + Send + Sync),
    ) -> Result<Option<OpenWriteKey>>
    where
        F: Future<Output = Result<OpenWriteKey>> + Send,
    {
        let previous = self.candidates.get(scope).await;
        if scope.generation != generation.load(Ordering::Acquire) {
            return Ok(None);
        }
        let previous = previous.filter(|key| key.has_wrap_budget());
        let opened = refresh(previous.clone()).await?;
        if scope.generation != generation.load(Ordering::Acquire) {
            return Ok(None);
        }
        // Reopening an evicted candidate must not re-admit it. In-flight
        // holders still share its nonce counter until their reservations finish.
        if !previous
            .as_ref()
            .is_some_and(|previous| Arc::ptr_eq(previous, &opened.candidate))
        {
            self.candidates.insert(scope.clone(), opened.candidate.clone()).await;
        }
        if scope.generation != generation.load(Ordering::Acquire) {
            return Ok(None);
        }
        Ok(Some(opened))
    }
}

pub(crate) struct BucketKeyCache {
    writes: Cache<Scope, WriteSlot>,
    retained_writes: Option<RetainedWrites>,
    reads: Cache<(Scope, Vec<u8>), DataKey>,
    generation: AtomicU64,
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct RewrapScope {
    generation: u64,
    context: BTreeMap<String, String>,
    wrapped: Vec<u8>,
}

/// A bounded, short-lived memo for one bulk rekey sweep. Only wrapped keys
/// are stored, never a plaintext bucket or object key.
pub struct BucketKeyRewrapCache {
    owner: Weak<BucketKeyCache>,
    responses: Cache<RewrapScope, RewrapDataKeyResponse>,
}

impl Default for BucketKeyRewrapCache {
    fn default() -> Self {
        Self {
            owner: Weak::new(),
            responses: Cache::builder()
                .max_capacity(MAX_BUCKET_KEYS)
                .time_to_live(BUCKET_KEY_TTL)
                .build(),
        }
    }
}

impl BucketKeyCache {
    pub(crate) fn new() -> Self {
        Self::with_write_reuse(rustfs_utils::get_env_bool(ENV_WRITE_REUSE, false))
    }

    pub(crate) fn with_write_reuse(enabled: bool) -> Self {
        Self {
            writes: Cache::builder()
                .max_capacity(MAX_BUCKET_KEYS)
                .time_to_live(BUCKET_KEY_TTL)
                .build(),
            retained_writes: enabled.then(RetainedWrites::new),
            reads: Cache::builder()
                .max_capacity(MAX_BUCKET_KEYS)
                .time_to_live(BUCKET_KEY_TTL)
                .build(),
            generation: AtomicU64::new(0),
        }
    }

    #[cfg(all(test, feature = "vault"))]
    pub(crate) fn drop_open_write_material(&self) {
        if let Some(writes) = &self.retained_writes {
            writes.opened.invalidate_all();
        }
    }

    #[cfg(all(test, feature = "vault"))]
    pub(crate) fn expire_legacy_write_material(&self) {
        self.writes.invalidate_all();
    }

    pub(crate) fn invalidate(&self) {
        // A miss already fetching a key cannot publish to the new generation.
        self.generation.fetch_add(1, Ordering::AcqRel);
        self.writes.invalidate_all();
        if let Some(writes) = &self.retained_writes {
            writes.candidates.invalidate_all();
            writes.opened.invalidate_all();
        }
        self.reads.invalidate_all();
    }

    fn scope(&self, key_id: &str, requester: Option<&str>, context: &ObjectEncryptionContext) -> Scope {
        Scope {
            generation: self.generation.load(Ordering::Acquire),
            key_id: key_id.to_owned(),
            requester: requester.map(str::to_owned),
            context: request_encryption_context(context).into_iter().collect(),
        }
    }

    async fn write_slot(&self, scope: &Scope, replace: impl FnMut(&WriteSlot) -> bool + Send) -> WriteSlot {
        self.writes
            .entry_by_ref(scope)
            .or_insert_with_if(async { Arc::new(OnceCell::new()) }, replace)
            .await
            .into_value()
    }

    async fn reserve_write_key<F>(&self, scope: &Scope, generate: impl Fn() -> F + Send + Sync) -> Result<ReservedWriteKey>
    where
        F: Future<Output = Result<BucketKey>> + Send,
    {
        if let Some(reservation) = self.try_reserve_write_key(scope, &generate).await? {
            return Ok(reservation);
        }

        let fresh_scope = Scope {
            generation: self.generation.load(Ordering::Acquire),
            ..scope.clone()
        };
        self.try_reserve_write_key(&fresh_scope, &generate)
            .await?
            .ok_or_else(|| KmsError::backend_error("SSE-KMS bucket key cache invalidated again during write"))
    }

    // Only a generation change while selecting or reserving a key returns
    // None. A failed Vault operation must not trigger a cache retry.
    async fn try_reserve_write_key<F>(
        &self,
        scope: &Scope,
        generate: &(impl Fn() -> F + Send + Sync),
    ) -> Result<Option<ReservedWriteKey>>
    where
        F: Future<Output = Result<BucketKey>> + Send,
    {
        // Slot selection is atomic; Vault I/O happens outside the cache operation.
        // Share a failed initialization with its waiters, but replace it on the next lookup.
        let mut slot = self.write_slot(scope, |slot| slot.get().is_some_and(Result::is_err)).await;
        for attempt in 0..2 {
            if scope.generation != self.generation.load(Ordering::Acquire) {
                return Ok(None);
            }
            let key = slot.get_or_init(generate).await.as_ref().map_err(Clone::clone)?;
            let nonce = key.reserve_nonce();
            if scope.generation != self.generation.load(Ordering::Acquire) {
                return Ok(None);
            }
            if let Some(nonce) = nonce {
                return Ok(Some((key.data_key.clone(), key.wrapped.clone(), nonce)));
            }
            if attempt == 0 {
                slot = self.write_slot(scope, |current| Arc::ptr_eq(current, &slot)).await;
            }
        }
        Err(KmsError::backend_error("SSE-KMS replacement bucket key wrap budget exhausted"))
    }
}

impl ObjectEncryptionService {
    /// Whether this service supports SSE-KMS Bucket Keys.
    pub fn supports_bucket_keys(&self) -> bool {
        self.kms_manager.backend_kind() == KmsBackend::VaultTransit.as_str()
    }

    /// Rewrap the shared bucket key once within this sweep's reuse window.
    /// Reuse is limited to the current manager, cache generation, exact
    /// wrapped key and encryption context. Failed requests are never cached.
    ///
    /// # Errors
    /// Returns the KMS rewrap error, or an error if the backend is unsuitable
    /// or the manager invalidates its bucket keys during the operation.
    pub async fn rewrap_bucket_key(
        &self,
        wrapped: &[u8],
        context: &ObjectEncryptionContext,
        cache: &mut BucketKeyRewrapCache,
    ) -> Result<RewrapDataKeyResponse> {
        if !self.supports_bucket_keys() {
            return Err(KmsError::invalid_operation("Bucket Keys require Vault Transit"));
        }
        let owner = self.kms_manager.bucket_keys();
        if !std::ptr::eq(cache.owner.as_ptr(), Arc::as_ptr(owner)) {
            cache.responses.invalidate_all();
            cache.owner = Arc::downgrade(owner);
        }
        let scope = RewrapScope {
            generation: owner.generation.load(Ordering::Acquire),
            context: request_encryption_context(context).into_iter().collect(),
            wrapped: wrapped.to_vec(),
        };
        let (response, fresh) = match cache.responses.get(&scope).await {
            Some(response) => (response, false),
            None => (self.rewrap_data_key(wrapped, context).await?, true),
        };
        if scope.generation != owner.generation.load(Ordering::Acquire) {
            return Err(KmsError::backend_error("SSE-KMS bucket key cache invalidated during rewrap"));
        }
        if fresh {
            cache.responses.insert(scope, response.clone()).await;
        }
        Ok(response)
    }

    /// Reuse a Vault-wrapped wrapping key for authorized writes in this scope.
    /// The returned nonce is reserved exactly once for this key; a write key
    /// is never restored from object metadata after restart or eviction.
    ///
    /// # Errors
    /// Returns a KMS error if this backend does not support Bucket Keys, the
    /// bucket key cannot be generated, the cache is invalidated again after one retry,
    /// or the replacement key also exhausted its nonce budget.
    pub async fn bucket_key_for_write(
        &self,
        key_id: &str,
        requester: Option<&str>,
        context: &ObjectEncryptionContext,
    ) -> Result<(DataKey, Vec<u8>, [u8; 12])> {
        if !self.supports_bucket_keys() {
            return Err(KmsError::invalid_operation("Bucket Keys require Vault Transit"));
        }
        let cache = self.kms_manager.bucket_keys();
        let scope = cache.scope(key_id, requester, context);
        let key_id = Some(key_id.to_owned());
        if let Some(writes) = &cache.retained_writes
            && requester.is_some_and(|account| !account.is_empty())
        {
            let key_id = &key_id;
            let write = writes
                .reserve(&scope, &cache.generation, |previous| async move {
                    // Match the existing write permission check and obtain the version
                    // Vault uses for new writes, not just a successful decrypt.
                    let (fresh, wrapped) = self.create_data_key(key_id, context).await?;
                    // A fallback keeps the fresh key's own validation time.
                    let fresh_validated_at = Instant::now();
                    #[cfg(feature = "vault")]
                    if let Some(previous) = previous.filter(|key| {
                        key.has_wrap_budget() && crate::backends::vault_transit::same_write_version(&key.wrapped, &wrapped)
                    }) && let Ok(data_key) = self.reopen_bucket_key(&previous.wrapped, context).await
                        && previous.has_wrap_budget()
                    {
                        return Ok(OpenWriteKey::new(previous, data_key, Instant::now()));
                    }
                    #[cfg(not(feature = "vault"))]
                    let _ = previous;
                    Ok(OpenWriteKey::new(Arc::new(WriteCandidate::new(wrapped)), fresh, fresh_validated_at))
                })
                .await?;
            return Ok((write.data_key, write.wrapped, write.nonce));
        }
        cache
            .reserve_write_key(&scope, || async {
                let (data_key, wrapped) = self.create_data_key(&key_id, context).await?;
                Ok(BucketKey {
                    data_key,
                    wrapped,
                    wraps: AtomicU64::new(0),
                })
            })
            .await
    }

    /// Open a Vault-wrapped bucket key after the caller has authorized the
    /// request. Read cache entries are independent of write cache entries.
    ///
    /// # Errors
    /// Returns a KMS error if the backend is unsupported, the envelope does not
    /// name the authorized key, or Vault rejects the unwrap.
    pub async fn bucket_key_for_read(
        &self,
        key_id: &str,
        requester: Option<&str>,
        wrapped: &[u8],
        context: &ObjectEncryptionContext,
    ) -> Result<DataKey> {
        if !self.supports_bucket_keys() {
            return Err(KmsError::invalid_operation("Bucket Keys require Vault Transit"));
        }
        let open = async {
            let envelope: DataKeyEnvelope = serde_json::from_slice(wrapped)
                .map_err(|_| KmsError::cryptographic_error("bucket-key", "invalid bucket key envelope"))?;
            if envelope.master_key_id != key_id || envelope.encryption_context != request_encryption_context(context) {
                return Err(KmsError::cryptographic_error(
                    "bucket-key",
                    "bucket key envelope does not match the authorized key and context",
                ));
            }
            self.decrypt_data_key(wrapped, context).await
        };
        // Readers that cannot carry the request identity must not use a
        // shared read cache (e.g. internal I/O and multipart session recovery).
        let Some(requester) = requester.filter(|account| !account.is_empty()) else {
            return open.await;
        };
        let cache = self.kms_manager.bucket_keys();
        let cache_key = (cache.scope(key_id, Some(requester), context), wrapped.to_vec());
        cache
            .reads
            .try_get_with(cache_key, open)
            .await
            .map_err(|error| (*error).clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn fixture_key(id: u8, wraps: u64) -> BucketKey {
        BucketKey {
            data_key: DataKey {
                plaintext_key: [id; 32],
                nonce: [0; 12],
            },
            wrapped: vec![id],
            wraps: AtomicU64::new(wraps),
        }
    }

    fn fixture_write_scope() -> Scope {
        BucketKeyCache::with_write_reuse(false).scope(
            "test-key",
            Some("test-writer"),
            &ObjectEncryptionContext::new("test-bucket".into(), String::new()),
        )
    }

    fn fixture_opened_key(id: u8, candidate: Option<Arc<WriteCandidate>>) -> OpenWriteKey {
        let fixture = fixture_key(id, 0);
        OpenWriteKey::new(
            candidate.unwrap_or_else(|| Arc::new(WriteCandidate::new(fixture.wrapped))),
            fixture.data_key,
            Instant::now(),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn retained_bucket_key_slow_refresh_shares_key_and_starts_ttl_at_validation() {
        let writes = RetainedWrites::new();
        let scope = fixture_write_scope();
        let generation = AtomicU64::new(0);
        let calls = AtomicUsize::new(0);
        let started = tokio::sync::Notify::new();
        let finish = tokio::sync::Notify::new();
        let refresh = |_| {
            let call = calls.fetch_add(1, Ordering::Relaxed);
            let (started, finish) = (&started, &finish);
            async move {
                if call == 0 {
                    started.notify_one();
                    finish.notified().await;
                }
                Ok(fixture_opened_key(1, None))
            }
        };

        let (one, two) = tokio::join!(writes.reserve(&scope, &generation, refresh), async {
            started.notified().await;
            tokio::time::advance(BUCKET_KEY_TTL + Duration::from_secs(1)).await;
            assert!(
                writes.opened.get(&scope).await.is_none(),
                "an in-flight refresh must not start the cache entry's TTL"
            );
            let mut late = Box::pin(writes.reserve(&scope, &generation, refresh));
            std::future::poll_fn(|cx| {
                assert!(late.as_mut().poll(cx).is_pending());
                std::task::Poll::Ready(())
            })
            .await;
            assert_eq!(calls.load(Ordering::Relaxed), 1, "late write joins the in-flight refresh");
            finish.notify_one();
            late.await
        });
        let one = one.expect("a slow successful refresh must return a write reservation");
        let two = two.expect("the waiter's reservation must also succeed");
        assert_eq!(one.wrapped, two.wrapped);
        assert_ne!(one.nonce, two.nonce);
        assert_eq!(calls.load(Ordering::Relaxed), 1, "both writes share the successful refresh");

        tokio::time::advance(BUCKET_KEY_TTL - Duration::from_secs(1)).await;
        writes
            .reserve(&scope, &generation, refresh)
            .await
            .expect("reuse still-valid material");
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        writes
            .reserve(&scope, &generation, refresh)
            .await
            .expect("refresh at the fixed deadline");
        assert_eq!(calls.load(Ordering::Relaxed), 2, "a cache hit must not extend validation");
    }

    #[tokio::test(start_paused = true)]
    async fn retained_bucket_key_reuses_the_same_parent_across_write_gaps() {
        let writes = RetainedWrites::new();
        let scope = fixture_write_scope();
        let generation = AtomicU64::new(0);
        let mut nonces = Vec::new();
        for gap_minutes in [0, 5, 30, 24 * 60] {
            tokio::time::advance(Duration::from_secs(gap_minutes * 60)).await;
            let reservation = writes
                .reserve(&scope, &generation, |previous| async move {
                    assert_eq!(previous.is_some(), gap_minutes != 0);
                    Ok(fixture_opened_key(1, previous))
                })
                .await
                .expect("reserve after this gap");
            assert_eq!(reservation.wrapped, [1]);
            assert!(!nonces.contains(&reservation.nonce));
            nonces.push(reservation.nonce);
        }
    }

    #[tokio::test]
    async fn retained_bucket_key_refresh_can_outlive_mokas_ttl() {
        let ttl = Duration::from_millis(20);
        let writes = RetainedWrites {
            opened: Cache::builder().max_capacity(MAX_BUCKET_KEYS).time_to_live(ttl).build(),
            ..RetainedWrites::new()
        };
        let scope = fixture_write_scope();
        let generation = AtomicU64::new(0);
        let calls = AtomicUsize::new(0);
        let started = tokio::sync::Notify::new();
        let finish = tokio::sync::Notify::new();
        let refresh = |_| async {
            if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                started.notify_one();
                finish.notified().await;
            }
            Ok(fixture_opened_key(1, None))
        };
        let (first, late) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(writes.reserve(&scope, &generation, refresh), async {
                started.notified().await;
                // This clock is not paused: even Moka's own TTL has elapsed.
                tokio::time::sleep(ttl * 2).await;
                let mut late = Box::pin(writes.reserve(&scope, &generation, refresh));
                std::future::poll_fn(|cx| {
                    assert!(late.as_mut().poll(cx).is_pending());
                    std::task::Poll::Ready(())
                })
                .await;
                finish.notify_one();
                late.await
            })
        })
        .await
        .expect("both reservations must finish");
        let first = first.expect("initial reservation");
        let late = late.expect("late reservation");
        assert_eq!(first.wrapped, late.wrapped);
        assert_ne!(first.nonce, late.nonce);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn retained_bucket_key_rolls_over_when_its_wrap_budget_is_exhausted() {
        let writes = RetainedWrites::new();
        let scope = fixture_write_scope();
        let generation = AtomicU64::new(0);
        writes
            .reserve(&scope, &generation, |_| async { Ok(fixture_opened_key(1, None)) })
            .await
            .expect("reserve the initial key");
        let candidate = writes.candidates.get(&scope).await.expect("retained candidate");
        candidate.wraps.store(MAX_WRAPS - 1, Ordering::Relaxed);

        let last = writes
            .reserve(&scope, &generation, |_| async { panic!("the old key has one wrap left") })
            .await
            .expect("reserve the last wrap for the old key");
        assert_eq!(last.wrapped, [1]);
        assert_eq!(last.nonce[4..], (MAX_WRAPS - 1).to_be_bytes());

        tokio::time::advance(BUCKET_KEY_TTL).await;
        let calls = AtomicUsize::new(0);
        let refresh = |previous: Option<Arc<WriteCandidate>>| {
            assert!(previous.is_none(), "an exhausted key must not be reopened");
            calls.fetch_add(1, Ordering::Relaxed);
            async { Ok(fixture_opened_key(2, None)) }
        };
        let (one, two) = tokio::join!(writes.reserve(&scope, &generation, refresh), writes.reserve(&scope, &generation, refresh));
        let one = one.expect("first write after rollover");
        let two = two.expect("second write after rollover");
        assert_eq!(one.wrapped, [2]);
        assert_eq!(two.wrapped, one.wrapped);
        assert_ne!(one.nonce, two.nonce);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn retained_bucket_key_retries_refresh_invalidation_once_in_the_current_generation() {
        for invalidate_again in [false, true] {
            let writes = RetainedWrites::new();
            let scope = fixture_write_scope();
            let generation = AtomicU64::new(0);
            let calls = AtomicUsize::new(0);
            let result = writes
                .reserve(&scope, &generation, |previous| {
                    let call = calls.fetch_add(1, Ordering::Relaxed);
                    if call == 0 || invalidate_again {
                        generation.fetch_add(1, Ordering::Release);
                    }
                    async move {
                        assert!(previous.is_none(), "the prior generation must not supply a candidate");
                        Ok(fixture_opened_key(if call == 0 { 1 } else { 2 }, None))
                    }
                })
                .await;
            if invalidate_again {
                assert!(matches!(result, Err(KmsError::BackendError { .. })));
            } else {
                let reservation = result.expect("the new generation must be able to write");
                assert_eq!(reservation.wrapped, [2]);
                assert_eq!(reservation.nonce, [0; 12]);
            }
            assert_eq!(calls.load(Ordering::Relaxed), 2);
            assert!(
                writes.candidates.get(&scope).await.is_none(),
                "the old generation must not publish a candidate"
            );
        }
    }

    #[tokio::test]
    async fn retained_bucket_key_completes_in_flight_write_without_readmitting_an_evicted_candidate() {
        let writes = RetainedWrites::new();
        let scope = fixture_write_scope();
        let generation = AtomicU64::new(0);
        let first = writes
            .reserve(&scope, &generation, |_| async move { Ok(fixture_opened_key(1, None)) })
            .await
            .expect("initial write");
        writes.opened.invalidate(&scope).await;
        let writes_ref = &writes;
        let scope_ref = &scope;
        let next = writes
            .reserve(&scope, &generation, |previous| async move {
                let previous = previous.expect("retained candidate");
                writes_ref.candidates.invalidate(scope_ref).await;
                Ok(fixture_opened_key(1, Some(previous)))
            })
            .await
            .expect("an eviction must not fail an already validated write");
        assert_eq!(first.wrapped, next.wrapped);
        assert_ne!(first.nonce, next.nonce);
        assert!(writes.candidates.get(&scope).await.is_none());
        writes.opened.invalidate(&scope).await;
        let fresh = writes
            .reserve(&scope, &generation, |previous| async move {
                assert!(previous.is_none(), "evicted candidate must not be restored");
                Ok(fixture_opened_key(2, None))
            })
            .await
            .expect("a later write can create a fresh candidate");
        assert_eq!(fresh.wrapped, [2]);
    }

    #[tokio::test]
    async fn retained_bucket_key_waiters_share_backend_failure_and_later_write_can_retry() {
        let writes = RetainedWrites::new();
        let scope = fixture_write_scope();
        let generation = AtomicU64::new(0);
        let calls = AtomicUsize::new(0);
        let started = tokio::sync::Notify::new();
        let finish = tokio::sync::Notify::new();
        let refresh = |_| async {
            if calls.fetch_add(1, Ordering::Relaxed) == 0 {
                started.notify_one();
                finish.notified().await;
            }
            Err(KmsError::backend_error("fixture Vault unavailable"))
        };
        let (first, waiting) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(writes.reserve(&scope, &generation, refresh), async {
                started.notified().await;
                let mut waiting: Vec<_> = (0..49)
                    .map(|_| Box::pin(writes.reserve(&scope, &generation, refresh)))
                    .collect();
                std::future::poll_fn(|cx| {
                    for request in &mut waiting {
                        assert!(request.as_mut().poll(cx).is_pending());
                    }
                    std::task::Poll::Ready(())
                })
                .await;
                finish.notify_one();
                let mut results = Vec::new();
                for request in waiting {
                    results.push(request.await);
                }
                results
            })
        })
        .await
        .expect("all writes must finish after the shared refresh");
        for result in std::iter::once(first).chain(waiting) {
            assert!(matches!(result, Err(KmsError::BackendError { message }) if message == "fixture Vault unavailable"));
        }
        assert_eq!(calls.load(Ordering::Relaxed), 1, "50 waiters must not serialize 50 Vault requests");
        let recovered = writes
            .reserve(&scope, &generation, |_| async move { Ok(fixture_opened_key(2, None)) })
            .await
            .expect("a later write can refresh after the failed cohort");
        assert_eq!(recovered.wrapped, [2]);
    }

    #[tokio::test]
    async fn exhausted_write_key_rolls_over_once_and_stale_slot_cannot_replace_successor() {
        let cache = BucketKeyCache::new();
        let context = ObjectEncryptionContext::new("test-bucket".to_owned(), String::new());
        let scope = cache.scope("test-key", Some("test-user"), &context);
        let old = cache.write_slot(&scope, |_| false).await;
        old.get_or_init(async || Ok(fixture_key(1, MAX_WRAPS - 1)))
            .await
            .as_ref()
            .expect("seeded old key");
        let calls = AtomicUsize::new(0);
        let generate = || async {
            calls.fetch_add(1, Ordering::Relaxed);
            // Yield so other requests can also contend for the successor.
            tokio::task::yield_now().await;
            Ok(fixture_key(2, 0))
        };

        let (_, last_wrapped, last_nonce) = cache
            .reserve_write_key(&scope, generate)
            .await
            .expect("last nonce under old key");
        let (one, two) = tokio::join!(cache.reserve_write_key(&scope, generate), cache.reserve_write_key(&scope, generate),);
        let (_, wrapped_one, nonce_one) = one.expect("first write after rollover");
        let (_, wrapped_two, nonce_two) = two.expect("second write after rollover");
        assert_eq!(last_wrapped, [1]);
        assert_eq!(&last_nonce[4..], &(MAX_WRAPS - 1).to_be_bytes());
        assert_eq!(wrapped_one, [2]);
        assert_eq!(wrapped_two, wrapped_one);
        assert_ne!(nonce_one, nonce_two);
        let successor = cache.write_slot(&scope, |_| false).await;
        let after_stale_rollover = cache.write_slot(&scope, |current| Arc::ptr_eq(current, &old)).await;
        assert!(Arc::ptr_eq(&successor, &after_stale_rollover));
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn invalidation_during_rollover_retries_with_a_fresh_generation() {
        let cache = BucketKeyCache::new();
        let context = ObjectEncryptionContext::new("test-bucket".to_owned(), String::new());
        let scope = cache.scope("test-key", Some("test-user"), &context);
        let old = cache.write_slot(&scope, |_| false).await;
        old.get_or_init(async || Ok(fixture_key(1, MAX_WRAPS)))
            .await
            .as_ref()
            .expect("seeded exhausted key");
        let calls = AtomicUsize::new(0);
        let (_, wrapped, nonce) = cache
            .reserve_write_key(&scope, || async {
                match calls.fetch_add(1, Ordering::Relaxed) {
                    0 => {
                        cache.invalidate();
                        Ok(fixture_key(2, 0))
                    }
                    1 => Ok(fixture_key(3, 0)),
                    _ => panic!("generation recovery must be bounded"),
                }
            })
            .await
            .expect("retry with a fresh key after invalidation");
        assert_eq!(wrapped, [3]);
        assert_eq!(nonce, [0; 12]);

        let fresh_scope = cache.scope("test-key", Some("test-user"), &context);
        let (_, cached, next_nonce) = cache
            .reserve_write_key(&fresh_scope, || async { panic!("the replacement must be shared") })
            .await
            .expect("reuse key from the new generation");
        assert_eq!(cached, wrapped);
        assert_ne!(next_nonce, nonce);
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn a_second_invalidation_fails_instead_of_retrying_again() {
        let cache = BucketKeyCache::new();
        let context = ObjectEncryptionContext::new("test-bucket".to_owned(), String::new());
        let scope = cache.scope("test-key", None, &context);
        let calls = AtomicUsize::new(0);
        let result = cache
            .reserve_write_key(&scope, || async {
                calls.fetch_add(1, Ordering::Relaxed);
                cache.invalidate();
                Ok(fixture_key(1, 0))
            })
            .await;
        assert!(matches!(result, Err(KmsError::BackendError { .. })));
        assert_eq!(calls.load(Ordering::Relaxed), 2);
    }

    #[tokio::test]
    async fn invalidation_retry_does_not_retry_a_backend_error() {
        for invalidates_first in [false, true] {
            let cache = BucketKeyCache::new();
            let context = ObjectEncryptionContext::new("test-bucket".to_owned(), String::new());
            let scope = cache.scope("test-key", None, &context);
            let calls = AtomicUsize::new(0);
            let result = cache
                .reserve_write_key(&scope, || async {
                    if calls.fetch_add(1, Ordering::Relaxed) == 0 && invalidates_first {
                        cache.invalidate();
                        return Ok(fixture_key(1, 0));
                    }
                    Err(KmsError::backend_error("fixture backend failure"))
                })
                .await;
            assert!(matches!(result, Err(KmsError::BackendError { message }) if message == "fixture backend failure"));
            assert_eq!(calls.load(Ordering::Relaxed), 1 + usize::from(invalidates_first));
        }
    }
}
