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
use crate::client::{ClientFactory, local::LocalClient};
use crate::types::LockType;
use crate::{GlobalLockManager, LockError, LockInfo, LockResponse, LockStats};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[tokio::test]
async fn borrowed_catalog_guard_requires_identical_write_backends() {
    let manager = Arc::new(GlobalLockManager::new());
    let local = NamespaceLock::with_local_manager("first".into(), manager.clone());
    assert!(local.shares_write_backend(&NamespaceLock::with_local_manager("second".into(), manager)));
    let unrelated = NamespaceLock::with_local_manager("first".into(), Arc::new(GlobalLockManager::new()));
    assert!(!local.shares_write_backend(&unrelated));

    let clients: Vec<Arc<dyn LockClient>> = vec![Arc::new(FailingClient), Arc::new(FailingClient)];
    let distributed = NamespaceLock::with_clients_and_quorum("first".into(), clients.clone(), 2);
    let reordered = vec![clients[1].clone(), clients[0].clone()];
    assert!(distributed.shares_write_backend(&NamespaceLock::with_clients_and_quorum("second".into(), reordered, 2)));
    let repeated = NamespaceLock::with_clients_and_quorum("second".into(), vec![clients[0].clone(), clients[0].clone()], 2);
    assert!(!distributed.shares_write_backend(&repeated));
    assert!(!repeated.shares_write_backend(&repeated));
    assert!(!distributed.shares_write_backend(&NamespaceLock::with_clients_and_quorum("first".into(), clients, 1)));
    assert!(!distributed.shares_write_backend(&local));
}

#[tokio::test]
async fn extending_a_local_write_rejects_only_the_held_key_and_manager() {
    let key = ObjectKey::new("bucket", "object");
    let manager = || Arc::new(GlobalLockManager::Enabled(Arc::new(crate::FastObjectLockManager::new())));
    let wrapper = |manager| {
        NamespaceLockWrapper::new(NamespaceLock::with_local_manager("local".into(), manager), key.clone(), "writer".into())
    };
    let original = wrapper(manager());
    let other = wrapper(manager());
    let timeout = Duration::from_secs(10);
    let held = [Arc::new(original.get_write_lock(timeout).await.unwrap())];
    let result = tokio::time::timeout(Duration::from_millis(200), original.get_write_lock_extending(timeout, &held))
        .await
        .unwrap();
    assert!(matches!(result, Err(LockError::AlreadyLocked { .. })));
    assert!(other.get_write_lock_extending(timeout, &held).await.is_ok());
}

#[derive(Debug, Default)]
struct FailingClient;

#[async_trait::async_trait]
impl crate::client::LockClient for FailingClient {
    async fn acquire_lock(&self, _request: &LockRequest) -> crate::Result<LockResponse> {
        Err(LockError::internal("simulated offline client"))
    }

    async fn release(&self, _lock_id: &LockId) -> crate::Result<bool> {
        Ok(false)
    }

    async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
        Ok(false)
    }

    async fn force_release(&self, _lock_id: &LockId) -> crate::Result<bool> {
        Ok(false)
    }

    async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
        Ok(None)
    }

    async fn get_stats(&self) -> crate::Result<LockStats> {
        Ok(LockStats::default())
    }

    async fn close(&self) -> crate::Result<()> {
        Ok(())
    }

    async fn is_online(&self) -> bool {
        false
    }

    async fn is_local(&self) -> bool {
        false
    }
}

#[derive(Debug)]
struct FailureResponseClient {
    error: &'static str,
}

#[async_trait::async_trait]
impl crate::client::LockClient for FailureResponseClient {
    async fn acquire_lock(&self, _request: &LockRequest) -> crate::Result<LockResponse> {
        Ok(LockResponse::failure(self.error, Duration::ZERO))
    }

    async fn release(&self, _lock_id: &LockId) -> crate::Result<bool> {
        Ok(false)
    }

    async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
        Ok(false)
    }

    async fn force_release(&self, _lock_id: &LockId) -> crate::Result<bool> {
        Ok(false)
    }

    async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
        Ok(None)
    }

    async fn get_stats(&self) -> crate::Result<LockStats> {
        Ok(LockStats::default())
    }

    async fn close(&self) -> crate::Result<()> {
        Ok(())
    }

    async fn is_online(&self) -> bool {
        true
    }

    async fn is_local(&self) -> bool {
        false
    }
}

#[derive(Debug)]
struct DelayedClient {
    inner: Arc<dyn crate::client::LockClient>,
    delay: Duration,
}

#[async_trait::async_trait]
impl crate::client::LockClient for DelayedClient {
    async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
        tokio::time::sleep(self.delay).await;
        self.inner.acquire_lock(request).await
    }

    async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.release(lock_id).await
    }

    async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.refresh(lock_id).await
    }

    async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.force_release(lock_id).await
    }

    async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
        self.inner.check_status(lock_id).await
    }

    async fn get_stats(&self) -> crate::Result<LockStats> {
        self.inner.get_stats().await
    }

    async fn close(&self) -> crate::Result<()> {
        self.inner.close().await
    }

    async fn is_online(&self) -> bool {
        self.inner.is_online().await
    }

    async fn is_local(&self) -> bool {
        self.inner.is_local().await
    }
}

#[derive(Debug)]
struct FlakyAcquireClient {
    inner: LocalClient,
    failed_acquires_remaining: AtomicUsize,
    acquire_attempts: AtomicUsize,
}

impl FlakyAcquireClient {
    fn new(manager: Arc<GlobalLockManager>, failed_acquires: usize) -> Self {
        Self {
            inner: LocalClient::with_manager(manager),
            failed_acquires_remaining: AtomicUsize::new(failed_acquires),
            acquire_attempts: AtomicUsize::new(0),
        }
    }

    fn acquire_attempts(&self) -> usize {
        self.acquire_attempts.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl crate::client::LockClient for FlakyAcquireClient {
    async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
        self.acquire_attempts.fetch_add(1, Ordering::SeqCst);
        if self
            .failed_acquires_remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            return Ok(LockResponse::failure("Lock acquisition timeout", request.acquire_timeout));
        }

        self.inner.acquire_lock(request).await
    }

    async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.release(lock_id).await
    }

    async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.refresh(lock_id).await
    }

    async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.force_release(lock_id).await
    }

    async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
        self.inner.check_status(lock_id).await
    }

    async fn get_stats(&self) -> crate::Result<LockStats> {
        self.inner.get_stats().await
    }

    async fn close(&self) -> crate::Result<()> {
        self.inner.close().await
    }

    async fn is_online(&self) -> bool {
        self.inner.is_online().await
    }

    async fn is_local(&self) -> bool {
        self.inner.is_local().await
    }
}

#[derive(Debug)]
struct ReaderBetweenRoundsClient {
    inner: Arc<LocalClient>,
    reader_tasks: Mutex<Vec<tokio::task::JoinHandle<()>>>,
    writer_timeouts: Mutex<Vec<Duration>>,
}

impl ReaderBetweenRoundsClient {
    fn new(manager: Arc<GlobalLockManager>) -> Self {
        Self {
            inner: Arc::new(LocalClient::with_manager(manager)),
            reader_tasks: Mutex::new(Vec::new()),
            writer_timeouts: Mutex::new(Vec::new()),
        }
    }

    async fn finish_readers(&self) {
        let tasks = std::mem::take(&mut *self.reader_tasks.lock().expect("reader task inventory"));
        for task in tasks {
            task.await.expect("each real reader must release its exact grant");
        }
    }
}

#[async_trait::async_trait]
impl crate::client::LockClient for ReaderBetweenRoundsClient {
    async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
        if request.lock_type == LockType::Exclusive {
            self.writer_timeouts
                .lock()
                .expect("writer timeout inventory")
                .push(request.acquire_timeout);
            // A new reader arrives while the distributed writer is between
            // peer rounds. The peer's real writer queue must outlive this reader.
            let reader = LockRequest::new(request.resource.clone(), LockType::Shared, "reader-between-rounds")
                .with_ttl(Duration::from_secs(30));
            assert!(self.inner.acquire_lock(&reader).await.expect("new real reader").success);
            let inner = Arc::clone(&self.inner);
            let task = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(1500)).await;
                assert!(inner.release(&reader.lock_id).await.expect("release real reader"));
            });
            self.reader_tasks.lock().expect("reader task inventory").push(task);
        }
        self.inner.acquire_lock(request).await
    }

    async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.release(lock_id).await
    }

    async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.refresh(lock_id).await
    }

    async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.force_release(lock_id).await
    }

    async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
        self.inner.check_status(lock_id).await
    }

    async fn get_stats(&self) -> crate::Result<LockStats> {
        self.inner.get_stats().await
    }

    async fn close(&self) -> crate::Result<()> {
        self.inner.close().await
    }

    async fn is_online(&self) -> bool {
        true
    }

    async fn is_local(&self) -> bool {
        true
    }
}

#[derive(Debug)]
struct FlakyReleaseClient {
    inner: LocalClient,
    failed_releases_remaining: AtomicUsize,
    release_attempts: AtomicUsize,
}

impl FlakyReleaseClient {
    fn new(manager: Arc<GlobalLockManager>, failed_releases: usize) -> Self {
        Self {
            inner: LocalClient::with_manager(manager),
            failed_releases_remaining: AtomicUsize::new(failed_releases),
            release_attempts: AtomicUsize::new(0),
        }
    }

    fn release_attempts(&self) -> usize {
        self.release_attempts.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl crate::client::LockClient for FlakyReleaseClient {
    async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
        self.inner.acquire_lock(request).await
    }

    async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.release_attempts.fetch_add(1, Ordering::SeqCst);
        if self
            .failed_releases_remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            return Ok(false);
        }

        self.inner.release(lock_id).await
    }

    async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.refresh(lock_id).await
    }

    async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
        self.inner.force_release(lock_id).await
    }

    async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
        self.inner.check_status(lock_id).await
    }

    async fn get_stats(&self) -> crate::Result<LockStats> {
        self.inner.get_stats().await
    }

    async fn close(&self) -> crate::Result<()> {
        self.inner.close().await
    }

    async fn is_online(&self) -> bool {
        true
    }

    async fn is_local(&self) -> bool {
        true
    }
}

fn create_test_object_key(bucket: &str, object: &str) -> ObjectKey {
    ObjectKey {
        bucket: Arc::from(bucket),
        object: Arc::from(object),
        version: None,
    }
}

#[tokio::test(start_paused = true)]
async fn distributed_publication_writer_survives_read_arrivals_between_peer_rounds() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let contended = managers[..2]
        .iter()
        .map(|manager| Arc::new(ReaderBetweenRoundsClient::new(Arc::clone(manager))))
        .collect::<Vec<_>>();
    let clients: Vec<Arc<dyn LockClient>> = vec![
        contended[0].clone(),
        contended[1].clone(),
        Arc::new(LocalClient::with_manager(Arc::clone(&managers[2]))),
    ];
    let lock = NamespaceLock::with_clients("publication-writer-progress".to_string(), clients);
    let resource = create_test_object_key("bucket", rustfs_common::table_catalog::TABLE_BUCKET_PUBLICATION_LOCK_PATH);
    let started = tokio::time::Instant::now();
    let writer = lock
        .get_write_lock(resource.clone(), "publication-writer", Duration::from_secs(5))
        .await;
    let elapsed = started.elapsed();
    let live_writer = writer.as_ref().is_ok_and(|guard| !guard.is_lock_lost());
    let failure = writer.as_ref().err().map(ToString::to_string);
    drop(writer);
    for peer in &contended {
        peer.finish_readers().await;
    }
    wait_until_all_managers_can_write(&managers, resource).await;

    assert!(
        live_writer,
        "the distributed writer must retain its queue position long enough for 1.5s readers: elapsed={elapsed:?}, failure={failure:?}"
    );
    assert!(elapsed < Duration::from_secs(5), "writer progress must fit the original caller budget");
    for peer in &contended {
        let timeouts = peer.writer_timeouts.lock().expect("writer timeout inventory");
        assert!(timeouts.len() >= 2, "the regression must reach a later contention round");
        assert_eq!(timeouts[0], Duration::from_secs(1), "the initial peer probe remains bounded");
        assert_eq!(
            timeouts[1],
            Duration::from_secs(2),
            "a contended writer must retain its queue position longer"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn distributed_namespace_shared_readers_exceed_255() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let clients = managers
        .iter()
        .map(|manager| Arc::new(LocalClient::with_manager(Arc::clone(manager))) as Arc<dyn LockClient>)
        .collect();
    let lock = NamespaceLock::with_clients("shared-reader-capacity".to_string(), clients);
    let resource = create_test_object_key(".rustfs.sys", "bucket-targets/bucket/transaction.lock");
    let mut guards = Vec::with_capacity(512);

    for reader in 0..512 {
        let guard = lock
            .get_read_lock(resource.clone(), &format!("reader-{reader}"), Duration::from_secs(1))
            .await
            .unwrap_or_else(|error| panic!("shared reader {reader} must reach quorum: {error}"));
        guards.push(guard);
    }
    assert_eq!(guards.len(), 512);
    assert!(guards.iter().all(|guard| !guard.is_lock_lost()));
    let contended_writer = lock
        .lock_guard(resource.clone(), "blocked-writer", Duration::from_millis(100), Duration::from_secs(30))
        .await
        .expect("writer contention must preserve the acquisition result");
    assert!(
        contended_writer.is_none(),
        "a writer must remain excluded while shared readers hold quorum"
    );

    drop(guards);
    wait_until_all_managers_can_write(&managers, resource.clone()).await;
    let _writer = lock
        .get_write_lock(resource, "writer-after-readers", Duration::from_secs(1))
        .await
        .expect("all reader grants must drain before the next writer acquires quorum");
}

async fn wait_until_all_managers_can_write(managers: &[Arc<GlobalLockManager>], resource: ObjectKey) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);

    loop {
        let mut guards = Vec::with_capacity(managers.len());
        let mut all_available = true;

        for (idx, manager) in managers.iter().enumerate() {
            let local_lock = NamespaceLock::with_local_manager(format!("probe-node-{idx}"), manager.clone());
            match local_lock
                .get_write_lock(resource.clone(), "probe-owner", Duration::from_millis(20))
                .await
            {
                Ok(guard) => guards.push(guard),
                Err(_) => {
                    all_available = false;
                    break;
                }
            }
        }

        drop(guards);

        if all_available {
            return;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "distributed lock was not released on all simulated nodes"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn test_namespace_lock_new() {
    let client = ClientFactory::create_local();
    let lock = NamespaceLock::new("test-namespace".to_string(), client);
    assert_eq!(lock.namespace(), "test-namespace");
}

#[tokio::test]
async fn test_namespace_lock_with_client() {
    let client = ClientFactory::create_local();
    let lock = NamespaceLock::with_client(client);
    assert_eq!(lock.namespace(), "default");
}

#[tokio::test]
async fn test_namespace_lock_with_local_manager() {
    let manager = Arc::new(GlobalLockManager::new());
    let lock = NamespaceLock::with_local_manager("local-ns".to_string(), manager);
    assert_eq!(lock.namespace(), "local-ns");
}

#[tokio::test]
async fn namespace_lock_preserves_shared_namespace_storage() {
    let namespace: Arc<str> = Arc::from("shared-namespace");
    let namespace_ptr = Arc::as_ptr(&namespace);
    let local = LocalLock::new_shared(namespace.clone(), Arc::new(GlobalLockManager::new()));

    assert_eq!(local.namespace(), namespace.as_ref());
    assert_eq!(local.namespace().as_ptr(), namespace_ptr.cast::<u8>());
}

#[tokio::test]
async fn test_namespace_lock_with_clients() {
    let clients = vec![ClientFactory::create_local(), ClientFactory::create_local()];
    let lock = NamespaceLock::with_clients("multi-client".to_string(), clients);
    assert_eq!(lock.namespace(), "multi-client");
}

#[tokio::test]
async fn test_lock_client_default_batch_acquire_and_release() {
    let manager = Arc::new(GlobalLockManager::new());
    let client = LocalClient::with_manager(manager);
    let requests = vec![
        LockRequest::new(create_test_object_key("bucket", "object-a"), LockType::Exclusive, "owner-a")
            .with_acquire_timeout(Duration::from_secs(1)),
        LockRequest::new(create_test_object_key("bucket", "object-b"), LockType::Exclusive, "owner-a")
            .with_acquire_timeout(Duration::from_secs(1)),
    ];

    let responses = client.acquire_locks_batch(&requests).await.unwrap();
    assert_eq!(responses.len(), requests.len());
    assert!(responses.iter().all(|response| response.success));

    let lock_ids = responses
        .iter()
        .map(|response| {
            response
                .lock_info
                .as_ref()
                .expect("successful batch acquire should return lock info")
                .id
                .clone()
        })
        .collect::<Vec<_>>();
    let released = client.release_locks_batch(&lock_ids).await.unwrap();

    assert_eq!(released, vec![true, true]);
}

#[tokio::test]
async fn test_local_client_uses_request_lock_id_for_release() {
    let manager = Arc::new(GlobalLockManager::new());
    let client = LocalClient::with_manager(manager);
    let resource = create_test_object_key("bucket", "object");
    let request = LockRequest::new(resource.clone(), LockType::Exclusive, "owner-a").with_acquire_timeout(Duration::from_secs(1));

    let response = client.acquire_lock(&request).await.unwrap();
    let lock_info = response.lock_info.expect("successful acquire should return lock info");
    assert_eq!(lock_info.id, request.lock_id);

    assert!(client.release(&request.lock_id).await.unwrap());

    let second_request = LockRequest::new(resource, LockType::Exclusive, "owner-b").with_acquire_timeout(Duration::from_secs(1));
    let second_response = client.acquire_lock(&second_request).await.unwrap();
    assert!(second_response.success);
}

#[tokio::test]
async fn test_namespace_lock_get_resource_key() {
    let client = ClientFactory::create_local();
    let lock = NamespaceLock::new("test-ns".to_string(), client);
    let resource = create_test_object_key("bucket", "object");
    let key = lock.get_resource_key(&resource);
    assert!(key.contains("test-ns"));
    assert!(key.contains("bucket"));
    assert!(key.contains("object"));
}

#[tokio::test]
async fn test_namespace_lock_acquire_guard_local() {
    let manager = Arc::new(GlobalLockManager::new());
    let lock = NamespaceLock::with_local_manager("test-local".to_string(), manager);
    let resource = create_test_object_key("bucket", "object");

    let request = LockRequest::new(resource.clone(), LockType::Exclusive, "owner1")
        .with_acquire_timeout(Duration::from_secs(5))
        .with_ttl(Duration::from_secs(30));

    let guard_opt = lock.acquire_guard(&request).await.unwrap();
    assert!(guard_opt.is_some());

    if let Some(NamespaceLockGuard::Fast(guard)) = guard_opt {
        assert_eq!(guard.key(), &resource);
        assert!(!guard.is_released());

        // Test release
        let mut guard = guard;
        assert!(guard.release());
        assert!(guard.is_released());
    } else {
        panic!("Expected Fast guard");
    }
}

#[tokio::test]
async fn test_namespace_lock_get_write_lock_local() {
    let manager = Arc::new(GlobalLockManager::new());
    let lock = NamespaceLock::with_local_manager("test-write".to_string(), manager);
    let resource = create_test_object_key("bucket", "object");

    let guard = lock
        .get_write_lock(resource.clone(), "owner1", Duration::from_secs(5))
        .await
        .unwrap();

    match guard {
        NamespaceLockGuard::Fast(guard) => {
            assert_eq!(guard.key(), &resource);
            assert!(!guard.is_released());
        }
        NamespaceLockGuard::Standard(_) => {
            panic!("Expected Fast guard for local lock");
        }
    }
}

#[tokio::test]
async fn test_namespace_lock_get_read_lock_local() {
    let manager = Arc::new(GlobalLockManager::new());
    let lock = NamespaceLock::with_local_manager("test-read".to_string(), manager);
    let resource = create_test_object_key("bucket", "object");

    let guard = lock
        .get_read_lock(resource.clone(), "owner1", Duration::from_secs(5))
        .await
        .unwrap();

    match guard {
        NamespaceLockGuard::Fast(guard) => {
            assert_eq!(guard.key(), &resource);
            assert!(!guard.is_released());
        }
        NamespaceLockGuard::Standard(_) => {
            panic!("Expected Fast guard for local lock");
        }
    }
}

#[tokio::test]
async fn cache_fence_read_api_is_opt_in_and_does_not_change_lock_admission() {
    let clients = (0..3)
        .map(|_| Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))) as Arc<dyn LockClient>)
        .collect();
    let lock = NamespaceLock::with_clients("cache-fence-proof".to_string(), clients);
    let resource = create_test_object_key("bucket", "object");

    let mut ordinary = lock
        .get_read_lock(resource.clone(), "ordinary", Duration::from_secs(1))
        .await
        .expect("ordinary read lock");
    assert!(ordinary.cache_fence_proof().is_none(), "ordinary read locks do not add proof traffic");
    assert!(ordinary.release());

    let mut requested = lock
        .get_read_lock_with_cache_fence(resource, "cache-reader", Duration::from_secs(1))
        .await
        .expect("proof-carrying read lock uses the same quorum admission");
    assert_eq!(requested.cache_fence_proof().expect("new voter quorum proof").stamps().len(), 2);
    assert!(requested.release());

    let local = NamespaceLock::with_local_manager("local-cache-fence".to_string(), Arc::new(GlobalLockManager::new()));
    let local_guard = local
        .get_read_lock_with_cache_fence(create_test_object_key("bucket", "local-object"), "local-reader", Duration::from_secs(1))
        .await
        .expect("local fast lock remains available");
    assert!(
        local_guard.cache_fence_proof().is_none(),
        "single-process fast locks need no distributed proof"
    );
}

#[tokio::test]
async fn test_namespace_lock_guard_release() {
    let manager = Arc::new(GlobalLockManager::new());
    let lock = NamespaceLock::with_local_manager("test-release".to_string(), manager);
    let resource = create_test_object_key("bucket", "object");

    let mut guard = lock.get_write_lock(resource, "owner1", Duration::from_secs(5)).await.unwrap();

    assert!(!guard.is_released());
    assert!(guard.release());
    assert!(guard.is_released());
}

#[tokio::test]
async fn test_namespace_lock_wrapper() {
    let manager = Arc::new(GlobalLockManager::new());
    let lock = NamespaceLock::with_local_manager("wrapper-test".to_string(), manager);
    let resource = create_test_object_key("bucket", "object");
    let wrapper = NamespaceLockWrapper::new(lock, resource.clone(), "owner1".to_string());

    let guard = wrapper.get_write_lock(Duration::from_secs(5)).await.unwrap();

    match guard {
        NamespaceLockGuard::Fast(guard) => {
            assert_eq!(guard.key(), &resource);
        }
        _ => panic!("Expected Fast guard"),
    }
}

#[tokio::test]
async fn force_unlock_revokes_the_namespace_guard_without_releasing_a_same_owner_successor() {
    let fast = Arc::new(crate::fast_lock::FastObjectLockManager::new());
    let manager = Arc::new(GlobalLockManager::Enabled(fast.clone()));
    let key = create_test_object_key("bucket", "tier-mutation-owner");
    let owner = NamespaceLockWrapper::new(
        NamespaceLock::with_local_manager("tier".to_owned(), manager),
        key.clone(),
        "same-node".to_owned(),
    );
    let timeout = Duration::from_secs(1);
    let stale = owner.get_write_lock(timeout).await.expect("original proof lock");
    assert!(owner.still_holds_write_guard(&stale));

    assert_eq!(fast.force_unlock(&key), 1);
    assert!(!owner.still_holds_write_guard(&stale));

    let mut successor = owner.get_write_lock(timeout).await.expect("same-node successor proof lock");
    assert!(owner.still_holds_write_guard(&successor));
    assert!(!owner.still_holds_write_guard(&stale));
    drop(stale);

    assert!(fast.get_lock_info(&key).is_some());
    assert!(owner.still_holds_write_guard(&successor));
    assert!(successor.release());
    let read_only = owner.get_read_lock(timeout).await.expect("shared grant");
    assert!(!owner.still_holds_write_guard(&read_only));
    drop(read_only);
    fast.shutdown().await;
}

#[tokio::test]
async fn test_namespace_lock_get_health_local() {
    let manager = Arc::new(GlobalLockManager::new());
    let lock = NamespaceLock::with_local_manager("health-test".to_string(), manager);

    let health = lock.get_health().await;
    assert_eq!(health.node_id, "health-test");
    assert_eq!(health.status, crate::types::HealthStatus::Healthy);
    assert_eq!(health.connected_nodes, 1);
    assert_eq!(health.total_nodes, 1);
}

#[tokio::test]
async fn test_namespace_lock_get_stats_local() {
    let manager = Arc::new(GlobalLockManager::new());
    let lock = NamespaceLock::with_local_manager("stats-test".to_string(), manager);

    let stats = lock.get_stats().await;
    // Local locks don't expose detailed stats, so defaults should be 0
    assert_eq!(stats.successful_acquires, 0);
    assert_eq!(stats.failed_acquires, 0);
}

#[tokio::test]
async fn test_namespace_lock_default() {
    let lock = NamespaceLock::default();
    assert_eq!(lock.namespace(), "default");
}

#[tokio::test]
async fn test_namespace_lock_guard_lock_id() {
    let client = ClientFactory::create_local();
    let lock = NamespaceLock::new("test-id".to_string(), client);
    let resource = create_test_object_key("bucket", "object");

    let request = LockRequest::new(resource, LockType::Exclusive, "owner1")
        .with_acquire_timeout(Duration::from_secs(5))
        .with_ttl(Duration::from_secs(30));

    if let Some(NamespaceLockGuard::Standard(guard)) = lock.acquire_guard(&request).await.unwrap() {
        // lock_id() returns &LockId, not Option, so we just check it's not empty
        let lock_id = guard.lock_id();
        assert!(!lock_id.uuid.is_empty());
    }
}

#[tokio::test]
async fn test_namespace_lock_distributed_multi_node_simulation() {
    // Simulate a 3-node distributed environment where each node has its own lock backend
    let manager1 = Arc::new(GlobalLockManager::new());
    let manager2 = Arc::new(GlobalLockManager::new());
    let manager3 = Arc::new(GlobalLockManager::new());

    // Create 3 clients, each bound to its own manager (simulating independent nodes)
    let client1: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager1));
    let client2: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager2));
    let client3: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager3));

    let clients = vec![client1, client2, client3];

    // Create NamespaceLock with 3 clients (quorum will be 2)
    let lock = NamespaceLock::with_clients("multi-node".to_string(), clients);
    assert_eq!(lock.namespace(), "multi-node");

    let resource = create_test_object_key("test-bucket", "test-object");

    // Test 1: Owner A acquires write lock successfully
    let mut guard_a = lock
        .get_write_lock(resource.clone(), "owner-a", Duration::from_secs(5))
        .await
        .expect("Owner A should acquire write lock");

    // Verify it's a Standard guard (DistributedLock path)
    match &guard_a {
        NamespaceLockGuard::Standard(_) => {
            // Expected for distributed lock
        }
        NamespaceLockGuard::Fast(_) => {
            panic!("Expected Standard guard for distributed lock");
        }
    }

    // Test 2: Owner B tries to acquire write lock while A holds it - should fail
    // Since all 3 backends are holding locks from owner-a, owner-b cannot acquire on any backend
    // This means 0 successes < quorum(2), so acquisition should fail
    let result_b = lock
        .get_write_lock(resource.clone(), "owner-b", Duration::from_millis(100))
        .await;

    assert!(result_b.is_err(), "Owner B should fail to acquire lock while owner A holds it");

    // Verify the error is a timeout or quorum failure (since quorum cannot be reached)
    if let Err(err) = result_b {
        // The error should indicate timeout or quorum failure
        let err_str = err.to_string().to_lowercase();
        assert!(
            err_str.contains("timeout") || err_str.contains("quorum") || err_str.contains("not reached"),
            "Error should be timeout or quorum related, got: {}",
            err
        );
    }

    // Test 3: Release owner A's lock
    assert!(guard_a.release(), "Should release guard_a successfully");
    assert!(guard_a.is_released(), "Guard A should be marked as released");

    // Test 4: Owner B should now be able to acquire the lock
    let guard_b = lock
        .get_write_lock(resource.clone(), "owner-b", Duration::from_secs(5))
        .await
        .expect("Owner B should acquire write lock after A releases");

    match &guard_b {
        NamespaceLockGuard::Standard(_) => {
            // Expected for distributed lock
        }
        NamespaceLockGuard::Fast(_) => {
            panic!("Expected Standard guard for distributed lock");
        }
    }

    // Test 5: Verify health check shows 3 nodes
    let health = lock.get_health().await;
    assert_eq!(health.node_id, "multi-node");
    assert_eq!(health.total_nodes, 3);
    assert_eq!(health.connected_nodes, 3);
    assert_eq!(health.status, crate::types::HealthStatus::Healthy);

    // Cleanup
    drop(guard_b);
}

#[tokio::test]
async fn test_namespace_lock_distributed_with_clients_and_quorum() {
    // Same 3-node setup as multi-node simulation; use explicit quorum via with_clients_and_quorum
    let manager1 = Arc::new(GlobalLockManager::new());
    let manager2 = Arc::new(GlobalLockManager::new());
    let manager3 = Arc::new(GlobalLockManager::new());

    let client1: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager1));
    let client2: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager2));
    let client3: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager3));

    let clients = vec![client1, client2, client3];

    // Create NamespaceLock with explicit quorum=2 (same as with_clients default for 3 nodes)
    let lock = NamespaceLock::with_clients_and_quorum("multi-node".to_string(), clients, 2);
    assert_eq!(lock.namespace(), "multi-node");

    let resource = create_test_object_key("test-bucket", "test-object");

    // Owner A acquires write lock successfully
    let mut guard_a = lock
        .get_write_lock(resource.clone(), "owner-a", Duration::from_secs(5))
        .await
        .expect("Owner A should acquire write lock");

    match &guard_a {
        NamespaceLockGuard::Standard(_) => {}
        NamespaceLockGuard::Fast(_) => panic!("Expected Standard guard for distributed lock"),
    }

    // Owner B tries to acquire while A holds it - should fail (quorum not reached)
    let result_b = lock
        .get_write_lock(resource.clone(), "owner-b", Duration::from_millis(100))
        .await;

    assert!(result_b.is_err(), "Owner B should fail to acquire lock while owner A holds it");

    if let Err(err) = result_b {
        let err_str = err.to_string().to_lowercase();
        assert!(
            err_str.contains("timeout") || err_str.contains("quorum") || err_str.contains("not reached"),
            "Error should be timeout or quorum related, got: {}",
            err
        );
    }

    // Release owner A's lock
    assert!(guard_a.release(), "Should release guard_a successfully");
    assert!(guard_a.is_released(), "Guard A should be marked as released");

    // Owner B should now acquire the lock
    let guard_b = lock
        .get_write_lock(resource.clone(), "owner-b", Duration::from_secs(5))
        .await
        .expect("Owner B should acquire write lock after A releases");

    match &guard_b {
        NamespaceLockGuard::Standard(_) => {}
        NamespaceLockGuard::Fast(_) => panic!("Expected Standard guard for distributed lock"),
    }

    // Health check: 3 nodes, Healthy
    let health = lock.get_health().await;
    assert_eq!(health.node_id, "multi-node");
    assert_eq!(health.total_nodes, 3);
    assert_eq!(health.connected_nodes, 3);
    assert_eq!(health.status, crate::types::HealthStatus::Healthy);

    drop(guard_b);
}

#[tokio::test]
async fn test_namespace_lock_distributed_eight_node_write_releases_all_nodes() {
    let managers = (0..8).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let clients = managers
        .iter()
        .map(|manager| Arc::new(LocalClient::with_manager(manager.clone())) as Arc<dyn LockClient>)
        .collect::<Vec<_>>();

    let lock = NamespaceLock::with_clients_and_quorum("eight-node".to_string(), clients, 5);
    let resource = create_test_object_key("bucket", "object-eight-node");

    let mut guard = lock
        .get_write_lock(resource.clone(), "owner-a", Duration::from_secs(1))
        .await
        .expect("owner-a should acquire write lock across eight simulated nodes");

    let err = lock
        .get_write_lock(resource.clone(), "owner-b", Duration::from_millis(100))
        .await
        .expect_err("owner-b should not acquire while owner-a holds all node locks");
    let err_str = err.to_string().to_lowercase();
    assert!(
        err_str.contains("timeout"),
        "expected owner-b contention to exhaust acquire timeout, got: {err}"
    );

    assert!(guard.release(), "distributed guard should enqueue release");
    wait_until_all_managers_can_write(&managers, resource).await;
}

#[tokio::test]
async fn test_namespace_lock_distributed_unlock_retries_release_false() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let flaky_clients = managers
        .iter()
        .map(|manager| Arc::new(FlakyReleaseClient::new(manager.clone(), 1)))
        .collect::<Vec<_>>();
    let clients = flaky_clients
        .iter()
        .map(|client| client.clone() as Arc<dyn LockClient>)
        .collect::<Vec<_>>();

    let lock = NamespaceLock::with_clients("flaky-release".to_string(), clients);
    let resource = create_test_object_key("bucket", "object-flaky-release");

    let mut guard = lock
        .get_write_lock(resource.clone(), "owner-a", Duration::from_secs(1))
        .await
        .expect("owner-a should acquire write lock before flaky release");

    assert!(guard.release(), "distributed guard should enqueue release");
    wait_until_all_managers_can_write(&managers, resource).await;

    assert!(
        flaky_clients.iter().all(|client| client.release_attempts() >= 2),
        "each simulated node should be retried after an initial false release"
    );
}

#[tokio::test]
async fn test_namespace_lock_distributed_reclaims_expired_same_resource_after_failed_unlocks() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let flaky_clients = managers
        .iter()
        .map(|manager| Arc::new(FlakyReleaseClient::new(manager.clone(), 8)))
        .collect::<Vec<_>>();
    let clients = flaky_clients
        .iter()
        .map(|client| client.clone() as Arc<dyn LockClient>)
        .collect::<Vec<_>>();

    let lock = NamespaceLock::with_clients("expired-unlock-recovery".to_string(), clients);
    let resource = create_test_object_key("bucket", "object-expired-unlock-recovery");
    let request = LockRequest::new(resource.clone(), LockType::Exclusive, "owner-a")
        .with_acquire_timeout(Duration::from_millis(100))
        .with_ttl(Duration::from_millis(50));

    let mut guard = lock
        .acquire_guard(&request)
        .await
        .expect("initial owner should acquire the distributed lock")
        .expect("distributed acquire should return a guard");

    assert!(guard.release(), "distributed guard should enqueue unlock retries");
    tokio::time::sleep(Duration::from_millis(80)).await;

    let recovered_request = LockRequest::new(resource.clone(), LockType::Exclusive, "owner-b")
        .with_acquire_timeout(Duration::from_millis(200))
        .with_ttl(Duration::from_millis(50));

    let recovered_guard = lock
        .acquire_guard(&recovered_request)
        .await
        .expect("expired stale distributed guards should be reclaimed")
        .expect("recovered acquire should return a guard");

    drop(recovered_guard);

    assert!(
        flaky_clients.iter().all(|client| client.release_attempts() >= 1),
        "unlock retries should have been attempted before TTL-based reclamation"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_ingress_nodes_contending_for_one_hot_write_key() {
    let clients = (0..4)
        .map(|_| Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))) as Arc<dyn LockClient>)
        .collect::<Vec<_>>();
    let coordinators = (0..4)
        .map(|_| Arc::new(NamespaceLock::Distributed(DistributedLock::new("hot-key".to_owned(), clients.clone(), 3))))
        .collect::<Vec<_>>();
    let ready = Arc::new(tokio::sync::Barrier::new(32));
    let active = Arc::new(AtomicUsize::new(0));
    let mut writers = tokio::task::JoinSet::new();
    for i in 0..32 {
        let coordinator = coordinators[i % coordinators.len()].clone();
        let ready = ready.clone();
        let active = active.clone();
        writers.spawn(async move {
            ready.wait().await;
            let guard = coordinator
                .get_write_lock(ObjectKey::new("bucket", "same-key"), &format!("writer-{i}"), Duration::from_secs(5))
                .await?;
            assert_eq!(active.fetch_add(1, Ordering::SeqCst), 0);
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert_eq!(active.fetch_sub(1, Ordering::SeqCst), 1);
            drop(guard);
            Ok::<(), crate::LockError>(())
        });
    }
    let mut completed = 0;
    while let Some(result) = writers.join_next().await {
        if result.expect("writer task").is_ok() {
            completed += 1;
        }
    }
    assert_eq!(completed, 32);
}

#[tokio::test]
async fn four_node_failed_release_converges_without_replica_repair() {
    let managers = (0..4).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let flaky_clients = managers
        .iter()
        .map(|manager| {
            Arc::new(FlakyReleaseClient {
                inner: LocalClient::with_manager_and_reaper_interval(manager.clone(), Duration::from_millis(5)),
                failed_releases_remaining: AtomicUsize::new(usize::MAX),
                release_attempts: AtomicUsize::new(0),
            })
        })
        .collect::<Vec<_>>();
    let clients = flaky_clients
        .iter()
        .map(|client| client.clone() as Arc<dyn LockClient>)
        .collect::<Vec<_>>();
    let lock = NamespaceLock::Distributed(DistributedLock::new("four-node-expired-lease".to_string(), clients, 3));
    let resource = create_test_object_key("bucket", "object-four-node-expired");
    let request = LockRequest::new(resource.clone(), LockType::Exclusive, "owner-a")
        .with_acquire_timeout(Duration::from_millis(300))
        .with_ttl(Duration::from_millis(40));

    let mut guard = lock
        .acquire_guard(&request)
        .await
        .expect("initial acquire should not error")
        .expect("initial acquire should reach quorum");
    assert!(guard.release(), "release should be acknowledged while RPC cleanup is pending");

    for _ in 0..40 {
        if flaky_clients.iter().all(|client| client.release_attempts() >= 3) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let all_reaped =
            futures::future::join_all(flaky_clients.iter().map(|client| client.inner.check_status(&request.lock_id)))
                .await
                .into_iter()
                .all(|status| status.expect("status should not error").is_none());
        if all_reaped {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "all four local lease entries must converge");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    for suffix in ["chunk-0", "chunk-1", ".rustfs.sys/multipart/upload-0"] {
        for client in &flaky_clients {
            let orphan = LockRequest::new(create_test_object_key("bucket", suffix), LockType::Exclusive, "orphan")
                .with_ttl(Duration::from_millis(25));
            assert!(client.inner.acquire_lock(&orphan).await.expect("orphan acquire").success);
        }
    }
    tokio::time::sleep(Duration::from_millis(80)).await;

    let recovered = lock
        .acquire_guard(
            &LockRequest::new(resource, LockType::Exclusive, "owner-b")
                .with_acquire_timeout(Duration::from_millis(300))
                .with_ttl(Duration::from_millis(40)),
        )
        .await
        .expect("recovery acquire should not error")
        .expect("four-node quorum should recover after local reapers run");
    drop(recovered);
}

#[tokio::test]
async fn four_node_stale_quorum_contention_respects_acquire_deadline() {
    let managers = (0..4).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let node_clients = managers
        .iter()
        .map(|manager| Arc::new(LocalClient::with_manager_and_reaper_interval(manager.clone(), Duration::from_millis(5))))
        .collect::<Vec<_>>();
    let resource = create_test_object_key("bucket", "stale-quorum");
    let stale = LockRequest::new(resource.clone(), LockType::Exclusive, "stale-owner").with_ttl(Duration::from_millis(180));
    for client in &node_clients {
        assert!(client.acquire_lock(&stale).await.expect("stale acquire").success);
    }

    let clients = node_clients
        .iter()
        .map(|client| client.clone() as Arc<dyn LockClient>)
        .collect::<Vec<_>>();
    let lock = NamespaceLock::Distributed(DistributedLock::new("stale-quorum-deadline".to_string(), clients, 3));
    let contender = LockRequest::new(resource.clone(), LockType::Exclusive, "new-owner")
        .with_acquire_timeout(Duration::from_millis(150))
        .with_ttl(Duration::from_millis(100));
    let started = tokio::time::Instant::now();
    let response = lock.acquire_guard(&contender).await.expect("contention should not error");
    assert!(response.is_none(), "unexpired leases must not be force-reclaimed");
    assert!(started.elapsed() < Duration::from_millis(350), "acquire must respect its deadline");

    tokio::time::sleep(Duration::from_millis(80)).await;
    let recovered = lock
        .acquire_guard(
            &LockRequest::new(resource, LockType::Exclusive, "new-owner")
                .with_acquire_timeout(Duration::from_millis(300))
                .with_ttl(Duration::from_millis(100)),
        )
        .await
        .expect("post-expiry acquire should not error")
        .expect("quorum should recover after local reapers clear stale leases");
    drop(recovered);
}

#[tokio::test]
async fn test_namespace_lock_distributed_retries_transient_acquire_timeout() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let flaky_clients = managers
        .iter()
        .map(|manager| Arc::new(FlakyAcquireClient::new(manager.clone(), 1)))
        .collect::<Vec<_>>();
    let clients = flaky_clients
        .iter()
        .map(|client| client.clone() as Arc<dyn LockClient>)
        .collect::<Vec<_>>();

    let lock = NamespaceLock::with_clients("flaky-acquire".to_string(), clients);
    let resource = create_test_object_key("bucket", "object-flaky-acquire");

    let guard = lock
        .get_write_lock(resource, "owner-a", Duration::from_secs(1))
        .await
        .expect("transient timeout should be retried before the acquire budget expires");

    assert!(
        flaky_clients.iter().all(|client| client.acquire_attempts() >= 2),
        "each simulated node should be retried after an initial timeout"
    );

    drop(guard);
}

#[tokio::test(start_paused = true)]
async fn test_namespace_lock_retries_when_backoff_exceeds_remaining_budget() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let flaky_clients = managers
        .iter()
        .map(|manager| Arc::new(FlakyAcquireClient::new(manager.clone(), 1)))
        .collect::<Vec<_>>();
    let clients = flaky_clients
        .iter()
        .map(|client| client.clone() as Arc<dyn LockClient>)
        .collect::<Vec<_>>();
    let lock = NamespaceLock::with_clients("short-retry-budget".to_string(), clients);
    let resource = create_test_object_key("bucket", "short-retry-budget");

    // The first jittered backoff is at least 187 ms, but a second attempt can
    // still succeed within this budget once the transient failure has cleared.
    let guard = lock
        .get_write_lock(resource, "owner", Duration::from_millis(180))
        .await
        .expect("a backoff longer than the remaining budget must not discard the remaining attempt");
    assert!(flaky_clients.iter().any(|client| client.acquire_attempts() >= 2));
    drop(guard);
}

#[tokio::test]
async fn test_namespace_lock_distributed_waits_full_timeout_for_late_release() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let clients = managers
        .iter()
        .map(|manager| Arc::new(LocalClient::with_manager(manager.clone())) as Arc<dyn LockClient>)
        .collect::<Vec<_>>();

    let lock = Arc::new(NamespaceLock::with_clients("late-release".to_string(), clients));
    let resource = create_test_object_key("bucket", "object-late-release");

    let guard_a = lock
        .get_write_lock(resource.clone(), "owner-a", Duration::from_secs(1))
        .await
        .expect("owner-a should acquire the initial distributed lock");

    let lock_for_owner_b = lock.clone();
    let resource_for_owner_b = resource.clone();
    let waiter = tokio::spawn(async move {
        lock_for_owner_b
            .get_write_lock(resource_for_owner_b, "owner-b", Duration::from_secs(1))
            .await
    });

    tokio::time::sleep(Duration::from_millis(950)).await;
    drop(guard_a);

    let guard_b = waiter
        .await
        .expect("owner-b wait task should complete")
        .expect("owner-b should acquire after a late release within the original timeout");

    drop(guard_b);
}

#[test]
fn test_namespace_lock_distributed_drop_without_runtime_does_not_panic() {
    let (manager, resource, guard) = {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime should be created");
        runtime.block_on(async {
            let manager = Arc::new(GlobalLockManager::new());
            let resource = create_test_object_key("bucket", "object-drop-no-runtime");
            let lock = NamespaceLock::with_clients(
                "drop-no-runtime".to_string(),
                vec![Arc::new(LocalClient::with_manager(manager.clone()))],
            );
            let guard = lock
                .get_write_lock(resource.clone(), "owner-a", Duration::from_secs(1))
                .await
                .expect("lock should be acquired");
            (manager, resource, guard)
        })
    };

    let drop_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(guard)));
    assert!(drop_result.is_ok(), "dropping distributed guard without runtime should not panic");

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("test runtime should be created");
    runtime.block_on(wait_until_all_managers_can_write(&[manager], resource));
}

#[tokio::test]
async fn test_namespace_lock_distributed_read_lock_succeeds_with_two_nodes_one_offline() {
    let manager = Arc::new(GlobalLockManager::new());
    let client_ok: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager));
    let client_offline: Arc<dyn LockClient> = Arc::new(FailingClient);

    let lock = NamespaceLock::with_clients_and_quorum("two-node".to_string(), vec![client_ok, client_offline], 2);
    let resource = create_test_object_key("bucket", "object");

    let guard = lock
        .get_read_lock(resource, "owner-a", Duration::from_millis(100))
        .await
        .expect("read lock should succeed with one healthy node in a two-node cluster");

    match guard {
        NamespaceLockGuard::Standard(_) => {}
        NamespaceLockGuard::Fast(_) => panic!("Expected Standard guard for distributed lock"),
    }
}

#[tokio::test]
async fn test_namespace_lock_distributed_write_lock_fails_with_two_nodes_one_offline() {
    let manager = Arc::new(GlobalLockManager::new());
    let client_ok: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager));
    let client_offline: Arc<dyn LockClient> = Arc::new(FailingClient);

    let lock = NamespaceLock::with_clients_and_quorum("two-node".to_string(), vec![client_ok, client_offline], 2);
    let resource = create_test_object_key("bucket", "object");

    let err = lock
        .get_write_lock(resource, "owner-a", Duration::from_millis(100))
        .await
        .expect_err("write lock should fail with one healthy node in a two-node cluster");

    let err_str = err.to_string().to_lowercase();
    assert!(
        err_str.contains("quorum") || err_str.contains("not reached"),
        "expected quorum error, got: {err}"
    );
}

#[tokio::test(start_paused = true)]
async fn test_namespace_lock_distributed_remote_rpc_failures_retry_before_final_quorum_failure() {
    let manager = Arc::new(GlobalLockManager::new());
    let client_ok: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager));
    let client_rpc_failed: Arc<dyn LockClient> = Arc::new(FailureResponseClient {
        error: "Remote lock RPC failed: connection refused",
    });
    let client_rpc_timed_out: Arc<dyn LockClient> = Arc::new(FailureResponseClient {
        error: "Remote lock RPC timed out: RPC timed out after 50ms",
    });
    let client_rpc_failed_2: Arc<dyn LockClient> = Arc::new(FailureResponseClient {
        error: "Remote lock RPC failed: transport error",
    });
    let clients: Vec<Arc<dyn LockClient>> = vec![client_ok, client_rpc_failed, client_rpc_timed_out, client_rpc_failed_2];
    let lock = NamespaceLock::with_clients("remote-rpc-hard-failure".to_string(), clients);
    let resource = create_test_object_key("bucket", "object-rpc-hard-failure");

    let started = tokio::time::Instant::now();
    let err = lock
        .get_write_lock(resource, "owner-a", Duration::from_secs(1))
        .await
        .expect_err("persistent remote RPC failures should end as quorum failure");

    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "remote RPC failures should be retried before final quorum failure"
    );
    let err_str = err.to_string().to_lowercase();
    assert!(
        err_str.contains("quorum") || err_str.contains("not reached"),
        "expected final quorum failure, got: {err}"
    );
}

#[tokio::test]
async fn test_namespace_lock_distributed_contention_quorum_miss_times_out() {
    let client_timeout_1: Arc<dyn LockClient> = Arc::new(FailureResponseClient {
        error: "Lock acquisition timeout",
    });
    let client_timeout_2: Arc<dyn LockClient> = Arc::new(FailureResponseClient {
        error: "Lock acquisition timeout",
    });
    let client_timeout_3: Arc<dyn LockClient> = Arc::new(FailureResponseClient {
        error: "Lock acquisition timeout",
    });
    let clients: Vec<Arc<dyn LockClient>> = vec![client_timeout_1, client_timeout_2, client_timeout_3];
    let lock = NamespaceLock::with_clients("contention-timeout".to_string(), clients);
    let resource = create_test_object_key("bucket", "object-contention-timeout");

    let timeout = Duration::from_millis(40);
    let started = std::time::Instant::now();
    let err = tokio::time::timeout(Duration::from_secs(2), lock.get_write_lock(resource, "owner-a", timeout))
        .await
        .expect("contended acquisition must remain bounded")
        .expect_err("ordinary contention should exhaust acquire timeout");
    assert!(
        started.elapsed() >= timeout,
        "a contended acquisition must not return before its configured deadline"
    );

    let err_str = err.to_string().to_lowercase();
    assert!(err_str.contains("timeout"), "expected timeout after contention retries, got: {err}");
    assert!(
        !err_str.contains("quorum not reached"),
        "ordinary contention should not surface as quorum loss: {err}"
    );
}

#[tokio::test]
async fn test_namespace_lock_distributed_quorum_failure_rolls_back_successful_nodes() {
    let manager1 = Arc::new(GlobalLockManager::new());
    let manager2 = Arc::new(GlobalLockManager::new());

    let client1: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager1.clone()));
    let client2: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager2.clone()));
    let client3: Arc<dyn LockClient> = Arc::new(FailingClient);

    let resource = create_test_object_key("bucket", "object");

    let distributed_lock = NamespaceLock::with_clients_and_quorum("three-node".to_string(), vec![client1, client2, client3], 3);
    let err = distributed_lock
        .get_write_lock(resource.clone(), "owner-a", Duration::from_millis(100))
        .await
        .expect_err("write lock should fail when quorum requires all three nodes");

    let err_str = err.to_string().to_lowercase();
    assert!(
        err_str.contains("quorum") || err_str.contains("not reached"),
        "expected quorum error, got: {err}"
    );

    let local_lock_1 = NamespaceLock::with_local_manager("node-1".to_string(), manager1);
    let local_lock_2 = NamespaceLock::with_local_manager("node-2".to_string(), manager2);

    let guard1 = local_lock_1
        .get_write_lock(resource.clone(), "owner-b", Duration::from_millis(100))
        .await
        .expect("quorum rollback should release node 1");
    let guard2 = local_lock_2
        .get_write_lock(resource, "owner-b", Duration::from_millis(100))
        .await
        .expect("quorum rollback should release node 2");

    drop(guard1);
    drop(guard2);
}

#[tokio::test(start_paused = true)]
async fn test_namespace_lock_distributed_quorum_rollback_retries_release_false() {
    let managers = (0..2).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let flaky_clients = managers
        .iter()
        .map(|manager| Arc::new(FlakyReleaseClient::new(manager.clone(), 1)))
        .collect::<Vec<_>>();
    let clients = vec![
        flaky_clients[0].clone() as Arc<dyn LockClient>,
        flaky_clients[1].clone() as Arc<dyn LockClient>,
        Arc::new(FailingClient) as Arc<dyn LockClient>,
    ];
    let resource = create_test_object_key("bucket", "object-rollback-retry");
    let lock = NamespaceLock::with_clients_and_quorum("rollback-retry".to_string(), clients, 3);

    let err = lock
        .get_write_lock(resource.clone(), "owner-a", Duration::from_millis(100))
        .await
        .expect_err("write lock should fail when quorum requires the offline node");

    let err_str = err.to_string().to_lowercase();
    assert!(
        err_str.contains("quorum") || err_str.contains("not reached"),
        "expected quorum error, got: {err}"
    );
    wait_until_all_managers_can_write(&managers, resource).await;

    assert!(
        flaky_clients.iter().all(|client| client.release_attempts() >= 2),
        "rollback should retry node releases that initially returned false"
    );
}

#[tokio::test]
async fn test_namespace_lock_distributed_even_node_read_write_quorum_split() {
    let manager1 = Arc::new(GlobalLockManager::new());
    let manager2 = Arc::new(GlobalLockManager::new());

    let client1: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager1));
    let client2: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager2));
    let client3: Arc<dyn LockClient> = Arc::new(FailingClient);
    let client4: Arc<dyn LockClient> = Arc::new(FailingClient);

    let lock = NamespaceLock::with_clients("four-node".to_string(), vec![client1, client2, client3, client4]);
    let resource = create_test_object_key("bucket", "object");

    let mut read_guard = lock
        .get_read_lock(resource.clone(), "owner-a", Duration::from_millis(100))
        .await
        .expect("read lock should succeed with two healthy nodes in a four-node cluster");

    match &read_guard {
        NamespaceLockGuard::Standard(_) => {}
        NamespaceLockGuard::Fast(_) => panic!("Expected Standard guard for distributed lock"),
    }
    assert!(read_guard.release(), "read guard should release cleanly");

    let err = lock
        .get_write_lock(resource, "owner-a", Duration::from_millis(100))
        .await
        .expect_err("write lock should fail because four-node cluster requires quorum of 3");

    let err_str = err.to_string().to_lowercase();
    assert!(
        err_str.contains("quorum") || err_str.contains("not reached"),
        "expected quorum error, got: {err}"
    );
}

#[tokio::test(start_paused = true)]
async fn test_namespace_lock_read_quorum_is_independent_of_slow_voter_order() {
    let fast_positions = [[0, 1], [0, 2], [0, 3], [1, 2], [1, 3], [2, 3]];
    for positions in fast_positions {
        let clients: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|index| {
                let inner = Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
                if positions.contains(&index) {
                    inner as Arc<dyn LockClient>
                } else {
                    Arc::new(DelayedClient {
                        inner,
                        delay: Duration::from_secs(3),
                    }) as Arc<dyn LockClient>
                }
            })
            .collect();
        let lock = NamespaceLock::with_clients("read-quorum-order".to_string(), clients);
        let resource = create_test_object_key("bucket", "slow-voters");
        let result =
            tokio::time::timeout(Duration::from_millis(900), lock.get_read_lock(resource, "owner", Duration::from_secs(5))).await;
        let mut guard = result
            .expect("healthy read quorum must be contacted before the first attempt expires")
            .expect("two healthy voters must suffice in every ordering");
        assert!(guard.release(), "the admitted quorum must release");
    }
}

#[tokio::test(start_paused = true)]
async fn test_namespace_lock_write_quorum_reaches_voters_after_a_silent_prefix() {
    let clients: Vec<Arc<dyn LockClient>> = (0..8)
        .map(|index| {
            let inner = Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
            if index >= 3 {
                inner as Arc<dyn LockClient>
            } else {
                Arc::new(DelayedClient {
                    inner,
                    delay: Duration::from_secs(3),
                }) as Arc<dyn LockClient>
            }
        })
        .collect();
    let lock = NamespaceLock::with_clients("write-quorum-order".to_string(), clients);
    let resource = create_test_object_key("bucket", "slow-voters");
    let result =
        tokio::time::timeout(Duration::from_millis(900), lock.get_write_lock(resource, "owner", Duration::from_secs(5))).await;
    let mut guard = result
        .expect("healthy write quorum must be contacted within the first attempt")
        .expect("five healthy voters must suffice");
    assert!(guard.release());
}

#[tokio::test]
async fn test_namespace_lock_distributed_read_lock_returns_after_quorum_without_waiting_for_slow_clients() {
    let manager_fast_1 = Arc::new(GlobalLockManager::new());
    let manager_fast_2 = Arc::new(GlobalLockManager::new());
    let manager_slow_1 = Arc::new(GlobalLockManager::new());
    let manager_slow_2 = Arc::new(GlobalLockManager::new());

    let client_fast_1: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager_fast_1));
    let client_fast_2: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager_fast_2));
    let client_slow_1: Arc<dyn LockClient> = Arc::new(DelayedClient {
        inner: Arc::new(LocalClient::with_manager(manager_slow_1.clone())),
        delay: Duration::from_millis(250),
    });
    let client_slow_2: Arc<dyn LockClient> = Arc::new(DelayedClient {
        inner: Arc::new(LocalClient::with_manager(manager_slow_2.clone())),
        delay: Duration::from_millis(250),
    });

    let lock = NamespaceLock::with_clients(
        "four-node-read".to_string(),
        vec![client_fast_1, client_fast_2, client_slow_1, client_slow_2],
    );
    let resource = create_test_object_key("bucket", "object");

    let started = tokio::time::Instant::now();
    let mut guard = lock
        .get_read_lock(resource.clone(), "owner-a", Duration::from_secs(1))
        .await
        .expect("read lock should succeed after reaching quorum");

    assert!(
        started.elapsed() < Duration::from_millis(150),
        "read lock should return once quorum is satisfied instead of waiting for slow clients"
    );
    assert!(guard.release(), "distributed read guard should release successfully");

    tokio::time::sleep(Duration::from_millis(350)).await;

    let slow_lock_1 = NamespaceLock::with_local_manager("slow-node-1".to_string(), manager_slow_1);
    let slow_lock_2 = NamespaceLock::with_local_manager("slow-node-2".to_string(), manager_slow_2);

    let write_guard_1 = slow_lock_1
        .get_write_lock(resource.clone(), "owner-b", Duration::from_millis(100))
        .await
        .expect("late successful read lock should be cleaned up on slow node 1");
    let write_guard_2 = slow_lock_2
        .get_write_lock(resource, "owner-b", Duration::from_millis(100))
        .await
        .expect("late successful read lock should be cleaned up on slow node 2");

    drop(write_guard_1);
    drop(write_guard_2);
}

#[tokio::test]
async fn test_namespace_lock_distributed_failure_retries_and_cleans_up_late_successes() {
    let manager_fast = Arc::new(GlobalLockManager::new());
    let manager_slow = Arc::new(GlobalLockManager::new());

    let client_fast: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager_fast));
    let client_fail_1: Arc<dyn LockClient> = Arc::new(FailingClient);
    let client_fail_2: Arc<dyn LockClient> = Arc::new(FailingClient);
    let client_slow: Arc<dyn LockClient> = Arc::new(DelayedClient {
        inner: Arc::new(LocalClient::with_manager(manager_slow.clone())),
        delay: Duration::from_millis(250),
    });

    let lock = NamespaceLock::with_clients(
        "four-node-write".to_string(),
        vec![client_fast, client_fail_1, client_fail_2, client_slow],
    );
    let resource = create_test_object_key("bucket", "object");

    let started = tokio::time::Instant::now();
    let err = lock
        .get_write_lock(resource.clone(), "owner-a", Duration::from_secs(1))
        .await
        .expect_err("write lock should fail when quorum becomes impossible");

    assert!(
        started.elapsed() >= Duration::from_millis(250),
        "write lock should retry before final quorum failure"
    );
    let err_str = err.to_string().to_lowercase();
    assert!(
        err_str.contains("quorum") || err_str.contains("not reached"),
        "expected quorum failure, got: {err}"
    );

    tokio::time::sleep(Duration::from_millis(350)).await;

    let slow_lock = NamespaceLock::with_local_manager("slow-node".to_string(), manager_slow);
    let write_guard = slow_lock
        .get_write_lock(resource, "owner-b", Duration::from_millis(100))
        .await
        .expect("late successful write lock should be cleaned up after early quorum failure");

    drop(write_guard);
}

// C1 -- a long-held write lock survives past its ttl thanks to the heartbeat; a
// contender fails to steal it while it is held (#899 direct regression).
// Without a heartbeat: owner-a's per-node entries expire after ttl, owner-b triggers
// reclaim and steals it -> contended.is_some() -> assertion fails (red). Once fixed the
// entries stay refreshed -> is_none() (green).
#[tokio::test]
async fn distributed_write_lock_survives_past_ttl_with_heartbeat() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let clients = managers
        .iter()
        .map(|m| Arc::new(LocalClient::with_manager(m.clone())) as Arc<dyn LockClient>)
        .collect::<Vec<_>>();
    let lock = Arc::new(NamespaceLock::with_clients("heartbeat-keepalive".to_string(), clients));
    let resource = create_test_object_key("bucket", "object-heartbeat-keepalive");

    let req_a = LockRequest::new(resource.clone(), LockType::Exclusive, "owner-a")
        .with_acquire_timeout(Duration::from_millis(200))
        .with_ttl(Duration::from_millis(150))
        .with_refresh_interval(Duration::from_millis(40)); // < ttl -> spawn heartbeat

    let guard_a = lock
        .acquire_guard(&req_a)
        .await
        .expect("owner-a acquire should not error")
        .expect("owner-a should hold the distributed write lock");

    tokio::time::sleep(Duration::from_millis(400)).await; // hold well past a single ttl window

    let req_b = LockRequest::new(resource.clone(), LockType::Exclusive, "owner-b")
        .with_acquire_timeout(Duration::from_millis(150))
        .with_ttl(Duration::from_millis(150));
    let contended = lock.acquire_guard(&req_b).await.expect("owner-b acquire should not error");
    assert!(
        contended.is_none(),
        "heartbeat must keep owner-a's lock alive; owner-b must not steal it past ttl"
    );

    drop(guard_a);
    let mut acquired_after_release = false;
    for _ in 0..20 {
        let req_c = LockRequest::new(resource.clone(), LockType::Exclusive, "owner-b")
            .with_acquire_timeout(Duration::from_millis(150))
            .with_ttl(Duration::from_millis(150));
        if let Some(g) = lock.acquire_guard(&req_c).await.expect("acquire should not error") {
            drop(g);
            acquired_after_release = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(acquired_after_release, "after owner-a releases, owner-b must eventually acquire");
}

#[tokio::test]
async fn short_write_lease_admits_reads_after_an_owner_stops_renewing() {
    let peers = (0..4)
        .map(|_| Arc::new(FlakyReleaseClient::new(Arc::new(GlobalLockManager::new()), usize::MAX)) as Arc<dyn LockClient>)
        .collect();
    let ttl = Duration::from_secs(3);
    let lock = NamespaceLock::with_clients("object-lease".to_string(), peers).with_distributed_write_lease_ttl(ttl);
    let key = create_test_object_key("bucket", "retained");
    let before_write = tokio::time::Instant::now();
    let writer = lock
        .get_write_lock(key.clone(), "stopped-owner", Duration::from_secs(5))
        .await
        .expect("write quorum must acquire the configured lease");
    drop(writer);
    // Every release to a voter fails in this fixture. The read can proceed
    // only once the votes expire without any owner renewal.
    let reader = lock
        .get_read_lock(key, "surviving-node", Duration::from_secs(5))
        .await
        .expect("shared quorum must be available within the read budget");
    assert!(
        before_write.elapsed() >= ttl,
        "the reader must wait for lease expiry before taking a quorum"
    );
    drop(reader);
}

// C2 -- a crashed owner (leaving orphan entries that are never refreshed again) has its
// lock eventually reclaimed; no permanent deadlock (#698 scavenger). Must stay green.
#[tokio::test]
async fn crashed_owner_distributed_lock_is_reclaimed() {
    let managers = (0..3).map(|_| Arc::new(GlobalLockManager::new())).collect::<Vec<_>>();
    let node_clients = managers
        .iter()
        .map(|m| Arc::new(LocalClient::with_manager(m.clone())))
        .collect::<Vec<_>>();
    let resource = create_test_object_key("bucket", "object-crashed-owner");

    // Simulate a dead coordinator: plant short-ttl orphan entries on each node backend,
    // then never refresh them.
    for c in &node_clients {
        let orphan = LockRequest::new(resource.clone(), LockType::Exclusive, "dead-owner").with_ttl(Duration::from_millis(60));
        let resp = c.acquire_lock(&orphan).await.expect("orphan acquire");
        assert!(resp.success, "orphan entry should be planted on each node");
    }

    tokio::time::sleep(Duration::from_millis(120)).await; // ttl elapses

    let clients = node_clients
        .iter()
        .map(|c| c.clone() as Arc<dyn LockClient>)
        .collect::<Vec<_>>();
    let lock = NamespaceLock::with_clients("crashed-owner-recovery".to_string(), clients);

    let req_new = LockRequest::new(resource.clone(), LockType::Exclusive, "owner-live")
        .with_acquire_timeout(Duration::from_millis(300))
        .with_ttl(Duration::from_millis(150));
    let recovered = lock
        .acquire_guard(&req_new)
        .await
        .expect("acquire should not error")
        .expect("stale orphan entries must be reclaimed; no permanent deadlock (#698)");
    drop(recovered);
}
