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

//! Shared table-catalog test fixtures (backlog#1837).
//!
//! Pure data constructors for Iceberg metadata JSON and avro
//! manifest-list/manifest bytes, shared by the store-level tests
//! (`table_catalog/tests.rs`) and the admin handler tests
//! (`admin/handlers/table_catalog/tests.rs`). The parameterized admin
//! variants are canonical; the store tests wrap them with their historical
//! fixed values (sequence 7 / snapshot 20), which keeps every produced byte
//! identical to the pre-extraction fixtures.

pub mod real_catalog_backend;

#[cfg(any(test, feature = "test-support"))]
pub mod catalog_write_faults;

pub fn vector_catalog_paths() -> TableCatalogObjectPaths {
    TableCatalogObjectPaths::for_vector()
}

#[cfg(unix)]
pub fn vector_publication_lock_resources(bucket: &str, namespace: &Namespace, name: &CatalogName) -> Vec<(String, String)> {
    let paths = TableCatalogObjectPaths::for_vector();
    vec![
        (
            RUSTFS_META_BUCKET.into(),
            format!("{}publication.lock", paths.table_bucket_root_prefix(bucket)),
        ),
        (
            RUSTFS_META_BUCKET.into(),
            format!("{}.publication.lock", paths.table_entry_path(bucket, namespace, name)),
        ),
        (RUSTFS_META_BUCKET.into(), paths.table_entry_path(bucket, namespace, name)),
    ]
}

use rustfs_lock::{LockClient, LockId, LockInfo, LockRequest, LockResponse, LockStats};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use time::OffsetDateTime;

use super::*;

#[derive(Debug)]
pub struct RecordingLeaseClient {
    pub inner: rustfs_lock::LocalClient,
    pub acquired: Mutex<Option<LockId>>,
}

#[async_trait::async_trait]
impl LockClient for RecordingLeaseClient {
    async fn acquire_lock(&self, request: &LockRequest) -> rustfs_lock::Result<LockResponse> {
        let response = self.inner.acquire_lock(request).await?;
        if let Some(info) = response.lock_info.as_ref() {
            *self.acquired.lock().expect("record lease") = Some(info.id.clone());
        }
        Ok(response)
    }
    async fn release(&self, id: &LockId) -> rustfs_lock::Result<bool> {
        self.inner.release(id).await
    }
    async fn refresh(&self, id: &LockId) -> rustfs_lock::Result<bool> {
        self.inner.refresh(id).await
    }
    async fn force_release(&self, id: &LockId) -> rustfs_lock::Result<bool> {
        self.inner.force_release(id).await
    }
    async fn check_status(&self, id: &LockId) -> rustfs_lock::Result<Option<LockInfo>> {
        self.inner.check_status(id).await
    }
    async fn get_stats(&self) -> rustfs_lock::Result<LockStats> {
        self.inner.get_stats().await
    }
    async fn close(&self) -> rustfs_lock::Result<()> {
        self.inner.close().await
    }
    async fn is_online(&self) -> bool {
        self.inner.is_online().await
    }
    async fn is_local(&self) -> bool {
        self.inner.is_local().await
    }
}

pub fn table_metadata_json(table_uuid: &str, location: &str) -> serde_json::Value {
    serde_json::json!({
        "format-version": 2,
        "table-uuid": table_uuid,
        "location": location,
        "last-sequence-number": 0,
        "last-updated-ms": 1,
        "last-column-id": 1,
        "schemas": [{
            "type": "struct",
            "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"}]
        }],
        "current-schema-id": 0,
        "partition-specs": [{"spec-id": 0, "fields": []}],
        "default-spec-id": 0,
        "last-partition-id": 999,
        "sort-orders": [{"order-id": 0, "fields": []}],
        "default-sort-order-id": 0,
        "properties": {},
        "snapshots": [],
        "snapshot-log": [],
        "metadata-log": [],
        "refs": {}
    })
}

// --- Stateful object backend shared by the store and admin handler tests
// (backlog#1837 PR2). Superset instrumentation lands here incrementally;
// this is the store-side fake moved verbatim.

#[derive(Clone, Default)]
pub struct TestCatalogObjectBackend {
    pub state: Arc<tokio::sync::Mutex<TestCatalogObjectState>>,
    pub locks: TestCatalogObjectLocks,
    pub registration_cache: TableCatalogRegistrationCache,
    pub cleanup_publication: Option<Arc<TestCatalogCleanupPublication>>,
    // One-shot, path-keyed injection knobs from the admin handler tests'
    // former TestTableCatalogObjectBackend (backlog#1837 PR2): each fires
    // once for the named object and clears itself, mirroring the original
    // semantics exactly. They compose with (and run before) the store tests'
    // attempt-indexed injection maps above.
    pub put_object_barrier: Option<Arc<tokio::sync::Barrier>>,
    pub fail_put_object_path: Arc<tokio::sync::Mutex<Option<String>>>,
    pub corrupt_put_object_path: Arc<tokio::sync::Mutex<Option<String>>>,
    pub missing_read_object_path: Arc<tokio::sync::Mutex<Option<String>>>,
    pub fail_read_object_path: Arc<tokio::sync::Mutex<Option<String>>>,
    pub fail_write_lock_path: Arc<tokio::sync::Mutex<Option<(String, TableCatalogStoreError)>>>,
    pub lock_attempts: Arc<tokio::sync::Mutex<Vec<(String, String)>>>,
    pub reject_reads_while_write_locked: bool,
    pub serialize_object_reads: bool,
    /// Content-addressed (sha256) etags instead of the store fake's counter.
    /// The admin handler tests observe an object's etag and expect rewriting
    /// identical bytes to reproduce it, so their fixtures set this.
    pub content_addressed_etags: bool,
}

pub type TestCatalogObjectLockKey = (String, String);
pub type TestCatalogObjectLock = Arc<tokio::sync::RwLock<()>>;
pub type TestCatalogObjectLocks = Arc<tokio::sync::Mutex<BTreeMap<TestCatalogObjectLockKey, TestCatalogObjectLock>>>;

#[derive(Clone, Default)]
pub struct TestCatalogObjectPause {
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl TestCatalogObjectPause {
    pub async fn wait_started(&self) {
        self.started.notified().await;
    }

    pub fn release(&self) {
        self.release.notify_one();
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct TestCatalogWorkerContext {
    pub access_key: Option<String>,
    pub operation: Option<&'static str>,
    pub span_name: Option<&'static str>,
}

#[derive(Default)]
pub struct TestCatalogObjectState {
    pub bucket_handles: BTreeMap<String, BucketHandle>,
    pub observed_worker_contexts: Option<Vec<TestCatalogWorkerContext>>,
    pub absence_batches: Option<Vec<Vec<String>>>,
    pub objects: BTreeMap<(String, String), TestCatalogObjectRecord>,
    pub etagless_objects: BTreeSet<(String, String)>,
    pub fail_read_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub pause_before_read_attempts: BTreeMap<(String, String), BTreeMap<usize, TestCatalogObjectPause>>,
    pub pause_read_attempts: BTreeMap<(String, String), BTreeMap<usize, TestCatalogObjectPause>>,
    pub read_attempts: BTreeMap<(String, String), usize>,
    pub read_limits: Vec<((String, String), usize)>,
    pub list_page_overrides: BTreeMap<(String, String), std::collections::VecDeque<TableCatalogObjectListPage>>,
    pub list_page_pauses: BTreeMap<(String, String), std::collections::VecDeque<TestCatalogObjectPause>>,
    pub fail_put_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub fail_after_put_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub pause_put_attempts: BTreeMap<(String, String), BTreeMap<usize, TestCatalogObjectPause>>,
    pub fail_delete_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub fail_after_delete_attempts: BTreeMap<(String, String), BTreeSet<usize>>,
    pub pause_delete_attempts: BTreeMap<(String, String), BTreeMap<usize, TestCatalogObjectPause>>,
    pub put_attempts: BTreeMap<(String, String), usize>,
    pub delete_attempts: BTreeMap<(String, String), usize>,
    pub write_lock_acquisitions: BTreeMap<(String, String), usize>,
    pub read_lock_acquisitions: BTreeMap<(String, String), usize>,
    pub read_calls: usize,
    pub read_bytes: usize,
    pub metadata_calls: usize,
    pub pause_metadata: BTreeMap<(String, String), TestCatalogObjectPause>,
    pub list_calls: usize,
    pub list_page_raw_objects: usize,
    pub list_page_limits: Vec<usize>,
    pub failed_inventory_prefixes: BTreeSet<String>,
    pub inventory_overrides: BTreeMap<String, Vec<TableCatalogCleanupObject>>,
    pub next_etag: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TestCatalogObjectRecord {
    pub body_revision: Option<Uuid>,
    pub data: Vec<u8>,
    pub etag: String,
    pub mod_time: Option<OffsetDateTime>,
}

pub struct TestCatalogCleanupPublication {
    table_bucket: String,
    guards: Mutex<Vec<TableCatalogLockGuard>>,
}

impl TestCatalogCleanupPublication {
    fn is_held(&self) -> bool {
        let guards = self.guards.lock().expect("cleanup publication guards");
        !guards.is_empty() && guards.iter().all(|guard| !guard.is_lock_lost())
    }
}

impl TestCatalogObjectBackend {
    pub async fn with_held_cleanup_publication(&self, table_bucket: &str) -> TableCatalogStoreResult<Self> {
        let paths = TableCatalogObjectPaths::default();
        let guards = vec![
            self.acquire_read_lock(RUSTFS_META_BUCKET, &paths.catalog_backup_global_fence_lock_path())
                .await?,
            self.acquire_read_lock(RUSTFS_META_BUCKET, &paths.catalog_backup_fence_lock_path(table_bucket))
                .await?,
            self.acquire_write_lock(table_bucket, &default_table_bucket_publication_lock_path())
                .await?,
        ];
        Ok(Self {
            cleanup_publication: Some(Arc::new(TestCatalogCleanupPublication {
                table_bucket: table_bucket.to_string(),
                guards: Mutex::new(guards),
            })),
            ..self.clone()
        })
    }

    pub async fn seed_table_metadata(&self, entry: &TableEntry, locations: &[&str]) {
        let mut metadata = table_metadata_json(&entry.table_uuid, &entry.warehouse_location);
        metadata["format-version"] = serde_json::json!(entry.format_version);
        if entry.format_version == 1 {
            metadata["schema"] = metadata["schemas"][0].clone();
            metadata["partition-spec"] = serde_json::json!([]);
        }
        let bytes = serde_json::to_vec(&metadata).expect("test metadata should serialize");
        for location in locations {
            self.seed_object(&entry.table_bucket, location, bytes.clone()).await;
        }
    }

    pub async fn seed_object(&self, bucket: &str, object: &str, data: Vec<u8>) {
        self.seed_object_with_mod_time(bucket, object, data, Some(OffsetDateTime::UNIX_EPOCH))
            .await;
    }

    pub async fn seed_object_with_mod_time(&self, bucket: &str, object: &str, data: Vec<u8>, mod_time: Option<OffsetDateTime>) {
        let mut state = self.state.lock().await;
        let etag = state.next_etag();
        state.objects.insert(
            (bucket.to_string(), object.to_string()),
            TestCatalogObjectRecord {
                body_revision: Some(Uuid::new_v4()),
                data,
                etag,
                mod_time,
            },
        );
    }

    pub async fn fail_put_attempt(&self, bucket: &str, object: &str, attempt: usize) {
        let mut state = self.state.lock().await;
        state
            .fail_put_attempts
            .entry((bucket.to_string(), object.to_string()))
            .or_default()
            .insert(attempt);
    }

    pub async fn fail_delete_attempt(&self, bucket: &str, object: &str, attempt: usize) {
        let mut state = self.state.lock().await;
        state
            .fail_delete_attempts
            .entry((bucket.to_string(), object.to_string()))
            .or_default()
            .insert(attempt);
    }

    pub async fn list_call_count(&self) -> usize {
        self.state.lock().await.list_calls
    }

    pub async fn read_call_count(&self) -> usize {
        self.state.lock().await.read_calls
    }

    pub async fn metadata_call_count(&self) -> usize {
        self.state.lock().await.metadata_calls
    }

    pub async fn reset_call_counts(&self) {
        let mut state = self.state.lock().await;
        state.read_calls = 0;
        state.read_bytes = 0;
        state.metadata_calls = 0;
        state.list_calls = 0;
    }

    async fn overridden_list_page(&self, bucket: &str, prefix: &str) -> Option<TableCatalogObjectListPage> {
        let pause = self
            .state
            .lock()
            .await
            .list_page_pauses
            .get_mut(&(bucket.to_string(), prefix.to_string()))
            .and_then(std::collections::VecDeque::pop_front);
        if let Some(pause) = pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        let mut state = self.state.lock().await;
        let page = state
            .list_page_overrides
            .get_mut(&(bucket.to_string(), prefix.to_string()))
            .and_then(std::collections::VecDeque::pop_front);
        if page.is_some() {
            state.list_calls += 1;
        }
        page
    }

    pub async fn write_lock_acquisition_count(&self, bucket: &str, object: &str) -> usize {
        self.state
            .lock()
            .await
            .write_lock_acquisitions
            .get(&(bucket.to_string(), object.to_string()))
            .copied()
            .unwrap_or_default()
    }

    pub async fn read_lock_acquisition_count(&self, bucket: &str, object: &str) -> usize {
        self.state
            .lock()
            .await
            .read_lock_acquisitions
            .get(&(bucket.to_string(), object.to_string()))
            .copied()
            .unwrap_or_default()
    }

    pub async fn currently_held_locks(&self) -> Vec<(String, String)> {
        let locks = self.locks.lock().await;
        locks
            .iter()
            .filter(|(_, rwlock)| rwlock.try_write().is_err())
            .map(|(key, _)| key.clone())
            .collect()
    }

    pub async fn fail_next_read(&self, bucket: &str, object: &str) {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.read_attempts.get(&key).copied().unwrap_or_default() + 1;
        state.fail_read_attempts.entry(key).or_default().insert(next_attempt);
    }

    pub async fn pause_next_list_page(&self, bucket: &str, prefix: &str) -> TestCatalogObjectPause {
        let pause = TestCatalogObjectPause::default();
        self.state
            .lock()
            .await
            .list_page_pauses
            .entry((bucket.to_string(), prefix.to_string()))
            .or_default()
            .push_back(pause.clone());
        pause
    }

    pub async fn pause_next_read(&self, bucket: &str, object: &str) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.read_attempts.get(&key).copied().unwrap_or_default() + 1;
        let pause = TestCatalogObjectPause::default();
        state
            .pause_read_attempts
            .entry(key)
            .or_default()
            .insert(next_attempt, pause.clone());
        pause
    }

    pub async fn pause_before_next_read(&self, bucket: &str, object: &str) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.read_attempts.get(&key).copied().unwrap_or_default() + 1;
        let pause = TestCatalogObjectPause::default();
        state
            .pause_before_read_attempts
            .entry(key)
            .or_default()
            .insert(next_attempt, pause.clone());
        pause
    }

    pub async fn omit_etag_for_object(&self, bucket: &str, object: &str) {
        self.state
            .lock()
            .await
            .etagless_objects
            .insert((bucket.to_string(), object.to_string()));
    }

    pub async fn last_read_limit(&self, bucket: &str, object: &str) -> Option<usize> {
        let key = (bucket.to_string(), object.to_string());
        self.state
            .lock()
            .await
            .read_limits
            .iter()
            .rev()
            .find_map(|(read_key, limit)| (read_key == &key).then_some(*limit))
    }

    pub async fn fail_next_put(&self, bucket: &str, object: &str) {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.put_attempts.get(&key).copied().unwrap_or_default() + 1;
        state.fail_put_attempts.entry(key).or_default().insert(next_attempt);
    }

    pub async fn fail_after_next_put(&self, bucket: &str, object: &str) {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.put_attempts.get(&key).copied().unwrap_or_default() + 1;
        state.fail_after_put_attempts.entry(key).or_default().insert(next_attempt);
    }

    pub async fn fail_after_next_delete(&self, bucket: &str, object: &str) {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.delete_attempts.get(&key).copied().unwrap_or_default() + 1;
        state.fail_after_delete_attempts.entry(key).or_default().insert(next_attempt);
    }

    pub async fn pause_next_put(&self, bucket: &str, object: &str) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.put_attempts.get(&key).copied().unwrap_or_default() + 1;
        Self::pause_put_attempt_unlocked(&mut state, key, next_attempt)
    }

    pub async fn pause_put_attempt(&self, bucket: &str, object: &str, attempt: usize) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        Self::pause_put_attempt_unlocked(&mut state, key, attempt)
    }

    fn pause_put_attempt_unlocked(
        state: &mut TestCatalogObjectState,
        key: (String, String),
        attempt: usize,
    ) -> TestCatalogObjectPause {
        let pause = TestCatalogObjectPause::default();
        state
            .pause_put_attempts
            .entry(key)
            .or_default()
            .insert(attempt, pause.clone());
        pause
    }

    pub async fn pause_next_delete(&self, bucket: &str, object: &str) -> TestCatalogObjectPause {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let next_attempt = state.delete_attempts.get(&key).copied().unwrap_or_default() + 1;
        Self::pause_delete_attempt_unlocked(&mut state, key, next_attempt)
    }

    fn pause_delete_attempt_unlocked(
        state: &mut TestCatalogObjectState,
        key: (String, String),
        attempt: usize,
    ) -> TestCatalogObjectPause {
        let pause = TestCatalogObjectPause::default();
        state
            .pause_delete_attempts
            .entry(key)
            .or_default()
            .insert(attempt, pause.clone());
        pause
    }

    pub async fn put_attempt_count(&self, bucket: &str, object: &str) -> usize {
        self.state
            .lock()
            .await
            .put_attempts
            .get(&(bucket.to_string(), object.to_string()))
            .copied()
            .unwrap_or_default()
    }
}

impl TestCatalogObjectBackend {
    async fn put_object_with_fence(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: TableCatalogPutPrecondition,
        fence: Option<&TableCatalogObjectMutationFence>,
    ) -> TableCatalogStoreResult<()> {
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        let mut fail_put_object_path = self.fail_put_object_path.lock().await;
        if fail_put_object_path.as_deref() == Some(object) {
            fail_put_object_path.take();
            return Err(TableCatalogStoreError::Internal("injected metadata write failure".to_string()));
        }
        drop(fail_put_object_path);

        let mut corrupt_put_object_path = self.corrupt_put_object_path.lock().await;
        let data = if corrupt_put_object_path.as_deref() == Some(object) {
            corrupt_put_object_path.take();
            b"{}".to_vec()
        } else {
            data
        };
        drop(corrupt_put_object_path);

        let key = (bucket.to_string(), object.to_string());
        let (attempt, pause) = {
            let mut state = self.state.lock().await;
            let attempt = {
                let attempts = state.put_attempts.entry(key.clone()).or_default();
                *attempts += 1;
                *attempts
            };
            if state
                .fail_put_attempts
                .get(&key)
                .is_some_and(|attempts| attempts.contains(&attempt))
            {
                return Err(TableCatalogStoreError::Internal(format!(
                    "injected put failure for {object} attempt {attempt}"
                )));
            }
            let pause = state
                .pause_put_attempts
                .get_mut(&key)
                .and_then(|attempts| attempts.remove(&attempt));
            (attempt, pause)
        };
        if let Some(pause) = pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }

        let result = {
            let mut state = self.state.lock().await;
            let precondition_failure = match &precondition {
                TableCatalogPutPrecondition::IfAbsent if state.objects.contains_key(&key) => {
                    Some(TableCatalogStoreError::Conflict(format!("object already exists: {object}")))
                }
                TableCatalogPutPrecondition::IfMatch(expected) => match state.objects.get(&key) {
                    None => Some(TableCatalogStoreError::Conflict(format!("object is missing: {object}"))),
                    Some(current) if &current.etag != expected => {
                        Some(TableCatalogStoreError::Conflict(format!("object changed: {object}")))
                    }
                    Some(_) => None,
                },
                _ => None,
            };
            if let Some(err) = precondition_failure {
                Err(err)
            } else {
                if let Some(fence) = fence {
                    fence.ensure_held()?;
                }
                let etag = if self.content_addressed_etags {
                    content_etag(&data)
                } else {
                    state.next_etag()
                };
                state.objects.insert(
                    key.clone(),
                    TestCatalogObjectRecord {
                        body_revision: Some(Uuid::new_v4()),
                        data,
                        etag,
                        mod_time: Some(OffsetDateTime::now_utc()),
                    },
                );
                if state
                    .fail_after_put_attempts
                    .get(&key)
                    .is_some_and(|attempts| attempts.contains(&attempt))
                {
                    Err(TableCatalogStoreError::Internal(format!(
                        "injected post-commit put failure for {object} attempt {attempt}"
                    )))
                } else {
                    Ok(())
                }
            }
        };
        if let Some(barrier) = &self.put_object_barrier {
            barrier.wait().await;
        }
        result?;
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        Ok(())
    }

    async fn delete_object_if_match_with_fence(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
        fence: Option<&TableCatalogObjectMutationFence>,
    ) -> TableCatalogStoreResult<()> {
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let attempt = {
            let attempts = state.delete_attempts.entry(key.clone()).or_default();
            *attempts += 1;
            *attempts
        };
        if state
            .fail_delete_attempts
            .get(&key)
            .is_some_and(|attempts| attempts.contains(&attempt))
        {
            return Err(TableCatalogStoreError::Internal(format!(
                "injected delete failure for {object} attempt {attempt}"
            )));
        }
        let pause = state
            .pause_delete_attempts
            .get_mut(&key)
            .and_then(|attempts| attempts.remove(&attempt));
        if let Some(pause) = pause {
            drop(state);
            pause.started.notify_one();
            pause.release.notified().await;
            state = self.state.lock().await;
        }
        match state.objects.get(&key) {
            None => {
                return Err(TableCatalogStoreError::Conflict(format!(
                    "conditionally delete catalog object: {bucket}/{object} disappeared before cleanup"
                )));
            }
            Some(record) if record.etag != expected_etag => {
                return Err(TableCatalogStoreError::Conflict(format!(
                    "conditionally delete catalog object: {bucket}/{object} changed before cleanup"
                )));
            }
            Some(_) => {}
        }
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        state.objects.remove(&key);
        if state
            .fail_after_delete_attempts
            .get(&key)
            .is_some_and(|attempts| attempts.contains(&attempt))
        {
            return Err(TableCatalogStoreError::Internal(format!(
                "injected post-commit delete failure for {object} attempt {attempt}"
            )));
        }
        if let Some(fence) = fence {
            fence.ensure_held()?;
        }
        Ok(())
    }
}

impl TestCatalogObjectState {
    pub fn next_etag(&mut self) -> String {
        self.next_etag += 1;
        format!("etag-{}", self.next_etag)
    }
}

#[async_trait::async_trait]
impl TableCatalogObjectBackend for TestCatalogObjectBackend {
    async fn revalidate_bucket_handle(&self, expected: &BucketHandle) -> TableCatalogStoreResult<()> {
        if self
            .state
            .lock()
            .await
            .bucket_handles
            .get(expected.storage_bucket_id().as_str())
            != Some(expected)
        {
            return Err(TableCatalogStoreError::Conflict("test bucket identity changed".to_string()));
        }
        Ok(())
    }

    async fn acquire_bucket_lifecycle_read(&self, expected: &BucketHandle) -> TableCatalogStoreResult<TableCatalogLockGuard> {
        let guard = self.acquire_read_lock(expected.storage_bucket_id().as_str(), "").await?;
        self.revalidate_bucket_handle(expected).await?;
        Ok(guard)
    }

    async fn read_managed_candidate(
        &self,
        bucket: &BucketHandle,
        metadata: &CatalogMetadataRef,
        max_size: usize,
        lifecycle: &mut TableCatalogLockGuard,
    ) -> TableCatalogStoreResult<Option<TableCatalogObject>> {
        self.revalidate_bucket_handle(bucket).await?;
        if lifecycle.is_lock_lost() {
            return Err(TableCatalogStoreError::Unavailable("test lifecycle guard was lost".to_string()));
        }
        self.read_object_limited(bucket.storage_bucket_id().as_str(), metadata.object_key().as_str(), max_size)
            .await
    }

    async fn read_table_bucket_incarnation(&self, _bucket: &str) -> TableCatalogStoreResult<Uuid> {
        Ok(Uuid::from_u128(0x8b35cb4c5b7640babb83112be429b79c))
    }
    fn registration_cache(&self) -> Option<TableCatalogRegistrationCache> {
        Some(self.registration_cache.clone())
    }

    fn table_bucket_commit_publication_is_held(&self, table_bucket: &str) -> bool {
        self.cleanup_publication
            .as_ref()
            .is_some_and(|publication| publication.table_bucket == table_bucket && publication.is_held())
    }

    fn catalog_migration_read_permit_status(&self) -> Option<bool> {
        self.cleanup_publication.as_ref().map(|publication| publication.is_held())
    }

    fn table_commit_object_mutation_fence(&self) -> Option<TableCatalogObjectMutationFence> {
        self.cleanup_publication.as_ref().and_then(|publication| {
            let guards = publication.guards.lock().expect("cleanup publication guards");
            (!guards.is_empty()).then(|| {
                TableCatalogObjectMutationFence::from_signals(guards.iter().map(TableCatalogLockGuard::lock_lost_signal))
            })
        })
    }

    fn complete_table_commit_publication(&self) {
        if let Some(publication) = &self.cleanup_publication {
            publication.guards.lock().expect("cleanup publication guards").clear();
        }
    }

    async fn read_object(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<Option<TableCatalogObject>> {
        let _read_guard = if self.serialize_object_reads {
            Some(self.acquire_read_lock(bucket, object).await?)
        } else {
            None
        };
        let mut missing_read_object_path = self.missing_read_object_path.lock().await;
        if missing_read_object_path.as_deref() == Some(object) {
            missing_read_object_path.take();
            return Ok(None);
        }
        drop(missing_read_object_path);

        let mut fail_read_object_path = self.fail_read_object_path.lock().await;
        if fail_read_object_path.as_deref() == Some(object) {
            fail_read_object_path.take();
            return Err(TableCatalogStoreError::Internal("private generated metadata read failure".to_string()));
        }
        drop(fail_read_object_path);

        let key = (bucket.to_string(), object.to_string());
        if self.reject_reads_while_write_locked {
            let lock = self.locks.lock().await.get(&key).cloned();
            if lock.as_ref().is_some_and(|lock| lock.try_read().is_err()) {
                return Err(TableCatalogStoreError::Internal(format!(
                    "catalog read attempted while its write lock is held: {object}"
                )));
            }
        }
        let (attempt, pause_before) = {
            let mut state = self.state.lock().await;
            state.read_calls += 1;
            if let Some(observations) = state.observed_worker_contexts.as_mut() {
                observations.push(TestCatalogWorkerContext {
                    access_key: rustfs_keystone::KEYSTONE_CREDENTIALS
                        .try_with(|credentials| credentials.as_ref().map(|credentials| credentials.access_key.clone()))
                        .ok()
                        .flatten(),
                    operation: rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_name(),
                    span_name: tracing::Span::current().metadata().map(|metadata| metadata.name()),
                });
            }
            let attempt = {
                let attempts = state.read_attempts.entry(key.clone()).or_default();
                *attempts += 1;
                *attempts
            };
            if state
                .fail_read_attempts
                .get(&key)
                .is_some_and(|attempts| attempts.contains(&attempt))
            {
                return Err(TableCatalogStoreError::Internal(format!(
                    "injected read failure for {object} attempt {attempt}"
                )));
            }
            let pause = state
                .pause_before_read_attempts
                .get_mut(&key)
                .and_then(|attempts| attempts.remove(&attempt));
            (attempt, pause)
        };
        if let Some(pause) = pause_before {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        let (result, pause) = {
            let mut state = self.state.lock().await;
            let etagless = state.etagless_objects.contains(&key);
            let result = state.objects.get(&key).map(|record| TableCatalogObject {
                body_revision: record.body_revision,
                data: record.data.clone(),
                etag: (!etagless).then(|| record.etag.clone()),
                mod_time: record.mod_time,
            });
            state.read_bytes += result.as_ref().map_or(0, |object| object.data.len());
            let pause = state
                .pause_read_attempts
                .get_mut(&key)
                .and_then(|attempts| attempts.remove(&attempt));
            (result, pause)
        };
        if let Some(pause) = pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        Ok(result)
    }

    async fn read_object_unlocked(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<Option<TableCatalogObject>> {
        let mut backend = self.clone();
        backend.reject_reads_while_write_locked = false;
        backend.serialize_object_reads = false;
        backend.read_object(bucket, object).await
    }

    async fn read_object_limited(
        &self,
        bucket: &str,
        object: &str,
        max_size: usize,
    ) -> TableCatalogStoreResult<Option<TableCatalogObject>> {
        self.state
            .lock()
            .await
            .read_limits
            .push(((bucket.to_string(), object.to_string()), max_size));
        let result = self.read_object(bucket, object).await?;
        if result.as_ref().is_some_and(|object| object.data.len() > max_size) {
            return Err(TableCatalogStoreError::Invalid(format!(
                "catalog object {bucket}/{object} exceeds the maximum size of {max_size} bytes"
            )));
        }
        Ok(result)
    }

    async fn object_metadata(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<Option<TableCatalogObjectMetadata>> {
        let pause = self
            .state
            .lock()
            .await
            .pause_metadata
            .remove(&(bucket.to_string(), object.to_string()));
        if let Some(pause) = pause {
            pause.started.notify_one();
            pause.release.notified().await;
        }
        let mut state = self.state.lock().await;
        state.metadata_calls += 1;
        let key = (bucket.to_string(), object.to_string());
        let etagless = state.etagless_objects.contains(&key);
        let metadata = state.objects.get(&key).map(|record| TableCatalogObjectMetadata {
            body_revision: record.body_revision,
            etag: (!etagless).then(|| record.etag.clone()),
            mod_time: record.mod_time,
            size: record.data.len() as u64,
        });
        drop(state);
        Ok(metadata)
    }

    async fn object_metadata_unlocked(
        &self,
        bucket: &str,
        object: &str,
    ) -> TableCatalogStoreResult<Option<TableCatalogObjectMetadata>> {
        // Match the ECStore stat path while publication already holds the object lock.
        self.object_metadata(bucket, object).await
    }

    async fn try_confirm_objects_absent(&self, bucket: &str, objects: &[&str]) -> bool {
        let mut state = self.state.lock().await;
        let Some(batches) = state.absence_batches.as_mut() else {
            return false;
        };
        batches.push(objects.iter().map(|key| (*key).to_owned()).collect());
        objects
            .iter()
            .all(|key| !state.objects.contains_key(&(bucket.to_owned(), (*key).to_owned())))
    }

    async fn object_exists(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<bool> {
        let state = self.state.lock().await;
        Ok(state.objects.contains_key(&(bucket.to_string(), object.to_string())))
    }

    async fn put_object(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: TableCatalogPutPrecondition,
    ) -> TableCatalogStoreResult<()> {
        self.put_object_with_fence(bucket, object, data, precondition, None).await
    }

    async fn put_object_fenced(
        &self,
        bucket: &str,
        object: &str,
        data: Vec<u8>,
        precondition: TableCatalogPutPrecondition,
        fence: &TableCatalogObjectMutationFence,
    ) -> TableCatalogStoreResult<()> {
        self.put_object_with_fence(bucket, object, data, precondition, Some(fence))
            .await
    }

    async fn delete_object(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<()> {
        let mut state = self.state.lock().await;
        let key = (bucket.to_string(), object.to_string());
        let attempt = {
            let attempts = state.delete_attempts.entry(key.clone()).or_default();
            *attempts += 1;
            *attempts
        };
        if state
            .fail_delete_attempts
            .get(&key)
            .is_some_and(|attempts| attempts.contains(&attempt))
        {
            return Err(TableCatalogStoreError::Internal(format!(
                "injected delete failure for {object} attempt {attempt}"
            )));
        }
        state.objects.remove(&key);
        if state
            .fail_after_delete_attempts
            .get(&key)
            .is_some_and(|attempts| attempts.contains(&attempt))
        {
            return Err(TableCatalogStoreError::Internal(format!(
                "injected post-commit delete failure for {object} attempt {attempt}"
            )));
        }
        Ok(())
    }

    async fn delete_object_if_match(&self, bucket: &str, object: &str, expected_etag: &str) -> TableCatalogStoreResult<()> {
        self.delete_object_if_match_with_fence(bucket, object, expected_etag, None)
            .await
    }

    async fn delete_object_if_match_fenced(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
        fence: &TableCatalogObjectMutationFence,
    ) -> TableCatalogStoreResult<()> {
        self.delete_object_if_match_with_fence(bucket, object, expected_etag, Some(fence))
            .await
    }

    async fn delete_object_if_match_fenced_for_incarnation(
        &self,
        bucket: &str,
        object: &str,
        expected_etag: &str,
        _expected_incarnation_id: Uuid,
        fence: &TableCatalogObjectMutationFence,
    ) -> TableCatalogStoreResult<()> {
        self.delete_object_if_match_fenced(bucket, object, expected_etag, fence).await
    }

    async fn list_objects(&self, bucket: &str, prefix: &str) -> TableCatalogStoreResult<Vec<String>> {
        let mut state = self.state.lock().await;
        state.list_calls += 1;
        Ok(state
            .objects
            .keys()
            .filter(|(entry_bucket, object)| entry_bucket == bucket && object.starts_with(prefix))
            .map(|(_, object)| object.clone())
            .collect())
    }

    async fn list_objects_page(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<&str>,
        limit: NonZeroUsize,
    ) -> TableCatalogStoreResult<TableCatalogObjectListPage> {
        if let Some(page) = self.overridden_list_page(bucket, prefix).await {
            let mut state = self.state.lock().await;
            state.list_page_raw_objects += page.objects.len();
            state.list_page_limits.push(limit.get());
            return Ok(page);
        }
        let mut objects = self.list_objects(bucket, prefix).await?;
        objects.sort();
        if let Some(start_after) = start_after {
            objects.retain(|object| object.as_str() > start_after);
        }
        let is_truncated = objects.len() > limit.get();
        objects.truncate(limit.get());
        {
            let mut state = self.state.lock().await;
            state.list_page_raw_objects += objects.len();
            state.list_page_limits.push(limit.get());
        }
        Ok(TableCatalogObjectListPage { objects, is_truncated })
    }

    async fn list_table_entry_objects_page(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<&str>,
        limit: NonZeroUsize,
    ) -> TableCatalogStoreResult<TableCatalogObjectListPage> {
        if let Some(page) = self.overridden_list_page(bucket, prefix).await {
            return Ok(page);
        }
        // This in-memory backend has no erasure replicas. Production selects
        // candidates before metadata I/O and then proves each key at read quorum.
        let mut inventory = self.list_objects_for_cleanup(bucket, prefix).await?;
        inventory.retain(|object| object.key.rsplit('/').next() == Some(TABLE_ENTRY_FILE));
        if inventory
            .iter()
            .any(|object| object.version_id.is_some() || object.delete_marker)
        {
            return Err(TableCatalogStoreError::Unavailable("versioned table ownership entry".to_string()));
        }
        let mut objects = inventory.into_iter().map(|object| object.key).collect::<Vec<_>>();
        objects.sort();
        objects.retain(|object| start_after.is_none_or(|after| object.as_str() > after));
        let is_truncated = objects.len() >= limit.get();
        objects.truncate(limit.get());
        Ok(TableCatalogObjectListPage { objects, is_truncated })
    }

    async fn list_objects_for_cleanup(
        &self,
        bucket: &str,
        prefix: &str,
    ) -> TableCatalogStoreResult<Vec<TableCatalogCleanupObject>> {
        let mut state = self.state.lock().await;
        state.list_calls += 1;
        if state.failed_inventory_prefixes.contains(prefix) {
            return Err(TableCatalogStoreError::Unavailable(
                "injected authoritative inventory failure".to_string(),
            ));
        }
        if let Some(objects) = state.inventory_overrides.get(prefix) {
            return Ok(objects.clone());
        }
        Ok(state
            .objects
            .iter()
            .filter(|((entry_bucket, object), _)| entry_bucket == bucket && object.starts_with(prefix))
            .map(|(key, record)| TableCatalogCleanupObject {
                key: key.1.clone(),
                version_id: None,
                etag: (!state.etagless_objects.contains(key)).then(|| record.etag.clone()),
                delete_marker: false,
                mod_time: record.mod_time,
            })
            .collect())
    }

    async fn list_catalog_objects_page(
        &self,
        bucket: &str,
        prefix: &str,
        start_after: Option<&str>,
        limit: NonZeroUsize,
    ) -> TableCatalogStoreResult<TableCatalogCleanupPage> {
        // Only this in-memory fixture materializes the complete inventory.
        // The production adapter uses a bounded authoritative storage page.
        let mut objects = self.list_objects_for_cleanup(bucket, prefix).await?;
        objects.sort_by(|left, right| left.key.cmp(&right.key));
        objects.retain(|object| start_after.is_none_or(|after| object.key.as_str() > after));
        // Production stops on a full page without consuming lookahead. Only
        // a subsequent shorter (possibly empty) page proves EOF.
        let is_truncated = objects.len() >= limit.get();
        objects.truncate(limit.get());
        Ok(TableCatalogCleanupPage { objects, is_truncated })
    }

    async fn list_catalog_identifier_tree_leaves_page(
        &self,
        bucket: &str,
        prefix: &str,
        leaf: &str,
        start_after: Option<&str>,
        limit: NonZeroUsize,
    ) -> TableCatalogStoreResult<TableCatalogCleanupPage> {
        let mut objects = self.list_objects_for_cleanup(bucket, prefix).await?;
        objects.retain(|object| {
            let Some(relative) = object.key.strip_prefix(prefix) else {
                return false;
            };
            let mut components = relative.split('/');
            components.next_back() == Some(leaf)
                && components.all(|part| {
                    !part.is_empty()
                        && part
                            .bytes()
                            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
                })
        });
        objects.sort_by(|left, right| left.key.cmp(&right.key));
        objects.retain(|object| start_after.is_none_or(|after| object.key.as_str() > after));
        let is_truncated = objects.len() >= limit.get();
        objects.truncate(limit.get());
        Ok(TableCatalogCleanupPage { objects, is_truncated })
    }

    async fn ensure_no_multipart_uploads(&self, _bucket: &str) -> TableCatalogStoreResult<()> {
        Ok(())
    }

    async fn acquire_write_lock(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<TableCatalogLockGuard> {
        self.lock_attempts.lock().await.push((bucket.to_string(), object.to_string()));
        {
            let mut state = self.state.lock().await;
            *state
                .write_lock_acquisitions
                .entry((bucket.to_string(), object.to_string()))
                .or_default() += 1;
        }
        let injected_error = {
            let mut failure = self.fail_write_lock_path.lock().await;
            if failure.as_ref().is_some_and(|(path, _)| path == object) {
                failure.take().map(|(_, error)| error)
            } else {
                None
            }
        };
        if let Some(error) = injected_error {
            return Err(error);
        }
        let lock = {
            let mut locks = self.locks.lock().await;
            locks
                .entry((bucket.to_string(), object.to_string()))
                .or_insert_with(|| std::sync::Arc::new(tokio::sync::RwLock::new(())))
                .clone()
        };
        Ok(TableCatalogLockGuard::stable(lock.write_owned().await))
    }

    async fn acquire_read_lock(&self, bucket: &str, object: &str) -> TableCatalogStoreResult<TableCatalogLockGuard> {
        // The admin fake implemented only acquire_write_lock, so the trait's
        // default read->write delegation made read acquisitions observable in
        // lock_attempts as well; keep that (backlog#1837 PR2).
        self.lock_attempts.lock().await.push((bucket.to_string(), object.to_string()));
        {
            let mut state = self.state.lock().await;
            *state
                .read_lock_acquisitions
                .entry((bucket.to_string(), object.to_string()))
                .or_default() += 1;
        }
        let lock = {
            let mut locks = self.locks.lock().await;
            locks
                .entry((bucket.to_string(), object.to_string()))
                .or_insert_with(|| std::sync::Arc::new(tokio::sync::RwLock::new(())))
                .clone()
        };
        Ok(TableCatalogLockGuard::stable(lock.read_owned().await))
    }
}

fn content_etag(data: &[u8]) -> String {
    use sha2::Digest;
    hex_simd::encode_to_string(sha2::Sha256::digest(data), hex_simd::AsciiCase::Lower)
}

/// Admin-handler-test conveniences carried over from the former
/// TestTableCatalogObjectBackend (backlog#1837 PR2): content-addressed etags
/// (sha256), direct record insertion, and lock observability.
impl TestCatalogObjectBackend {
    /// Fake with the admin fixtures' content-addressed etag semantics.
    pub fn content_addressed() -> Self {
        Self {
            content_addressed_etags: true,
            ..Self::default()
        }
    }

    pub async fn put_bytes(&self, bucket: &str, object: &str, data: Vec<u8>) {
        let etag = content_etag(&data);
        self.state.lock().await.objects.insert(
            (bucket.to_string(), object.to_string()),
            TestCatalogObjectRecord {
                body_revision: Some(Uuid::new_v4()),
                data,
                etag,
                mod_time: None,
            },
        );
    }

    pub async fn put_json(&self, bucket: &str, object: &str, value: serde_json::Value) {
        self.put_json_with_mod_time(bucket, object, value, None).await;
    }

    pub async fn put_json_with_mod_time(
        &self,
        bucket: &str,
        object: &str,
        value: serde_json::Value,
        mod_time: Option<OffsetDateTime>,
    ) {
        let data = serde_json::to_vec(&value).expect("metadata JSON should serialize");
        let etag = content_etag(&data);
        self.state.lock().await.objects.insert(
            (bucket.to_string(), object.to_string()),
            TestCatalogObjectRecord {
                body_revision: Some(Uuid::new_v4()),
                data,
                etag,
                mod_time,
            },
        );
    }

    pub async fn write_lock_is_held(&self, bucket: &str, object: &str) -> bool {
        let lock = self
            .locks
            .lock()
            .await
            .get(&(bucket.to_string(), object.to_string()))
            .cloned();
        lock.is_some_and(|lock| lock.try_write_owned().is_err())
    }

    pub async fn wait_for_lock_attempts(&self, count: usize) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if self.lock_attempts.lock().await.len() >= count {
                    return;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("lock acquisition attempts should be observable");
    }

    pub async fn fail_next_write_lock(&self, object: impl Into<String>, error: TableCatalogStoreError) {
        *self.fail_write_lock_path.lock().await = Some((object.into(), error));
    }
}

#[derive(Clone, Default)]
pub struct TestCatalogPublishPause {
    started: Arc<tokio::sync::Notify>,
    release: Arc<tokio::sync::Notify>,
}

impl TestCatalogPublishPause {
    pub async fn enter_and_wait(&self) {
        self.started.notify_one();
        self.release.notified().await;
    }

    pub async fn wait_started(&self) {
        self.started.notified().await;
    }

    pub fn release(&self) {
        self.release.notify_one();
    }
}

pub fn test_bucket_entry(bucket: &str) -> TableBucketEntry {
    TableBucketEntry {
        vector_bucket_binding: None,
        version: TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        catalog_type: TABLE_BUCKET_CATALOG_TYPE.to_string(),
        warehouse_root: format!("s3://{bucket}/"),
        state: TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        active_rename_id: None,
        created_at: None,
        updated_at: None,
    }
}

pub fn test_namespace_entry(bucket: &str, namespace: &Namespace) -> NamespaceEntry {
    NamespaceEntry {
        version: TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        namespace_id: namespace.storage_id(),
        state: TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        created_at: None,
        updated_at: None,
    }
}

pub fn test_table_entry(bucket: &str, namespace: &Namespace, table: &IdentifierSegment, metadata_location: String) -> TableEntry {
    TableEntry {
        vector_maintenance_binding: None,
        vector_index_definition: None,
        purge: None,
        vector_head_binding: None,
        version: TABLE_CATALOG_ENTRY_VERSION,
        table_bucket: bucket.to_string(),
        namespace: namespace.public_name(),
        table: table.as_str().to_string(),
        table_id: "table-id".to_string(),
        table_uuid: "table-uuid".to_string(),
        format: "ICEBERG".to_string(),
        format_version: 2,
        warehouse_location: format!("s3://{bucket}/tables/table-id"),
        metadata_location,
        version_token: "token-v1".to_string(),
        generation: 1,
        state: TableCatalogEntryState::Active,
        properties: BTreeMap::new(),
        created_at: None,
        updated_at: None,
    }
}
