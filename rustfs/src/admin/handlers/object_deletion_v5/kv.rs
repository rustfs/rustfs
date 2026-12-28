// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! KV entries have no S3 version IDs. Select the exact local entries before
//! admission and never reconstruct those selections from a later listing.

use super::super::admin_v5::etag_mismatch;
use super::super::kv_overview::{binding_etag, verify_binding};
use super::receipt::{Outcome, Receipt};
use super::*;
use crate::admin::runtime_sources::current_object_store_handle;
use crate::admin::storage_api::bucket::metadata_sys::{BucketEngineSnapshot, read_scoped_engine_snapshot};
use crate::admin::storage_api::error::StorageError;
use crate::bucket_engine::{BoundBucket, dispatch};
use rustfs_bucket_engine::{EngineError, EngineObjectOperation, PreparedLocalDelete};
use rustfs_s3_types::s3_error;

pub(super) struct Binding {
    snapshot: BucketEngineSnapshot,
    bound: Arc<BoundBucket>,
}

enum SelectedEntry {
    Ready(Item, PreparedLocalDelete),
    Skipped(Outcome),
}

pub(super) struct Plan {
    binding: Binding,
    entries: Vec<SelectedEntry>,
}

fn attached(store: &Arc<ECStore>, bucket: &str, bound: &Arc<BoundBucket>) -> bool {
    current_object_store_handle().is_some_and(|active| Arc::ptr_eq(&active, store))
        && dispatch::bound_bucket(bucket)
            .ok()
            .flatten()
            .is_some_and(|current| Arc::ptr_eq(&current, bound))
}

impl Binding {
    pub(super) async fn observe(store: &Arc<ECStore>, bucket: &str, expected: &str) -> S3Result<Self> {
        let snapshot = read_scoped_engine_snapshot(store, bucket)
            .await
            .map_err(|error| match error {
                StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
                _ => unavailable(),
            })?
            .ok_or_else(invalid)?;
        if binding_etag(bucket, &snapshot) != expected {
            return Err(etag_mismatch());
        }
        let bound = dispatch::bound_bucket(bucket)?.ok_or_else(unavailable)?;
        verify_binding(bucket, &snapshot, &bound)?;
        let descriptor = bound.engine.descriptor();
        if descriptor.name.as_str() != "kv-cache"
            || bound.context.binding.engine != descriptor.name
            || !descriptor.capabilities.serves(EngineObjectOperation::DeleteObject)
            || !attached(store, bucket, &bound)
        {
            return Err(unavailable());
        }
        Ok(Self { snapshot, bound })
    }

    pub(super) fn incarnation(&self) -> Uuid {
        self.snapshot.bucket_incarnation
    }

    pub(super) async fn prepare(self, req: &AdminRequest, store: &Arc<ECStore>, selection: &Selection) -> S3Result<Plan> {
        let Selection::Items(items) = selection else { return Err(invalid()) };
        let bucket = &self.bound.context.bucket;
        let mut entries = Vec::with_capacity(items.len());
        for item in items {
            let entry = match plan::authorize_item(req, bucket, item).await {
                Err(error) => SelectedEntry::Skipped(plan::classify(error)),
                Ok(_) => match self.bound.engine.prepare_local_delete(&self.bound.context, &item.object) {
                    Ok(delete) => SelectedEntry::Ready(item.clone(), delete),
                    Err(EngineError::NotFound) => SelectedEntry::Skipped(Outcome::Changed),
                    Err(_) => return Err(unavailable()),
                },
            };
            entries.push(entry);
        }
        if !attached(store, bucket, &self.bound)
            || read_scoped_engine_snapshot(store, bucket)
                .await
                .map_err(|_| unavailable())?
                .as_ref()
                != Some(&self.snapshot)
        {
            return Err(etag_mismatch());
        }
        Ok(Plan { binding: self, entries })
    }

    async fn delete(
        &self,
        req: &mut AdminRequest,
        store: &Arc<ECStore>,
        worker: &Worker,
        receipt: &Receipt,
        item: Item,
        delete: PreparedLocalDelete,
    ) -> S3Result<Outcome> {
        let live = authenticate_settings_request(req).await?;
        if !Arc::ptr_eq(store, &live) || Key::new(&live, caller_digest(req)?, receipt.key.id()) != receipt.key {
            return Err(s3_error!(AccessDenied));
        }
        let bucket = &receipt.bucket;
        plan::authorize_item(req, bucket, &item).await?;
        // Authentication may re-enter metadata. Finish it before locking, then
        // transfer all fences to the blocking task so cancellation cannot drop
        // them while the drive writer is still appending the tombstone.
        let fence = BucketSettingsSnapshot::fence_engine_revision(store, bucket, &self.snapshot)
            .await
            .map_err(|error| match error {
                StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => s3_error!(PreconditionFailed),
                _ => unavailable(),
            })?;
        let bound = self.bound.clone();
        let cancelled = worker.cancellation();
        tokio::task::spawn_blocking(move || {
            if cancelled.is_cancelled() {
                return Ok(Outcome::Cancelled);
            }
            let bucket = &bound.context.bucket;
            if !single_node_deployment(&live) || !fence.is_current(&live, bucket) || !attached(&live, bucket, &bound) {
                return Ok(Outcome::Changed);
            }
            match delete() {
                Ok(true) => Ok(Outcome::Deleted),
                Ok(false) => Ok(Outcome::Changed),
                Err(_) => Err(unavailable()),
            }
        })
        .await
        .map_err(|_| unavailable())?
    }
}

impl Plan {
    async fn execute(self, req: &mut AdminRequest, store: &Arc<ECStore>, worker: &Worker, receipt: &Receipt) -> S3Result<()> {
        let total = self.entries.len();
        receipt.start(store, total).await?;
        let mut entries = self.entries.into_iter();
        for offset in (0..total).step_by(PAGE) {
            let mut outcomes = Vec::with_capacity(PAGE);
            for entry in entries.by_ref().take(PAGE) {
                outcomes.push(match entry {
                    _ if worker.cancelled() => Outcome::Cancelled,
                    SelectedEntry::Skipped(outcome) => outcome,
                    SelectedEntry::Ready(item, delete) => self
                        .binding
                        .delete(req, store, worker, receipt, item, delete)
                        .await
                        .unwrap_or_else(plan::classify),
                });
            }
            receipt.publish(store, offset, outcomes).await?;
        }
        Ok(())
    }

    pub(super) async fn run(self, mut req: AdminRequest, store: Arc<ECStore>, worker: Worker, receipt: Receipt) {
        let success = self.execute(&mut req, &store, &worker, &receipt).await.is_ok();
        let _ = receipt.finish(&store, success).await;
    }
}
