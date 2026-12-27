// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::receipt::{Outcome, Receipt};
use super::*;
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::app::RequestEnvelope;
use crate::app::metadata_listing::{self, MetadataListing};
use crate::app::object::shared::s3_response_version_id;
use crate::app::object_usecase::DefaultObjectUsecase;
use crate::storage::access_owned::{listing_multipart::authorize_list_objects_v2, object_misc::authorize_delete_object};
use crate::storage::storage_api::{
    StorageObjectInfo, contract::list::ListOperations as _, is_err_object_not_found, is_err_version_not_found,
};
use http::{HeaderMap, Method};
use rustfs_s3_types::s3_error;
use url::form_urlencoded;

pub(super) async fn authorize_item(req: &AdminRequest, bucket: &str, item: &Item) -> S3Result<RequestEnvelope> {
    let path = item.object.split('/').map(urlencoding::encode).collect::<Vec<_>>().join("/");
    let mut uri = format!("/{bucket}/{path}");
    if let Some(id) = &item.version_id {
        uri.push_str("?versionId=");
        uri.push_str(id);
    }
    let mut action =
        req.envelope()
            .fork_for_object_operation(Method::DELETE, uri.parse().map_err(|_| invalid())?, HeaderMap::new());
    authorize_delete_object(
        req.envelope().server_context().ok_or_else(unavailable)?,
        &mut action,
        bucket,
        &item.object,
        item.version_id.as_deref(),
    )
    .await?;
    Ok(action)
}

pub(super) async fn authorize_list(req: &AdminRequest, bucket: &str, prefix: &str, versions: bool) -> S3Result<()> {
    let query = {
        let mut q = form_urlencoded::Serializer::new(String::new());
        if versions {
            q.append_pair("versions", "");
        } else {
            q.append_pair("list-type", "2");
        }
        q.append_pair("prefix", prefix).append_pair("max-keys", &PAGE.to_string());
        q.finish()
    };
    let uri = format!("/{bucket}?{query}").parse().map_err(|_| invalid())?;
    let mut listing = req.envelope().fork_for_object_operation(Method::GET, uri, HeaderMap::new());
    if versions {
        metadata_listing::authorize(&mut listing, MetadataListing::ListObjectVersions, bucket).await?;
    } else {
        authorize_list_objects_v2(req.envelope().server_context().ok_or_else(unavailable)?, &mut listing, bucket).await?;
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Planned {
    Ready { item: Item, revision: [u8; 32] },
    Skipped(Outcome),
}

impl Planned {
    fn selected(item: Item, info: &StorageObjectInfo, incarnation: Uuid) -> Self {
        match info.deletion_revision(incarnation) {
            Some(revision) => Self::Ready { item, revision },
            None => Self::Skipped(Outcome::Unavailable),
        }
    }
}

pub(super) fn classify(error: S3Error) -> Outcome {
    match error.code() {
        S3ErrorCode::AccessDenied => Outcome::Denied,
        S3ErrorCode::PreconditionFailed | S3ErrorCode::NoSuchKey | S3ErrorCode::NoSuchVersion | S3ErrorCode::NoSuchBucket => {
            Outcome::Changed
        }
        _ => Outcome::Unavailable,
    }
}

struct Job<'a> {
    req: &'a mut AdminRequest,
    store: &'a Arc<ECStore>,
    worker: &'a Worker,
    receipt: &'a Receipt,
    versioning: &'a [u8],
}

impl Job<'_> {
    async fn refresh(&mut self) -> S3Result<()> {
        let live = authenticate_settings_request(self.req).await?;
        if !Arc::ptr_eq(self.store, &live) || Key::new(&live, caller_digest(self.req)?, self.receipt.key.id()) != self.receipt.key
        {
            return Err(s3_error!(AccessDenied));
        }
        if !single_node_deployment(&live) {
            return Err(unavailable());
        }
        let (incarnation, versioning) = snapshot(&live, &self.receipt.bucket).await?;
        if incarnation != self.receipt.incarnation || versioning != self.versioning {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(())
    }

    async fn select(&self, item: Item) -> Planned {
        if self.worker.cancelled() {
            return Planned::Skipped(Outcome::Cancelled);
        }
        let bucket = &self.receipt.bucket;
        if let Err(error) = authorize_item(self.req, bucket, &item).await {
            return Planned::Skipped(classify(error));
        }
        let Ok(opts) = item.inspect().read_options(bucket, self.versioning) else {
            return Planned::Skipped(Outcome::Unavailable);
        };
        match self.store.get_object_info_for_delete(bucket, &item.object, &opts).await {
            Ok(info) if info.delete_marker && item.version_id.is_none() => Planned::Skipped(Outcome::Changed),
            Ok(info) => Planned::selected(item, &info, self.receipt.incarnation),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => Planned::Skipped(Outcome::Changed),
            Err(_) => Planned::Skipped(Outcome::Unavailable),
        }
    }

    async fn scan(&mut self, prefix: String, exact: bool, versions: bool) -> S3Result<usize> {
        let mut total = 0usize;
        let mut items = Vec::with_capacity(PAGE);
        let mut marker = None;
        let mut version_marker = None;
        let bucket = &self.receipt.bucket;
        'scan: while !self.worker.cancelled() {
            self.refresh().await?;
            authorize_list(self.req, bucket, &prefix, versions).await?;
            let (objects, truncated, next, version) = if versions {
                let page = self
                    .store
                    .clone()
                    .list_object_versions(bucket, &prefix, marker.clone(), version_marker.clone(), None, PAGE as i32)
                    .await
                    .map_err(|_| unavailable())?;
                (page.objects, page.is_truncated, page.next_marker, page.next_version_idmarker)
            } else {
                let page = self
                    .store
                    .clone()
                    .list_objects_v2(bucket, &prefix, marker.clone(), None, PAGE as i32, false, None, false)
                    .await
                    .map_err(|_| unavailable())?;
                (page.objects, page.is_truncated, page.next_continuation_token, None)
            };
            for info in objects {
                if !info.name.starts_with(&prefix) || (!versions && info.delete_marker) {
                    return Err(unavailable());
                }
                if exact && info.name != prefix {
                    break 'scan;
                }
                let item = Item {
                    object: info.name.clone(),
                    version_id: versions.then(|| s3_response_version_id(info.version_id).unwrap_or_else(|| "null".to_owned())),
                };
                item.inspect().validate(bucket)?;
                items.push(Planned::selected(item, &info, self.receipt.incarnation));
                total = total.checked_add(1).ok_or_else(unavailable)?;
                if items.len() == PAGE {
                    self.receipt
                        .key
                        .save_page(self.store, total / PAGE - 1, false, &items)
                        .await?;
                    items.clear();
                }
            }
            if !truncated {
                break;
            }
            if next.as_deref().is_none_or(str::is_empty) || (next == marker && version == version_marker) {
                return Err(unavailable());
            }
            marker = next;
            version_marker = version;
        }
        if !items.is_empty() {
            self.receipt.key.save_page(self.store, total / PAGE, false, &items).await?;
        }
        Ok(total)
    }

    async fn plan(&mut self, selection: Selection) -> S3Result<usize> {
        match selection {
            Selection::Scan { prefix, exact, versions } => self.scan(prefix, exact, versions).await,
            Selection::Items(items) => {
                for (number, batch) in items.chunks(PAGE).enumerate() {
                    let mut planned = Vec::with_capacity(batch.len());
                    for item in batch {
                        planned.push(self.select(item.clone()).await);
                    }
                    self.receipt.key.save_page(self.store, number, false, &planned).await?;
                }
                Ok(items.len())
            }
        }
    }

    async fn delete(&mut self, item: Item, revision: [u8; 32]) -> S3Result<Outcome> {
        let _pin = self.store.try_pin_topology().ok_or_else(unavailable)?;
        self.refresh().await?;
        let bucket = &self.receipt.bucket;
        item.inspect().validate(bucket)?;
        let envelope = authorize_item(self.req, bucket, &item).await?;
        if self.worker.cancelled() {
            return Ok(Outcome::Cancelled);
        }
        DefaultObjectUsecase::with_context(app_context_from_envelope(self.req.envelope()))
            .execute_guarded_delete_object_fields(
                envelope,
                bucket.clone(),
                item.object,
                item.version_id,
                self.receipt.incarnation,
                revision,
            )
            .await?;
        Ok(Outcome::Deleted)
    }

    async fn execute(&mut self, selection: Selection) -> S3Result<()> {
        let total = self.plan(selection).await?;
        self.receipt.start(self.store, total).await?;
        for offset in (0..total).step_by(PAGE) {
            let page = self
                .receipt
                .key
                .load_page::<Planned>(self.store, offset / PAGE, false)
                .await?;
            if page.len() != PAGE.min(total - offset) {
                return Err(unavailable());
            }
            let mut outcomes = Vec::with_capacity(page.len());
            for planned in page {
                outcomes.push(match planned {
                    _ if self.worker.cancelled() => Outcome::Cancelled,
                    Planned::Skipped(status) => status,
                    Planned::Ready { item, revision } => self.delete(item, revision).await.unwrap_or_else(classify),
                });
            }
            self.receipt.publish(self.store, offset, outcomes).await?;
        }
        Ok(())
    }
}

pub(super) async fn run(
    mut req: AdminRequest,
    store: Arc<ECStore>,
    worker: Worker,
    receipt: Receipt,
    selection: Selection,
    versioning: Vec<u8>,
) {
    let mut job = Job {
        req: &mut req,
        store: &store,
        worker: &worker,
        receipt: &receipt,
        versioning: &versioning,
    };
    let success = job.execute(selection).await.is_ok();
    // A failed terminal write is recovered as an interruption on the next read.
    let _ = receipt.finish(&store, success).await;
}
