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
    StorageObjectInfo, contract::list::ListOperations as _, ecstore_object::WriteCommitGuard, is_err_object_not_found,
    is_err_version_not_found, with_config_object_write_lock,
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
    let null_selector = (item.version_id.as_deref() == Some("null")).then(|| Uuid::nil().to_string());
    let selector = null_selector.as_deref().or(item.version_id.as_deref());
    authorize_delete_object(
        req.envelope().server_context().ok_or_else(unavailable)?,
        &mut action,
        bucket,
        &item.object,
        selector,
    )
    .await?;
    Ok(action)
}

// Strong cleanup still deletes the frozen versions one by one. A new
// object written under the prefix after planning must never be swept up.
pub(super) async fn authorize_force(req: &AdminRequest, bucket: &str, prefix: &str) -> S3Result<()> {
    use rustfs_policy::policy::action::{Action, S3Action};
    let mut action = req
        .envelope()
        .fork_for_object_operation(Method::DELETE, http::Uri::default(), HeaderMap::new());
    crate::storage::authorization::authorize_object_request(
        &mut action,
        bucket,
        prefix,
        None,
        Action::S3Action(S3Action::ForceDeleteObjectAction),
    )
    .await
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

struct Pending {
    items: Vec<Planned>,
    total: usize,
}

impl Pending {
    async fn push(&mut self, job: &Job<'_>, item: Planned) -> S3Result<()> {
        self.items.push(item);
        self.total = self.total.checked_add(1).ok_or_else(unavailable)?;
        if self.items.len() == PAGE {
            job.receipt
                .key
                .save_page(job.store, self.total / PAGE - 1, false, &self.items)
                .await?;
            self.items.clear();
        }
        Ok(())
    }
}

struct Job<'a> {
    req: &'a mut AdminRequest,
    store: &'a Arc<ECStore>,
    worker: &'a Worker,
    lease: Option<&'a WriteCommitGuard>,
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
        if let Some(lease) = self.lease {
            if lease.is_lock_lost() || !super::super::admin_v5::supports_revisioned_writes(&live) {
                return Err(unavailable());
            }
            let row = self.receipt.key.read(&live).await?.ok_or_else(unavailable)?;
            row.check_binding(self.req, Some(self.versioning)).await?;
            if !row.shared() || row.finished() {
                return Err(unavailable());
            }
            if row.cancelled() {
                self.worker.cancellation().cancel();
            }
        } else if !single_node_deployment(&live) {
            return Err(unavailable());
        }
        let (incarnation, versioning) = snapshot(&live, &self.receipt.bucket).await?;
        if incarnation != self.receipt.incarnation || versioning != self.versioning {
            return Err(s3_error!(PreconditionFailed));
        }
        Ok(())
    }

    async fn select(&self, item: Item, expected: Option<&str>) -> Planned {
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
            Ok(info)
                if expected.is_some_and(|rev| {
                    super::super::object_versions_v5::version_revision(self.receipt.incarnation, &item.object, &info)
                        .as_deref()
                        .ok()
                        != Some(rev)
                }) =>
            {
                Planned::Skipped(Outcome::Changed)
            }
            Ok(info) => Planned::selected(item, &info, self.receipt.incarnation),
            Err(err) if is_err_object_not_found(&err) || is_err_version_not_found(&err) => Planned::Skipped(Outcome::Changed),
            Err(_) => Planned::Skipped(Outcome::Unavailable),
        }
    }

    async fn scan(&mut self, page: &mut Pending, prefix: String, exact: bool, versions: bool) -> S3Result<()> {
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
                page.push(self, Planned::selected(item, &info, self.receipt.incarnation))
                    .await?;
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
        Ok(())
    }

    async fn plan(&mut self, selection: Selection) -> S3Result<usize> {
        let targets = match selection {
            Selection::Batch(items) => items,
            Selection::Scan { prefix, exact, versions } => vec![BatchTarget::Scan { prefix, exact, versions }],
            Selection::Items(items) => items.into_iter().map(|item| BatchTarget::Key(item, None)).collect(),
        };
        let mut page = Pending {
            items: Vec::with_capacity(PAGE),
            total: 0,
        };
        for target in targets {
            match target {
                BatchTarget::Scan { prefix, exact, versions } => self.scan(&mut page, prefix, exact, versions).await?,
                BatchTarget::Key(item, revision) => {
                    let planned = self.select(item, revision.as_deref()).await;
                    page.push(self, planned).await?;
                }
            }
        }
        if !page.items.is_empty() {
            self.receipt
                .key
                .save_page(self.store, page.total / PAGE, false, &page.items)
                .await?;
        }
        Ok(page.total)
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
        self.check_lease()?;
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

    fn check_lease(&self) -> S3Result<()> {
        if self.lease.is_some_and(|lease| lease.is_lock_lost()) {
            return Err(unavailable());
        }
        Ok(())
    }

    async fn execute(&mut self, selection: Selection) -> S3Result<()> {
        let (start, total) = match self.receipt.checkpoint() {
            Some(progress) => progress,
            None => {
                let total = self.plan(selection).await?;
                self.check_lease()?;
                self.receipt.start(self.store, total).await?;
                (0, total)
            }
        };
        // An acknowledged page is never executed twice. A persisted result
        // can also precede the progress CAS if a node exits between writes.
        for offset in (start..total).step_by(PAGE) {
            self.check_lease()?;
            if self.receipt.shared()
                && let Some(outcomes) = self.receipt.key.saved_outcomes(self.store, offset / PAGE).await?
            {
                self.receipt.publish(self.store, offset, outcomes).await?;
                continue;
            }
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
            self.check_lease()?;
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
    if receipt.shared() {
        // The cluster lock belongs to this attempt, independently of the
        // short metadata CAS transactions used for cancellation and progress.
        let key = receipt.key;
        let _ = with_config_object_write_lock(store.clone(), key.execution(&store), move |guard| async move {
            let Ok(Some(current)) = key.read(&store).await else { return };
            if !current.shared() || current.finished() || current.check_binding(&req, Some(&versioning)).await.is_err() {
                return;
            }
            let mut job = Job {
                req: &mut req,
                store: &store,
                worker: &worker,
                lease: Some(&guard),
                receipt: &current,
                versioning: &versioning,
            };
            let result = job.execute(selection).await;
            if !guard.is_lock_lost() {
                match result {
                    Ok(()) => {
                        let _ = current.finish(&store, true).await;
                    }
                    Err(e) if e.code() == &S3ErrorCode::PreconditionFailed || e.code() == &S3ErrorCode::AccessDenied => {
                        let _ = current.finish(&store, false).await;
                    }
                    Err(_) => {} // Uncertain progress remains available for the same request.
                }
            }
        })
        .await;
        return;
    }
    let mut job = Job {
        lease: None,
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
