// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Expired reports become immutable one-byte claims. Dropping the claim
//! entirely would let a delayed retry collect and publish a fresh report.
use super::*;
use crate::storage::storage_api::contract::list::ListOperations as _;
use tokio_util::sync::CancellationToken;

const ARTIFACTS_ROOT: &str = "admin-v5/media/artifacts/";
const UPLOADS_ROOT: &str = "admin-v5/media/uploads/";
const MEDIA_GRANT_RETENTION: time::Duration =
    time::Duration::seconds(crate::admin::handlers::object_download::MAX_AGE + 2 * 3600);

fn report_key(name: &str, root: &str) -> bool {
    let Some((owner, file)) = name.strip_prefix(root).and_then(|suffix| suffix.split_once('/')) else {
        return false;
    };
    valid_digest(owner) && file.strip_suffix(".json").and_then(canonical_id).is_some()
}

fn artifact_key(name: &str) -> Option<Purpose> {
    let (owner, file) = name.strip_prefix(ARTIFACTS_ROOT)?.split_once('/')?;
    if !valid_digest(owner) {
        return None;
    }
    let (purpose, _) = Purpose::parse_artifact(file)?;
    (!matches!(purpose, Purpose::DiagnosticReport | Purpose::Profile)).then_some(purpose)
}

fn upload_key(name: &str) -> bool {
    let Some((owner, file)) = name.strip_prefix(UPLOADS_ROOT).and_then(|suffix| suffix.split_once('/')) else {
        return false;
    };
    valid_digest(owner) && canonical_id(file).is_some()
}

fn media_grant_key(name: &str, root: &str) -> bool {
    let Some((owner, rest)) = name.strip_prefix(root).and_then(|suffix| suffix.split_once('/')) else {
        return false;
    };
    if !valid_digest(owner) {
        return false;
    }
    if let Some((parent, child)) = rest.split_once(".json.resources/") {
        return canonical_id(parent).is_some() && child.strip_suffix(".json").is_some_and(valid_digest);
    }
    rest.strip_suffix(".json").and_then(canonical_id).is_some()
}

fn next_page_cursor(
    cursor: Option<String>,
    is_truncated: bool,
    next_token: Option<String>,
) -> Result<Option<String>, StorageError> {
    if is_truncated {
        return next_token
            .filter(|next| !next.is_empty() && cursor.as_ref() != Some(next))
            .map(Some)
            .ok_or(StorageError::CorruptedFormat);
    }
    Ok(None)
}

async fn retire(store: &Arc<ECStore>, name: &str, now: OffsetDateTime, purpose: Purpose) -> Result<(), StorageError> {
    let info = store
        .get_object_info(RUSTFS_META_BUCKET, name, &StorageObjectOptions::default())
        .await?;
    if info.size <= 1 {
        return Ok(());
    }
    let metadata = get_str_ref(&info.user_defined, purpose.metadata_key()).ok_or(StorageError::CorruptedFormat)?;
    let artifact = Artifact::from_metadata(metadata, purpose).map_err(|_| StorageError::CorruptedFormat)?;
    if artifact.source.deployment().is_some_and(|deployment| deployment != store.id)
        || artifact.expiration().map_err(|_| StorageError::CorruptedFormat)? > now
    {
        return Ok(());
    }
    let etag = info.etag.filter(|tag| !tag.is_empty()).ok_or(StorageError::CorruptedFormat)?;
    let mut opts = StorageObjectOptions {
        max_parity: true,
        write_completion: WriteCompletion::TailDrained,
        http_preconditions: Some(HTTPPreconditions {
            if_match: Some(etag),
            ..Default::default()
        }),
        ..Default::default()
    };
    insert_str(&mut opts.user_defined, purpose.metadata_key(), metadata.to_owned());
    com::save_config_with_opts_quiet(store.clone(), name, vec![0], &opts).await
}

pub(super) async fn sweep(
    store: Arc<ECStore>,
    cursor: Option<String>,
    now: OffsetDateTime,
) -> Result<Option<String>, StorageError> {
    let root = prefix(store.id);
    let page = store
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, &root, cursor.clone(), None, 64, false, None, false)
        .await?;
    let profile_root = profile_v5::prefix(store.id);
    for object in &page.objects {
        let (prefix, purpose) = if object.name.starts_with(&profile_root) {
            (&profile_root, Purpose::Profile)
        } else {
            (&root, KIND)
        };
        if object.size > 1 && report_key(&object.name, prefix) {
            // Concurrent nodes may have retired the same object. An unreadable
            // item must not block subsequent reports; retry it on the next pass.
            let _ = retire(&store, &object.name, now, purpose).await;
        }
    }
    next_page_cursor(cursor, page.is_truncated, page.next_continuation_token)
}

pub(super) async fn sweep_artifacts(
    store: Arc<ECStore>,
    cursor: Option<String>,
    now: OffsetDateTime,
) -> Result<Option<String>, StorageError> {
    let page = store
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, ARTIFACTS_ROOT, cursor.clone(), None, 64, false, None, false)
        .await?;
    for object in &page.objects {
        if object.size > 1
            && let Some(purpose) = artifact_key(&object.name)
        {
            let _ = retire(&store, &object.name, now, purpose).await;
        }
    }
    next_page_cursor(cursor, page.is_truncated, page.next_continuation_token)
}

pub(in crate::admin::handlers) async fn sweep_uploads(
    store: Arc<ECStore>,
    cursor: Option<String>,
    now: OffsetDateTime,
) -> Result<Option<String>, StorageError> {
    let page = store
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, UPLOADS_ROOT, cursor.clone(), None, 64, false, None, false)
        .await?;
    for object in &page.objects {
        if object.size > 1 && upload_key(&object.name) {
            let _ = crate::admin::handlers::upload_v5::retire_expired(&store, &object.name, now).await;
        }
    }
    next_page_cursor(cursor, page.is_truncated, page.next_continuation_token)
}

pub(super) async fn sweep_media_grants(
    store: Arc<ECStore>,
    cursor: Option<String>,
    now: OffsetDateTime,
) -> Result<Option<String>, StorageError> {
    let root = format!("admin/media/object-download/{}/", store.id);
    let page = store
        .clone()
        .list_objects_v2(RUSTFS_META_BUCKET, &root, cursor.clone(), None, 64, false, None, false)
        .await?;
    for object in &page.objects {
        if media_grant_key(&object.name, &root)
            && object
                .mod_time
                .is_some_and(|modified| now - modified >= MEDIA_GRANT_RETENTION)
        {
            let _ = com::delete_config(store.clone(), &object.name).await;
        }
    }
    next_page_cursor(cursor, page.is_truncated, page.next_continuation_token)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SweepPhase {
    Diagnostics,
    Artifacts,
    Uploads,
    ObjectUploads,
    ObjectUploadReceipts,
    ObjectUploadStaging,
    MediaGrants,
    AdminWitnesses,
}

impl SweepPhase {
    fn next(self) -> Self {
        match self {
            Self::Diagnostics => Self::Artifacts,
            Self::Artifacts => Self::Uploads,
            Self::Uploads => Self::ObjectUploads,
            Self::ObjectUploads => Self::ObjectUploadReceipts,
            Self::ObjectUploadReceipts => Self::ObjectUploadStaging,
            Self::ObjectUploadStaging => Self::MediaGrants,
            Self::MediaGrants => Self::AdminWitnesses,
            Self::AdminWitnesses => Self::Diagnostics,
        }
    }
}

/// Keep the worker tied to the original instance and follow hot-reloaded storage.
pub(crate) fn start_diagnostic_cleanup(store: &Arc<ECStore>, shutdown: CancellationToken) {
    let handle = store.dynamic_handle();
    tokio::spawn(async move {
        let mut phase = SweepPhase::Diagnostics;
        let mut cursor = None;
        loop {
            let delay = StdDuration::from_secs(if phase == SweepPhase::Diagnostics && cursor.is_none() {
                60
            } else {
                1
            });
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = tokio::time::sleep(delay) => {}
            }
            let current = handle.current();
            let now = OffsetDateTime::now_utc();
            let page = async {
                match phase {
                    SweepPhase::Diagnostics => sweep(current, cursor.take(), now).await,
                    SweepPhase::Artifacts => sweep_artifacts(current, cursor.take(), now).await,
                    SweepPhase::Uploads => sweep_uploads(current, cursor.take(), now).await,
                    SweepPhase::ObjectUploads => crate::admin::handlers::object_upload::sweep(current, cursor.take()).await,
                    SweepPhase::ObjectUploadReceipts => {
                        crate::admin::handlers::object_upload::sweep_terminal_receipts(current, cursor.take(), now).await
                    }
                    SweepPhase::ObjectUploadStaging => {
                        crate::admin::handlers::object_upload::sweep_orphan_staging(current, cursor.take(), now).await
                    }
                    SweepPhase::MediaGrants => sweep_media_grants(current, cursor.take(), now).await,
                    SweepPhase::AdminWitnesses => current.gc_admin_publication_witnesses_once(cursor.take(), now).await,
                }
            };
            tokio::select! {
                _ = shutdown.cancelled() => return,
                result = page => {
                    cursor = result.unwrap_or_default();
                    if cursor.is_none() {
                        phase = phase.next();
                    }
                }
            }
        }
    });
}
