// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Expired reports become immutable one-byte claims. Dropping the claim
//! entirely would let a delayed retry collect and publish a fresh report.
use super::*;
use crate::storage::storage_api::contract::list::ListOperations as _;
use tokio_util::sync::CancellationToken;

fn report_key(name: &str, root: &str) -> bool {
    let Some((owner, file)) = name.strip_prefix(root).and_then(|suffix| suffix.split_once('/')) else {
        return false;
    };
    valid_digest(owner) && file.strip_suffix(".json").and_then(canonical_id).is_some()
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
    let deployment = match &artifact.source {
        Source::DiagnosticReport { report } => report.deployment,
        Source::Profile { deployment, .. } => *deployment,
        _ => return Err(StorageError::CorruptedFormat),
    };
    if deployment != store.id || artifact.expiration().map_err(|_| StorageError::CorruptedFormat)? > now {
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
    if page.is_truncated {
        return page
            .next_continuation_token
            .filter(|next| !next.is_empty() && cursor.as_ref() != Some(next))
            .map(Some)
            .ok_or(StorageError::CorruptedFormat);
    }
    Ok(None)
}

/// Keep the worker tied to the original instance and follow hot-reloaded storage.
pub(crate) fn start_diagnostic_cleanup(store: &Arc<ECStore>, shutdown: CancellationToken) {
    let handle = store.dynamic_handle();
    tokio::spawn(async move {
        let mut cursor = None;
        loop {
            let delay = StdDuration::from_secs(if cursor.is_some() { 1 } else { 60 });
            tokio::select! {
                _=shutdown.cancelled()=>return,
                _=tokio::time::sleep(delay)=>{}
            }
            let page = sweep(handle.current(), cursor.take(), OffsetDateTime::now_utc());
            tokio::select! {
                _=shutdown.cancelled()=>return,
                result=page=>cursor=result.unwrap_or_default(),
            }
        }
    });
}
