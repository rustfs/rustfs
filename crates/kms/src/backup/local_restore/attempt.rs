// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A named restore may only abort its own incomplete cutover. The legacy
//! directory-wide abort is unchanged. Callers serialize both protocols with
//! the service lifecycle guard while inspecting or changing a target.

use super::*;
use std::collections::BTreeMap;
use uuid::Uuid;

const OWNER: &str = ".operation.json";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Claim {
    id: Uuid,
    marker: RestoreCommitMarker,
    files: BTreeMap<String, (u64, ContentDigest)>,
}

pub(super) async fn claim(staging: &Path, id: Uuid, decoded: &DecodedBundle) -> Result<()> {
    let mut files = BTreeMap::new();
    for record in &decoded.records {
        files.insert(
            record.file_name.clone(),
            (record.plaintext.len() as u64, ContentDigest::sha256_of(&record.plaintext)),
        );
    }
    if let Some(salt) = &decoded.salt {
        files.insert(
            LOCAL_KMS_MASTER_KEY_SALT_FILE.to_string(),
            (salt.len() as u64, ContentDigest::sha256_of(salt)),
        );
    }
    let bytes = serde_json::to_vec(&Claim {
        id,
        marker: RestoreCommitMarker::for_bundle(decoded),
        files,
    })
    .map_err(|_| KmsError::invalid_operation("cannot encode restore identity"))?;
    // Publish ownership before the first staged key. No key bytes are part
    // of this record, and it is never linked into the live directory.
    stage_file(staging, OWNER, &bytes, Some(0o600)).await
}

/// An explicit new operation is stricter than the legacy roll-forward path.
pub async fn empty_target(target: &Path) -> Result<bool> {
    match fs::read_dir(target).await {
        Ok(mut entries) => Ok(entries.next_entry().await?.is_none()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error.into()),
    }
}

/// Execute an admitted operation. A replay must consult its original receipt.
pub async fn start(kek: &BackupKek, request: &LocalRestoreRequest, id: Uuid) -> Result<LocalRestoreReport> {
    if id.is_nil() {
        return Err(KmsError::invalid_operation("missing restore identity"));
    }
    restore(kek, request, RestoreSource::Named(id)).await
}

// A server-side bundle may resume an interrupted local restore. An upload
// with a named owner must instead use its operation-specific recovery path.
async fn require_unclaimed(target: &Path) -> Result<()> {
    let staging = target.join(RESTORE_STAGING_DIR);
    match fs::symlink_metadata(&staging).await {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e.into()),
        Ok(meta) if !meta.is_dir() => return Err(KmsError::invalid_operation("invalid restore staging directory")),
        Ok(_) => {}
    }
    match fs::symlink_metadata(staging.join(OWNER)).await {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e.into()),
        Ok(_) => Err(KmsError::invalid_operation("a named restore owns this target")),
    }
}

/// Restore only the bundle confirmed by the operator. Hold the lifecycle
/// guard for the stopped service until this call completes.
pub async fn restore_local(kek: &BackupKek, request: &LocalRestoreRequest, manifest_digest: &str) -> Result<LocalRestoreReport> {
    require_unclaimed(&request.target_key_dir).await?;
    restore(kek, request, RestoreSource::Confirmed(manifest_digest)).await
}

/// Abort an unclaimed local cutover under the stopped service's lifecycle guard.
pub async fn abort_local(target: &Path) -> Result<()> {
    require_unclaimed(target).await?;
    abort_local_restore(target).await
}

/// A published file must still be the hard link we created. Never remove a
/// replacement file, even if it happens to have identical contents.
pub async fn pending(target: &Path, id: Uuid, manifest_digest: &str) -> Result<bool> {
    let staging = target.join(RESTORE_STAGING_DIR);
    if !fs::try_exists(&staging).await? || !fs::symlink_metadata(&staging).await?.is_dir() {
        return Ok(false);
    }
    let owner = staging.join(OWNER);
    if !fs::try_exists(&owner).await? || !fs::symlink_metadata(&owner).await?.is_file() {
        return Ok(false);
    }
    let claim: Claim =
        serde_json::from_slice(&fs::read(owner).await?).map_err(|_| KmsError::invalid_operation("invalid restore identity"))?;
    if id.is_nil() || claim.id != id || claim.marker.manifest_digest.hex != manifest_digest {
        return Ok(false);
    }
    let marker = read_marker(target).await?;
    if marker.as_ref().is_some_and(|current| current != &claim.marker) {
        return Ok(false);
    }
    let mut entries = fs::read_dir(&staging).await?;
    while let Some(entry) = entries.next_entry().await? {
        let name = entry.file_name();
        if name == OWNER {
            continue;
        }
        let Some((size, expected)) = name.to_str().and_then(|key| claim.files.get(key)) else {
            return Ok(false);
        };
        if !entry.file_type().await?.is_file() || entry.metadata().await?.len() != *size {
            return Ok(false);
        }
        let data = Zeroizing::new(fs::read(entry.path()).await?);
        if ContentDigest::sha256_of(&data) != *expected {
            return Ok(false);
        }
    }
    for entry in list_target_entries(target).await? {
        if is_orphan_commit_temp_name(&entry) {
            continue;
        }
        let path = target.join(&entry);
        if marker.is_none() || !claim.files.contains_key(&entry) || !fs::symlink_metadata(&path).await?.is_file() {
            return Ok(false);
        }
        let staged = staging.join(&entry);
        if !tokio::task::spawn_blocking(move || same_file::is_same_file(staged, path))
            .await
            .map_err(|_| KmsError::invalid_operation("cannot verify restore links"))??
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Roll back only an interrupted operation that still owns all its files.
pub async fn abort(target: &Path, id: Uuid, manifest_digest: &str) -> Result<()> {
    if !pending(target, id, manifest_digest).await? {
        return Err(KmsError::invalid_operation("restore does not own the target"));
    }
    abort_local_restore(target).await
}
