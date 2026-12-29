// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A local writer may retire a server-issued publication only after its
//! original physical set has archived a write quorum. Check the victim under
//! the existing metadata lease, without calling the store or acquiring a
//! second namespace lock.

use super::LocalDisk;
use crate::disk::{RUSTFS_META_BUCKET, os::PublicationRoot};
use rustfs_filemeta::{FileInfo, FileMeta};
use rustfs_utils::http::try_get_consistent_str;
use std::io::{self, Read};
use uuid::Uuid;

pub(crate) const BODY: &str = "admin-publication-id";
pub(crate) const PROTECTION: &str = "admin-protection-id";

pub(crate) fn release_path(attempt: Uuid) -> String {
    format!("admin-publication-release-v1-{attempt}")
}

// Native xl.meta stores metadata map keys as literal MessagePack strings.
// Negative filtering avoids a second decode of ordinary (often multipart)
// versions. Check both aliases, including a mixed-case metadata rewrite.
fn may_have_marker(bytes: &[u8]) -> bool {
    memchr::memchr_iter(b'-', bytes).any(|offset| {
        bytes
            .get(offset..offset + 7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"-admin-"))
    })
}

fn attempts(meta: &FileMeta, selected: impl Fn(Uuid) -> bool) -> io::Result<Vec<Uuid>> {
    let mut attempts = Vec::new();
    for version in &meta.versions {
        if !selected(version.header.version_id.unwrap_or_default()) || !may_have_marker(&version.meta) {
            continue;
        }
        let info = version.into_fileinfo("", "", false).map_err(|_| io::ErrorKind::InvalidData)?;
        for suffix in [BODY, PROTECTION] {
            let Some(marker) = try_get_consistent_str(&info.metadata, suffix).map_err(|_| io::ErrorKind::InvalidData)? else {
                continue;
            };
            let attempt = Uuid::parse_str(marker).map_err(|_| io::ErrorKind::InvalidData)?;
            if attempt.is_nil() {
                return Err(io::ErrorKind::InvalidData.into());
            }
            attempts.push(attempt);
        }
    }
    Ok(attempts)
}

fn check(root: &PublicationRoot, attempts: Vec<Uuid>) -> io::Result<()> {
    for attempt in attempts {
        let path = root.path().join(RUSTFS_META_BUCKET).join(release_path(attempt));
        let mut bytes = [0; 16];
        // Do not return NotFound for a missing release. The target is
        // present and treating it as absent could authorize a delete.
        if !root.open_readonly(&path).is_ok_and(|mut file| {
            file.metadata().is_ok_and(|meta| meta.is_file() && meta.len() == 16)
                && file.read_exact(&mut bytes).is_ok()
                && bytes == *attempt.as_bytes()
        }) {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "publication evidence pending"));
        }
    }
    Ok(())
}

// Fused writers already own a disk worker. Other writers dispatch only
// when a selected version actually contains a publication marker.
pub(super) fn protect(root: &PublicationRoot, meta: &FileMeta, version: Option<Uuid>) -> io::Result<()> {
    check(root, attempts(meta, |id| id == version.unwrap_or_default())?)
}

async fn check_async(disk: &LocalDisk, attempts: Vec<Uuid>) -> io::Result<()> {
    if attempts.is_empty() {
        return Ok(());
    }
    let root = disk.publication_root.clone();
    disk.blocking_queue
        .run_metadata_read_cancellable(move |_| check(&root, attempts))
        .await
}

pub(super) async fn protect_async(disk: &LocalDisk, meta: &FileMeta, version: Option<Uuid>) -> io::Result<()> {
    check_async(disk, attempts(meta, |id| id == version.unwrap_or_default())?).await
}

pub(super) async fn protect_batch(disk: &LocalDisk, meta: &FileMeta, requests: &[FileInfo]) -> io::Result<()> {
    if let [request] = requests {
        return protect_async(disk, meta, request.version_id).await;
    }
    let selected: std::collections::HashSet<_> = requests.iter().map(|fi| fi.version_id.unwrap_or_default()).collect();
    check_async(disk, attempts(meta, |id| selected.contains(&id))?).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admin_publication_filter_survives_metadata_alias_rewrites() {
        for key in [
            "x-rustfs-internal-admin-publication-id",
            "X-Minio-Internal-ADMIN-Protection-ID",
            "x-Rustfs-INTERNAL-AdMiN-publication-id",
        ] {
            let mut bytes = vec![0x81, 0xd9, key.len() as u8];
            bytes.extend_from_slice(key.as_bytes());
            assert!(may_have_marker(&bytes));
        }
        assert!(!may_have_marker(b"x-rustfs-internal-ordinary-attribute"));
    }
}
