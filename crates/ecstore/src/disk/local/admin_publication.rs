// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A local writer may retire a server-issued publication only after its
//! original physical set has archived a write quorum. Check the victim under
//! the existing metadata lease, without calling the store or acquiring a
//! second namespace lock.

use super::LocalDisk;
use crate::disk::{RUSTFS_META_BUCKET, os::PublicationRoot};
use rustfs_filemeta::{FileInfo, FileMeta};
use rustfs_utils::http::{SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, try_get_consistent_str};
use std::collections::HashMap;
use std::io::{self, Read};
use time::{OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(crate) const BODY: &str = "admin-publication-id";
pub(crate) const PROTECTION: &str = "admin-protection-id";
pub(crate) const CONTROL_PREFIX: &str = "admin-publication/";
pub(crate) const RECORDS_PREFIX: &str = "admin-publication/records/";
pub(crate) const RELEASES_PREFIX: &str = "admin-publication/releases/";
pub(crate) const INSTALLATIONS_PREFIX: &str = "admin-publication/installations/";
pub(crate) const RELEASE_GC_HORIZON_PATH: &str = "admin-publication/release-gc-horizon-v1";
const RELEASE_GC_HORIZON_MAGIC: [u8; 8] = *b"RFSAGCH1";
pub(crate) const LOCK_TIMESTAMPS: [&str; 2] = [SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP];

pub(crate) fn release_path(attempt: Uuid) -> String {
    let shard = format!("{:02x}", attempt.as_bytes()[0]);
    format!("{RELEASES_PREFIX}{shard}/v1-{attempt}")
}

pub(crate) fn encode_release_token(attempt: Uuid, anchor_unix_secs: i64) -> [u8; 24] {
    let mut buf = [0u8; 24];
    buf[..16].copy_from_slice(attempt.as_bytes());
    buf[16..24].copy_from_slice(&anchor_unix_secs.to_be_bytes());
    buf
}

pub(crate) fn parse_release_token(bytes: &[u8], expected: Uuid) -> Option<Option<i64>> {
    if bytes.len() == 16 && bytes == expected.as_bytes() {
        return Some(None);
    }
    if bytes.len() == 24 && &bytes[..16] == expected.as_bytes() {
        let ts = i64::from_be_bytes(bytes[16..24].try_into().ok()?);
        return Some(Some(ts));
    }
    None
}

pub(crate) fn encode_release_gc_horizon(retired_before_unix_secs: i64) -> [u8; 16] {
    let mut buf = [0u8; 16];
    buf[..8].copy_from_slice(&RELEASE_GC_HORIZON_MAGIC);
    buf[8..16].copy_from_slice(&retired_before_unix_secs.to_be_bytes());
    buf
}

pub(crate) fn parse_release_gc_horizon(bytes: &[u8]) -> Option<i64> {
    if bytes.len() != 16 || bytes[..8] != RELEASE_GC_HORIZON_MAGIC {
        return None;
    }
    Some(i64::from_be_bytes(bytes[8..16].try_into().ok()?))
}

pub(crate) fn marker_timestamp_unix_secs(
    mod_time: Option<OffsetDateTime>,
    metadata: &HashMap<String, String>,
    suffix: &str,
) -> Option<i64> {
    let mut ts = mod_time.map(OffsetDateTime::unix_timestamp);
    if suffix == PROTECTION {
        for lock_suffix in LOCK_TIMESTAMPS {
            let Ok(maybe_raw) = try_get_consistent_str(metadata, lock_suffix) else {
                return None;
            };
            if let Some(raw) = maybe_raw {
                let parsed = OffsetDateTime::parse(raw, &Rfc3339).ok()?.unix_timestamp();
                ts = Some(ts.map_or(parsed, |cur| cur.max(parsed)));
            }
        }
    }
    ts
}

pub(crate) fn is_cas_lock_busy(err: &crate::disk::error::DiskError) -> bool {
    match err {
        crate::disk::error::DiskError::Io(io_err) => {
            io_err.kind() == io::ErrorKind::WouldBlock || {
                let msg = io_err.to_string().to_ascii_lowercase();
                msg.contains("would block") || msg.contains("resource temporarily unavailable")
            }
        }
        _ => false,
    }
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

fn attempts(meta: &FileMeta, selected: impl Fn(Uuid) -> bool) -> io::Result<Vec<(Uuid, Option<i64>)>> {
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
            let ts = marker_timestamp_unix_secs(info.mod_time, &info.metadata, suffix);
            attempts.push((attempt, ts));
        }
    }
    Ok(attempts)
}

fn read_release_gc_horizon(root: &PublicationRoot) -> Option<i64> {
    let path = root.path().join(RUSTFS_META_BUCKET).join(RELEASE_GC_HORIZON_PATH);
    let mut bytes = [0u8; 16];
    let mut file = root.open_readonly(&path).ok()?;
    if !file.metadata().is_ok_and(|meta| meta.is_file() && meta.len() == 16) {
        return None;
    }
    file.read_exact(&mut bytes).ok()?;
    parse_release_gc_horizon(&bytes)
}

fn check(root: &PublicationRoot, attempts: Vec<(Uuid, Option<i64>)>) -> io::Result<()> {
    let mut horizon: Option<Option<i64>> = None;
    for (attempt, marker_ts) in attempts {
        let path = root.path().join(RUSTFS_META_BUCKET).join(release_path(attempt));
        let mut bytes = [0u8; 24];
        // Do not return NotFound for a missing release. The target is
        // present and treating it as absent could authorize a delete.
        let released = root.open_readonly(&path).is_ok_and(|mut file| {
            let Ok(meta) = file.metadata() else {
                return false;
            };
            let len = meta.len();
            meta.is_file()
                && (len == 16 || len == 24)
                && file.read_exact(&mut bytes[..len as usize]).is_ok()
                && parse_release_token(&bytes[..len as usize], attempt).is_some()
        });
        if released {
            continue;
        }
        let retired_before = *horizon.get_or_insert_with(|| read_release_gc_horizon(root));
        if let (Some(retired_before), Some(ts)) = (retired_before, marker_ts)
            && ts <= retired_before
        {
            continue;
        }
        return Err(io::Error::new(io::ErrorKind::WouldBlock, "publication evidence pending"));
    }
    Ok(())
}

// Fused writers already own a disk worker. Other writers dispatch only
// when a selected version actually contains a publication marker.
pub(super) fn protect(root: &PublicationRoot, meta: &FileMeta, version: Option<Uuid>) -> io::Result<()> {
    check(root, attempts(meta, |id| id == version.unwrap_or_default())?)
}

async fn check_async(disk: &LocalDisk, attempts: Vec<(Uuid, Option<i64>)>) -> io::Result<()> {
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
