// Copyright 2026 RustFS Team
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

//! Read-only CHAOS-01 inspection after the final append and heal have drained.
//! This hook requires an isolated, quiescent four-drive local test store.

use super::{DirectoryObjectEntry, ECStore, ExpressError, RUSTFS_META_BUCKET, internal_physical_key};
use rustfs_s3express::naming::INTERNAL_PHYSICAL_NAMESPACE_PREFIX;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::{fs, io};
use uuid::Uuid;

const DRIVES: usize = 4;

pub(super) async fn count_staging_shards(
    store: &Arc<ECStore>,
    bucket_instance_id: Uuid,
    object: &DirectoryObjectEntry,
) -> Result<usize, ExpressError> {
    let unavailable = || ExpressError::ServiceUnavailable("Cannot establish CHAOS-01 local staging inventory".into());
    let [pool] = store.pools.as_slice() else { return Err(unavailable()) };
    let [members] = pool.format.erasure.sets.as_slice() else { return Err(unavailable()) };
    let endpoints = pool.endpoints.endpoints.as_ref();
    if pool.set_count != 1
        || pool.set_drive_count != DRIVES
        || endpoints.len() != DRIVES
        || members.len() != DRIVES
        || endpoints
            .iter()
            .any(|endpoint| !endpoint.is_local || endpoint.url.scheme() != "file")
    {
        return Err(unavailable());
    }
    let object_id = object.object_id;
    if bucket_instance_id.is_nil()
        || object_id.is_nil()
        || object.segments.is_empty()
        || usize::try_from(object.part_count).ok() != Some(object.segments.len())
    {
        return Err(unavailable());
    }
    let mut committed = BTreeSet::new();
    for (index, segment) in object.segments.iter().enumerate() {
        let key = internal_physical_key(bucket_instance_id, object_id, segment.segment_id, segment.attempt_id);
        if segment.layout_gen != 2
            || segment.set_idx != 0
            || segment.attempt_id.is_nil()
            || usize::try_from(segment.segment_id).ok() != Some(index)
            || key != segment.physical_key
        {
            return Err(unavailable());
        }
        committed.insert(PathBuf::from(key));
    }
    let roots: Vec<_> = endpoints
        .iter()
        .map(|endpoint| PathBuf::from(endpoint.get_file_path()))
        .collect();
    let deployment = store.id;
    let members = members.clone();
    tokio::task::spawn_blocking(move || inspect(&roots, deployment, &members, bucket_instance_id, object_id, &committed))
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "Incomplete or ambiguous Express staging inventory")
}

fn directory(path: &Path) -> io::Result<()> {
    if !fs::symlink_metadata(path)?.is_dir() {
        return Err(invalid());
    }
    Ok(())
}

fn inspect(
    roots: &[PathBuf],
    deployment: Uuid,
    members: &[Uuid],
    bucket: Uuid,
    object: Uuid,
    committed: &BTreeSet<PathBuf>,
) -> io::Result<usize> {
    let mut missing: BTreeSet<_> = members.iter().copied().collect();
    if deployment.is_nil() || missing.contains(&Uuid::nil()) || missing.len() != DRIVES || committed.is_empty() {
        return Err(invalid());
    }
    let mut residue = 0;
    for root in roots {
        directory(root)?;
        let meta = root.join(RUSTFS_META_BUCKET);
        directory(&meta)?;
        let format = meta.join("format.json");
        let info = fs::symlink_metadata(&format)?;
        if !info.is_file() || info.len() > 64 * 1024 {
            return Err(invalid());
        }
        let format: serde_json::Value = serde_json::from_slice(&fs::read(format)?)?;
        let drive = format["xl"]["this"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
            .ok_or_else(invalid)?;
        if format["format"] != "xl"
            || format["id"] != deployment.to_string()
            || format["xl"]["sets"] != serde_json::json!([members])
            || !missing.remove(&drive)
        {
            return Err(invalid());
        }

        let mut path = meta.join(INTERNAL_PHYSICAL_NAMESPACE_PREFIX);
        directory(&path)?;
        path.push(bucket.to_string());
        directory(&path)?;
        path.push(object.to_string());
        directory(&path)?;
        let mut expected = committed.clone();
        for segment in fs::read_dir(path)? {
            let segment = segment?;
            directory(&segment.path())?;
            for attempt in fs::read_dir(segment.path())? {
                let attempt = attempt?.path();
                let key = attempt.strip_prefix(&meta).map_err(|_| invalid())?;
                let live = expected.remove(key);
                if shard_present(&attempt, live)? && !live {
                    residue += 1;
                }
            }
        }
        if !expected.is_empty() {
            return Err(invalid());
        }

        // ECStore stages PUT and heal data under random transaction IDs
        // without the object name. On this dedicated fixture any remaining
        // staged data prevents a clean verdict. Trash is already retired.
        let tmp = meta.join("tmp");
        directory(&tmp)?;
        for entry in fs::read_dir(tmp)? {
            let entry = entry?;
            if entry.file_name() == ".trash" {
                directory(&entry.path())?;
                continue;
            }
            if shard_present(&entry.path(), false)? {
                residue += 1;
            }
        }
    }
    if !missing.is_empty() {
        return Err(invalid());
    }
    Ok(residue)
}

// A small encrypted shard can live entirely in xl.meta. A staged data
// directory and its integrity sidecars still represent just one shard.
fn shard_present(path: &Path, live: bool) -> io::Result<bool> {
    directory(path)?;
    let mut metadata = false;
    let mut data = false;
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if entry.file_name() == "xl.meta" && entry.file_type()?.is_file() && entry.metadata()?.len() > 0 {
            metadata = true;
            continue;
        }
        if data || !entry.file_type()?.is_dir() || entry.file_name().to_str().and_then(|id| Uuid::parse_str(id).ok()).is_none() {
            return Err(invalid());
        }
        for child in fs::read_dir(entry.path())? {
            let child = child?;
            if !child.file_type()?.is_file() {
                return Err(invalid());
            }
            let name = child.file_name();
            match name.to_str() {
                Some("part.1") => data = true,
                Some("part.1.meta") => {}
                Some(name) if name.starts_with("part.1.integrity.") => {}
                _ => return Err(invalid()),
            }
        }
        if !data {
            return Err(invalid());
        }
    }
    if live && !metadata {
        return Err(invalid());
    }
    Ok(metadata || data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staging_inventory_counts_physical_residue_and_requires_the_complete_set() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let roots: Vec<_> = (0..DRIVES).map(|i| tmp.path().join(format!("drive-{i}"))).collect();
        let members: Vec<_> = (0..DRIVES).map(|_| Uuid::new_v4()).collect();
        let deployment = Uuid::new_v4();
        let bucket = Uuid::new_v4();
        let object = Uuid::new_v4();
        let key = internal_physical_key(bucket, object, 0, Uuid::new_v4());
        let committed = BTreeSet::from([PathBuf::from(&key)]);
        for (root, drive) in roots.iter().zip(&members) {
            let meta = root.join(RUSTFS_META_BUCKET);
            fs::create_dir_all(meta.join("tmp/.trash"))?;
            let format = serde_json::json!({"format": "xl", "id": deployment, "xl": {"this": drive, "sets": [members]}});
            fs::write(meta.join("format.json"), format.to_string())?;
            fs::create_dir_all(meta.join(&key))?;
            fs::write(meta.join(&key).join("xl.meta"), b"inline shard")?;
        }
        let count = || inspect(&roots, deployment, &members, bucket, object, &committed);
        let meta = roots[0].join(RUSTFS_META_BUCKET);
        let other = meta.join(internal_physical_key(bucket, Uuid::new_v4(), 0, Uuid::new_v4()));
        fs::create_dir_all(&other)?;
        fs::write(other.join("xl.meta"), b"another object")?;
        assert_eq!(count()?, 0);
        assert!(inspect(&roots[..3], deployment, &members, bucket, object, &committed).is_err());
        assert!(inspect(&roots, Uuid::new_v4(), &members, bucket, object, &committed).is_err());

        let abandoned = internal_physical_key(bucket, object, 1, Uuid::new_v4());
        for root in &roots[..2] {
            let path = root.join(RUSTFS_META_BUCKET).join(&abandoned);
            fs::create_dir_all(&path)?;
            fs::write(path.join("xl.meta"), b"orphaned inline shard")?;
        }
        assert_eq!(count()?, 2);
        let stage = meta
            .join("tmp")
            .join(Uuid::new_v4().to_string())
            .join(Uuid::new_v4().to_string());
        fs::create_dir_all(&stage)?;
        fs::write(stage.join("part.1"), b"unpublished shard")?;
        fs::write(stage.join("part.1.meta"), b"sidecar")?;
        assert_eq!(count()?, 3);

        fs::remove_file(meta.join(&key).join("xl.meta"))?;
        assert!(count().is_err());
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn staging_inventory_rejects_symlinks_and_unrecognized_files() -> io::Result<()> {
        let tmp = tempfile::tempdir()?;
        let leaf = tmp.path().join("attempt");
        fs::create_dir(&leaf)?;
        fs::write(tmp.path().join("other"), b"unrelated metadata")?;
        std::os::unix::fs::symlink(tmp.path().join("other"), leaf.join("xl.meta"))?;
        assert!(shard_present(&leaf, true).is_err());
        fs::remove_file(leaf.join("xl.meta"))?;
        fs::write(leaf.join("unrecognized"), b"unknown")?;
        assert!(shard_present(&leaf, false).is_err());
        Ok(())
    }
}
