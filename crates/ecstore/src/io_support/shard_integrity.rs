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

use crate::disk::{DiskAPI, DiskStore, FileReader};
use crate::erasure::codec::shard_buf::ShardBytes;
use bytes::Bytes;
use futures::{StreamExt, stream::FuturesUnordered};
use rustfs_filemeta::FileInfo;
use rustfs_filemeta::shard_integrity::{
    IntegrityLayout, MAX_INLINE_PROOF_BYTES, PartIntegrity, SUFFIX_INLINE_INTEGRITY, node_digest,
};
use rustfs_utils::http::{contains_key_str, get_consistent_str, insert_str};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::Mutex;

const MEMORY_LIMIT: usize = 1024 * 1024;
const COPY_CHUNK_SIZE: usize = 64 * 1024;

pub(crate) fn deep_read_status(error: &io::Error) -> usize {
    if matches!(error.kind(), io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof)
        || matches!(
            error
                .get_ref()
                .and_then(|e| e.downcast_ref::<crate::disk::error::DiskError>()),
            Some(crate::disk::error::DiskError::FileNotFound | crate::disk::error::DiskError::FileVersionNotFound)
        )
    {
        crate::disk::CHECK_PART_FILE_CORRUPT
    } else {
        crate::disk::CHECK_PART_UNKNOWN
    }
}

fn proof_read_error(error: crate::disk::error::DiskError) -> io::Error {
    use crate::disk::error::DiskError;
    match error {
        DiskError::FileNotFound | DiskError::FileVersionNotFound => io::Error::new(io::ErrorKind::NotFound, error),
        other => crate::disk::error::terminal_read_error_to_io(other),
    }
}

fn corrupt() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "shard integrity verification failed")
}

/// Validate an inline index against the commitment of this physical part.
pub(crate) fn decode_inline_index(part: &PartIntegrity, value: &str) -> Option<Bytes> {
    let size = part.index_size().ok()?;
    if size > MAX_INLINE_PROOF_BYTES || value.len() > MAX_INLINE_PROOF_BYTES.div_ceil(3) * 4 {
        return None;
    }
    let decoded = base64_simd::STANDARD.decode_to_vec(value).ok()?;
    if decoded.len() != size || !decoded.starts_with(&part.index_header()) {
        return None;
    }
    for stripe in 0..part.stripes {
        let offset = part.record_offset(stripe).ok()?;
        part.verify_record(stripe, decoded.get(offset..offset + part.record_size())?)
            .ok()?;
    }
    Some(Bytes::from(decoded))
}

/// Only encoded digest rows are retained. Payload bytes never enter the spool.
/// Large parts spill to an anonymous temporary file; cancellation drops it.
pub(crate) struct IntegrityBuilder {
    part: PartIntegrity,
    rows: Vec<u8>,
    spill: Option<tokio::fs::File>,
    prepared: Option<Box<PreparedIntegrity>>,
}

impl IntegrityBuilder {
    pub(crate) fn new(layout: IntegrityLayout, number: usize) -> io::Result<Self> {
        Ok(Self {
            part: PartIntegrity::new(layout, number).map_err(|_| corrupt())?,
            rows: Vec::new(),
            spill: None,
            prepared: None,
        })
    }

    pub(crate) fn part(&self) -> &PartIntegrity {
        &self.part
    }

    pub(crate) async fn push<'a>(&mut self, shards: impl ExactSizeIterator<Item = &'a [u8]>) -> io::Result<()> {
        self.push_with_precomputed(shards, &[]).await
    }

    pub(crate) async fn push_with_precomputed<'a>(
        &mut self,
        shards: impl ExactSizeIterator<Item = &'a [u8]>,
        precomputed: &[Option<[u8; 32]>],
    ) -> io::Result<()> {
        if shards.len() != self.part.layout.shards() {
            return Err(corrupt());
        }
        let mut row = Vec::with_capacity(shards.len() * 32);
        for (index, payload) in shards.enumerate() {
            let digest = match precomputed.get(index).copied().flatten() {
                Some(digest) => digest,
                None => self
                    .part
                    .shard_digest(self.part.stripes, index, payload)
                    .map_err(|_| corrupt())?,
            };
            row.extend_from_slice(&digest);
        }
        self.append(&row).await?;
        self.part.stripes = self.part.stripes.checked_add(1).ok_or_else(corrupt)?;
        Ok(())
    }

    async fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.rows.extend_from_slice(bytes);
        if self.rows.len() >= MEMORY_LIMIT {
            if self.spill.is_none() {
                let file = tokio::task::spawn_blocking(tempfile::tempfile)
                    .await
                    .map_err(io::Error::other)??;
                self.spill = Some(tokio::fs::File::from_std(file));
            }
            if let Some(file) = &mut self.spill {
                file.write_all(&self.rows).await?;
                self.rows.clear();
            }
        }
        Ok(())
    }

    async fn take_spool(&mut self) -> io::Result<Spool> {
        let rows = std::mem::take(&mut self.rows);
        if let Some(mut file) = self.spill.take() {
            file.write_all(&rows).await?;
            file.flush().await?;
            Ok(Spool::File(file.into_std().await))
        } else {
            Ok(Spool::Memory(rows))
        }
    }

    pub(crate) async fn prepare(&mut self, size: usize) -> io::Result<&mut PreparedIntegrity> {
        if self.prepared.is_none() {
            self.part.size = size.try_into().map_err(|_| corrupt())?;
            self.part.validate().map_err(|_| corrupt())?;
            let part = self.part.clone();
            let rows = self.take_spool().await?;
            let prepared = if part.stripes < 16 {
                build_index(part, rows)?
            } else {
                tokio::task::spawn_blocking(move || build_index(part, rows))
                    .await
                    .map_err(io::Error::other)??
            };
            self.prepared = Some(Box::new(prepared));
        }
        self.prepared.as_deref_mut().ok_or_else(corrupt)
    }

    pub(crate) fn set_prewritten_disks(&mut self, prewritten_disks: Vec<bool>) {
        if let Some(prepared) = self.prepared.as_deref_mut() {
            prepared.set_prewritten_disks(prewritten_disks);
        }
    }

    pub(crate) async fn finish(mut self, size: usize) -> io::Result<PreparedIntegrity> {
        if let Some(prepared) = self.prepared {
            return Ok(*prepared);
        }
        self.prepare(size).await?;
        self.prepared.map(|p| *p).ok_or_else(corrupt)
    }
}

enum Spool {
    Memory(Vec<u8>),
    File(std::fs::File),
}

impl Spool {
    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        if let Self::Memory(buffer) = self
            && buffer.len() + bytes.len() > MEMORY_LIMIT
        {
            let mut file = tempfile::tempfile()?;
            file.write_all(buffer)?;
            *self = Self::File(file);
        }
        match self {
            Self::Memory(buffer) => buffer.extend_from_slice(bytes),
            Self::File(file) => {
                file.seek(SeekFrom::End(0))?;
                file.write_all(bytes)?;
            }
        }
        Ok(())
    }

    fn read_at(&mut self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        match self {
            Self::Memory(buffer) => {
                let offset = usize::try_from(offset).map_err(|_| corrupt())?;
                let end = offset.checked_add(out.len()).ok_or_else(corrupt)?;
                out.copy_from_slice(buffer.get(offset..end).ok_or_else(corrupt)?);
                Ok(())
            }
            Self::File(file) => {
                file.seek(SeekFrom::Start(offset))?;
                file.read_exact(out)
            }
        }
    }
}

fn build_index(mut part: PartIntegrity, mut rows: Spool) -> io::Result<PreparedIntegrity> {
    let leaves = u64::from(part.stripes.max(1)).next_power_of_two();
    let mut tree = Spool::Memory(Vec::new());
    let row_size = part.layout.shards() * 32;
    let mut row = vec![0; row_size];
    for stripe in 0..leaves {
        let stripe_number = u32::try_from(stripe).map_err(|_| corrupt())?;
        let digest = if stripe < u64::from(part.stripes) {
            rows.read_at(stripe * u64::try_from(row_size).map_err(|_| corrupt())?, &mut row)?;
            part.leaf_digest(stripe_number, &row).map_err(|_| corrupt())?
        } else {
            part.padding_digest(stripe_number)
        };
        tree.append(&digest)?;
    }
    let mut levels = vec![0u64];
    let mut count = leaves;
    let mut level_offset = 0;
    let mut next_offset = leaves * 32;
    let mut pair = [0; 64];
    while count > 1 {
        for pair_number in 0..count / 2 {
            tree.read_at(level_offset + pair_number * 64, &mut pair)?;
            let left = pair[..32].try_into().map_err(|_| corrupt())?;
            let right = pair[32..].try_into().map_err(|_| corrupt())?;
            tree.append(&node_digest(left, right))?;
        }
        levels.push(next_offset);
        level_offset = next_offset;
        count /= 2;
        next_offset += count * 32;
    }
    let mut root = [0; 32];
    tree.read_at(level_offset, &mut root)?;
    part.root = part.root_digest(&root);
    let mut index = Spool::Memory(Vec::new());
    index.append(&part.index_header())?;
    let mut sibling = [0; 32];
    for stripe in 0..part.stripes {
        rows.read_at(u64::from(stripe) * u64::try_from(row_size).map_err(|_| corrupt())?, &mut row)?;
        index.append(&row)?;
        let mut position = u64::from(stripe);
        for &offset in levels.iter().take(levels.len() - 1) {
            tree.read_at(offset + (position ^ 1) * 32, &mut sibling)?;
            index.append(&sibling)?;
            position >>= 1;
        }
    }
    Ok(PreparedIntegrity {
        part,
        index,
        prewritten_disks: Vec::new(),
    })
}

pub(crate) struct PreparedIntegrity {
    pub(crate) part: PartIntegrity,
    index: Spool,
    prewritten_disks: Vec<bool>,
}

impl PreparedIntegrity {
    pub(crate) async fn copy_from(proof: &PartProofReader) -> io::Result<Self> {
        let mut builder = IntegrityBuilder {
            part: proof.part.clone(),
            rows: proof.part.index_header().to_vec(),
            spill: None,
            prepared: None,
        };
        for stripe in 0..proof.part.stripes {
            builder.append(&proof.record(stripe).await?).await?;
        }
        let index = builder.take_spool().await?;
        Ok(Self {
            part: proof.part.clone(),
            index,
            prewritten_disks: Vec::new(),
        })
    }

    pub(crate) fn memory_bytes(&self) -> Option<Bytes> {
        match &self.index {
            Spool::Memory(bytes) => Some(Bytes::copy_from_slice(bytes)),
            Spool::File(_) => None,
        }
    }

    pub(crate) fn set_prewritten_disks(&mut self, prewritten_disks: Vec<bool>) {
        self.prewritten_disks = prewritten_disks;
    }

    fn inline_index_slice(&self) -> io::Result<&[u8]> {
        match &self.index {
            Spool::Memory(bytes) if bytes.len() <= MAX_INLINE_PROOF_BYTES => Ok(bytes.as_slice()),
            _ => Err(corrupt()),
        }
    }

    #[cfg(test)]
    pub(crate) fn inline_bytes(&self) -> io::Result<Bytes> {
        self.inline_index_slice().map(Bytes::copy_from_slice)
    }

    pub(crate) fn set_inline_metadata(&self, fi: &mut FileInfo) -> io::Result<()> {
        insert_str(
            &mut fi.metadata,
            SUFFIX_INLINE_INTEGRITY,
            base64_simd::STANDARD.encode_to_string(self.inline_index_slice()?),
        );
        Ok(())
    }

    /// A disk survives only if BOTH payload and index writes succeed. The caller
    /// supplies the surviving payload disks and rechecks the commit quorum.
    pub(crate) async fn write(
        self,
        disks: &mut [Option<DiskStore>],
        original_volume: &str,
        volume: &str,
        directory: &str,
    ) -> io::Result<PartIntegrity> {
        self.write_with_quorum(disks, original_volume, volume, directory, None).await
    }

    pub(crate) async fn write_with_quorum(
        self,
        disks: &mut [Option<DiskStore>],
        original_volume: &str,
        volume: &str,
        directory: &str,
        post_quorum_quorum: Option<usize>,
    ) -> io::Result<PartIntegrity> {
        const INTEGRITY_POST_QUORUM_GRACE: std::time::Duration = std::time::Duration::from_millis(300);
        let length = self.part.index_size().map_err(|_| corrupt())?;
        let length_i64 = i64::try_from(length).map_err(|_| corrupt())?;
        let sidecar_path = || format!("{directory}/{}", self.part.file_name());
        let mut file = match self.index {
            Spool::Memory(bytes) => {
                if disks
                    .iter()
                    .enumerate()
                    .all(|(idx, disk)| disk.is_none() || self.prewritten_disks.get(idx).copied().unwrap_or(false))
                {
                    return Ok(self.part);
                }
                let path = sidecar_path();
                let payload = Bytes::from(bytes);
                let prewritten_disks = &self.prewritten_disks;
                if let Some(quorum) = post_quorum_quorum {
                    use futures::stream::{FuturesUnordered, StreamExt};

                    let mut succeeded = vec![false; disks.len()];
                    let mut ok_count = 0usize;
                    let mut pending = FuturesUnordered::new();
                    for (idx, disk_opt) in disks.iter().enumerate() {
                        if prewritten_disks.get(idx).copied().unwrap_or(false) && disk_opt.is_some() {
                            succeeded[idx] = true;
                            ok_count = ok_count.saturating_add(1);
                            continue;
                        }
                        let Some(disk) = disk_opt.as_ref() else {
                            continue;
                        };
                        let path = &path;
                        let payload = &payload;
                        pending.push(async move {
                            let res = tokio::time::timeout(std::time::Duration::from_secs(60), async {
                                let mut writer = disk
                                    .create_file(original_volume, volume, path, length_i64)
                                    .await
                                    .map_err(io::Error::other)?;
                                if let Some(local) = crate::disk::as_lazy_local_file_writer_mut(&mut *writer) {
                                    local.write_all_bytes(payload.clone()).await?;
                                } else {
                                    writer.write_all(payload).await?;
                                }
                                writer.shutdown().await
                            })
                            .await;
                            (idx, matches!(res, Ok(Ok(()))))
                        });
                    }
                    let mut grace_deadline = (ok_count >= quorum && !pending.is_empty())
                        .then(|| tokio::time::Instant::now() + INTEGRITY_POST_QUORUM_GRACE);
                    loop {
                        let next = if let Some(deadline) = grace_deadline {
                            tokio::select! {
                                biased;
                                item = pending.next() => item,
                                _ = tokio::time::sleep_until(deadline) => None,
                            }
                        } else {
                            pending.next().await
                        };
                        let Some((idx, ok)) = next else {
                            break;
                        };
                        if ok {
                            succeeded[idx] = true;
                            ok_count = ok_count.saturating_add(1);
                            if grace_deadline.is_none() && ok_count >= quorum && !pending.is_empty() {
                                grace_deadline = Some(tokio::time::Instant::now() + INTEGRITY_POST_QUORUM_GRACE);
                            }
                        }
                    }
                    drop(pending);
                    for (idx, disk_opt) in disks.iter_mut().enumerate() {
                        if !succeeded[idx] {
                            *disk_opt = None;
                        }
                    }
                    return Ok(self.part);
                }
                futures::future::join_all(disks.iter_mut().enumerate().map(|(idx, disk_opt)| {
                    let path = &path;
                    let payload = &payload;
                    let already_written = prewritten_disks.get(idx).copied().unwrap_or(false);
                    async move {
                        if already_written {
                            return;
                        }
                        let Some(disk) = disk_opt.as_ref() else {
                            return;
                        };
                        let res = tokio::time::timeout(std::time::Duration::from_secs(60), async {
                            let mut writer = disk
                                .create_file(original_volume, volume, path, length_i64)
                                .await
                                .map_err(io::Error::other)?;
                            if let Some(local) = crate::disk::as_lazy_local_file_writer_mut(&mut *writer) {
                                local.write_all_bytes(payload.clone()).await?;
                            } else {
                                writer.write_all(payload).await?;
                            }
                            writer.shutdown().await
                        })
                        .await;
                        if !matches!(res, Ok(Ok(()))) {
                            *disk_opt = None;
                        }
                    }
                }))
                .await;
                return Ok(self.part);
            }
            Spool::File(file) => file,
        };
        let path = sidecar_path();
        let mut writers = if let Some(quorum) = post_quorum_quorum {
            use futures::stream::{FuturesUnordered, StreamExt};

            let mut out: Vec<Option<_>> = std::iter::repeat_with(|| None).take(disks.len()).collect();
            let mut pending: FuturesUnordered<_> = disks
                .iter()
                .enumerate()
                .filter_map(|(idx, disk)| {
                    let disk = disk.as_ref()?;
                    let path = &path;
                    Some(async move {
                        let w = disk.create_file(original_volume, volume, path, length_i64).await.ok();
                        (idx, w)
                    })
                })
                .collect();
            let mut ok_count = 0usize;
            let mut grace_deadline: Option<tokio::time::Instant> = None;
            loop {
                let next = if let Some(deadline) = grace_deadline {
                    tokio::select! {
                        biased;
                        item = pending.next() => item,
                        _ = tokio::time::sleep_until(deadline) => None,
                    }
                } else {
                    pending.next().await
                };
                let Some((idx, writer)) = next else {
                    break;
                };
                if writer.is_some() {
                    ok_count = ok_count.saturating_add(1);
                }
                out[idx] = writer;
                if grace_deadline.is_none() && ok_count >= quorum && !pending.is_empty() {
                    grace_deadline = Some(tokio::time::Instant::now() + INTEGRITY_POST_QUORUM_GRACE);
                }
            }
            drop(pending);
            out
        } else {
            futures::future::join_all(disks.iter().map(|disk| async {
                match disk {
                    Some(disk) => disk
                        .create_file(original_volume, volume, &path, length_i64)
                        .await
                        .map(Some)
                        .map_err(io::Error::other),
                    None => Ok(None),
                }
            }))
            .await
            .into_iter()
            .map(Result::ok)
            .map(Option::flatten)
            .collect::<Vec<_>>()
        };
        // The file has a single owner; duplicated descriptors share offsets.
        file = tokio::task::spawn_blocking(move || {
            file.seek(SeekFrom::Start(0))?;
            io::Result::Ok(file)
        })
        .await
        .map_err(io::Error::other)??;
        let mut source = tokio::fs::File::from_std(file);
        let mut buffer = vec![0; COPY_CHUNK_SIZE.min(length)];
        loop {
            let n = source.read(&mut buffer).await?;
            if n == 0 {
                break;
            }
            futures::future::join_all(writers.iter_mut().map(|writer| {
                let bytes = &buffer[..n];
                async move {
                    if let Some(inner) = writer
                        && !matches!(
                            tokio::time::timeout(std::time::Duration::from_secs(60), inner.write_all(bytes)).await,
                            Ok(Ok(()))
                        )
                    {
                        *writer = None;
                    }
                }
            }))
            .await;
        }
        futures::future::join_all(writers.iter_mut().zip(disks.iter_mut()).map(|(writer, disk)| async move {
            let success = if let Some(writer) = writer {
                matches!(
                    tokio::time::timeout(std::time::Duration::from_secs(60), writer.shutdown()).await,
                    Ok(Ok(()))
                )
            } else {
                false
            };
            if !success {
                *disk = None;
            }
        }))
        .await;
        Ok(self.part)
    }
}

/// A shared, two-stripe cache coalesces the N readers' external proof fetches.
/// A missing local index may use any authenticated replica.
pub(crate) struct PartProofReader {
    pub(crate) part: PartIntegrity,
    // A replica only owns a path when its data directory differs from the first replica.
    sources: Vec<(DiskStore, Option<String>)>,
    shared_path: String,
    volume: String,
    inline: Option<Bytes>,
    read_end: Option<u32>,
    cached: Mutex<ProofCache>,
}

struct ProofWindow {
    next: u32,
    end: u32,
    reader: FileReader,
}

#[derive(Default)]
struct ProofCache {
    records: [Option<(u32, Bytes)>; 2],
    next_record: usize,
    preferred: usize,
    window: Option<ProofWindow>,
}

// The root is checked against the complete descriptor during authentication.
// A cache hit must carry the same geometry, part number, size and stripe count.
type VerifiedStripeKey = (PartIntegrity, u32);
const MAX_SHARED_CACHE_STRIPES: u32 = 4;
const PROOF_WINDOW_STRIPES: u32 = 16;

static VERIFIED_STRIPE_RECORDS: std::sync::LazyLock<parking_lot::Mutex<std::collections::HashMap<VerifiedStripeKey, Bytes>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(std::collections::HashMap::new()));

fn get_verified_stripe_record(part: &PartIntegrity, stripe: u32) -> Option<Bytes> {
    VERIFIED_STRIPE_RECORDS.lock().get(&(part.clone(), stripe)).cloned()
}

fn put_verified_stripe_record(part: &PartIntegrity, stripe: u32, record: Bytes) {
    let mut map = VERIFIED_STRIPE_RECORDS.lock();
    let key = (part.clone(), stripe);
    if map.len() >= 4096
        && let Some(evict_key) = map.keys().next().cloned()
    {
        map.remove(&evict_key);
    }
    map.insert(key, record);
}

pub(crate) fn invalidate_verified_stripe_records(generation: uuid::Uuid) {
    VERIFIED_STRIPE_RECORDS
        .lock()
        .retain(|(part, _), _| part.generation != generation);
}

impl PartProofReader {
    pub(crate) async fn reconstruction_proof<S: ShardBytes>(
        &self,
        stripe: usize,
        shards: &[Option<S>],
    ) -> io::Result<Option<ReconstructionProof>> {
        let mut missing = 0u16;
        for (index, shard) in shards.iter().take(usize::from(self.part.layout.data)).enumerate() {
            if shard.is_none() {
                missing |= 1 << index;
            }
        }
        if missing == 0 {
            return Ok(None);
        }
        let stripe = u32::try_from(stripe).map_err(|_| corrupt())?;
        Ok(Some(ReconstructionProof {
            part: self.part.clone(),
            stripe,
            record: self.record(stripe).await?,
            missing,
        }))
    }

    pub(crate) fn new(
        part: PartIntegrity,
        files: &[FileInfo],
        disks: &[Option<DiskStore>],
        volume: &str,
        object: &str,
        read_end: Option<u32>,
    ) -> io::Result<Arc<Self>> {
        part.validate().map_err(|_| corrupt())?;
        let mut disk_sources =
            smallvec::SmallVec::<(&DiskStore, uuid::Uuid), { crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT }>::new();
        let mut inline = None;
        let part_number = usize::try_from(part.number).ok();
        for (file, disk) in files.iter().zip(disks) {
            let part_index = part_number.and_then(|number| file.parts.binary_search_by_key(&number, |p| p.number).ok());
            if part_index.and_then(|index| file.parts[index].integrity.as_ref()) != Some(&part) {
                continue;
            }
            if let Some(candidate) =
                get_consistent_str(&file.metadata, SUFFIX_INLINE_INTEGRITY).and_then(|value| decode_inline_index(&part, value))
            {
                inline = Some(candidate);
                break;
            }
            if let (Some(disk), Some(directory)) = (disk, file.data_dir.filter(|id| !id.is_nil())) {
                disk_sources.push((disk, directory));
            }
        }

        // An authenticated inline index supplies all records for this part.
        let (sources, shared_path, volume) =
            if let Some(&(_, first_directory)) = disk_sources.first().filter(|_| inline.is_none()) {
                let file_name = part.file_name();
                let shared_path = format!("{object}/{first_directory}/{file_name}");
                let sources = disk_sources
                    .into_iter()
                    .map(|(disk, directory)| {
                        let path = (directory != first_directory).then(|| format!("{object}/{directory}/{file_name}"));
                        (disk.clone(), path)
                    })
                    .collect();
                (sources, shared_path, volume.to_owned())
            } else {
                (Vec::new(), String::new(), String::new())
            };
        Ok(Arc::new(Self {
            part,
            sources,
            shared_path,
            volume,
            inline,
            read_end,
            cached: Mutex::new(ProofCache::default()),
        }))
    }

    pub(crate) async fn record(&self, stripe: u32) -> io::Result<Bytes> {
        let offset = self.part.record_offset(stripe).map_err(|_| corrupt())?;
        let size = self.part.record_size();
        let end = self.read_end.unwrap_or(self.part.stripes).min(self.part.stripes);
        if stripe >= end {
            return Err(corrupt());
        }
        // Inline records are immutable and authenticated at construction.
        if let Some(inline) = &self.inline {
            return Ok(inline.slice(offset..offset + size));
        }
        let mut cached = self.cached.lock().await;
        if let Some((_, bytes)) = cached.records.iter().flatten().find(|(number, _)| *number == stripe) {
            return Ok(bytes.clone());
        }
        let share = self.part.stripes <= MAX_SHARED_CACHE_STRIPES;
        let shared = if share {
            get_verified_stripe_record(&self.part, stripe)
        } else {
            None
        };
        let record = if let Some(record) = shared {
            record
        } else {
            let window = cached.window.take().filter(|window| window.next == stripe);
            let end = if share {
                stripe + 1
            } else {
                end.min(stripe.saturating_add(PROOF_WINDOW_STRIPES))
            };
            // Only a cache miss needs the replica race and its timers. Keep
            // that state out of every shard read and write future.
            let (replica, record, next_window) =
                Box::pin(self.read_verified_record(stripe, offset, size, end, cached.preferred, window)).await?;
            cached.preferred = replica;
            cached.window = next_window;
            if share {
                put_verified_stripe_record(&self.part, stripe, record.clone());
            }
            record
        };
        let slot = cached.next_record;
        cached.records[slot] = Some((stripe, record.clone()));
        cached.next_record ^= 1;
        Ok(record)
    }

    async fn read_verified_record(
        &self,
        stripe: u32,
        offset: usize,
        size: usize,
        end: u32,
        preferred: usize,
        window: Option<ProofWindow>,
    ) -> io::Result<(usize, Bytes, Option<ProofWindow>)> {
        if self.sources.is_empty() {
            return Err(corrupt());
        }
        let read = |index: usize, window: Option<ProofWindow>| async move {
            let (disk, path) = &self.sources[index];
            let path = path.as_deref().unwrap_or(&self.shared_path);
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                let open = async |end: u32, bytes: &mut [u8]| {
                    let count = usize::try_from(end - stripe).map_err(|_| corrupt())?;
                    let length = size.checked_mul(count).ok_or_else(corrupt)?;
                    #[cfg(test)]
                    crate::set_disk::disk_call_counters::record_proof_stream_open(path, index);
                    let reader = disk
                        .read_file_stream(&self.volume, path, offset, length)
                        .await
                        .map_err(proof_read_error)?;
                    let mut reader = if count > 1 && disk.is_local() {
                        Box::new(tokio::io::BufReader::with_capacity(length, reader)) as FileReader
                    } else {
                        reader
                    };
                    reader.read_exact(bytes).await?;
                    io::Result::Ok(reader)
                };
                let mut bytes = vec![0; size];
                let next = stripe + 1;
                let continued = window.is_some();
                let (end, result) = if let Some(mut window) = window {
                    let result = window.reader.read_exact(&mut bytes).await.map(|_| window.reader);
                    (window.end, result)
                } else {
                    (end, open(end, &mut bytes).await)
                };
                let (end, reader) = match result {
                    Ok(reader) => (end, reader),
                    // A truncated window or broken continuation can leave the
                    // current record readable through a fresh exact request.
                    Err(error)
                        if (continued || end > next)
                            && !matches!(error.kind(), io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied) =>
                    {
                        (next, open(next, &mut bytes).await?)
                    }
                    Err(error) => return Err(error),
                };
                self.part.verify_record(stripe, &bytes).map_err(|_| corrupt())?;
                let window = (next < end).then_some(ProofWindow { next, end, reader });
                io::Result::Ok((index, Bytes::from(bytes), window))
            })
            .await
            .map_err(|error| io::Error::new(io::ErrorKind::TimedOut, error))?
        };
        if let [_] = self.sources.as_slice() {
            return read(preferred, window).await;
        }
        let primary = read(preferred, window);
        tokio::pin!(primary);
        let mut unavailable = None;
        let mut primary_pending = match tokio::time::timeout(std::time::Duration::from_millis(50), primary.as_mut()).await {
            Ok(Ok(record)) => return Ok(record),
            Ok(Err(error)) => {
                if deep_read_status(&error) == crate::disk::CHECK_PART_UNKNOWN {
                    unavailable = Some(error);
                }
                false
            }
            Err(_) => true,
        };
        let mut replicas: FuturesUnordered<_> = (0..self.sources.len())
            .filter(|&index| index != preferred)
            .map(|index| read(index, None))
            .collect();
        while primary_pending || !replicas.is_empty() {
            let result = tokio::select! {
                result = &mut primary, if primary_pending => {
                    primary_pending = false;
                    result
                }
                Some(result) = replicas.next() => result,
            };
            match result {
                Ok(record) => return Ok(record),
                Err(error) if deep_read_status(&error) == crate::disk::CHECK_PART_UNKNOWN => unavailable = Some(error),
                Err(_) => {}
            }
        }
        Err(unavailable.unwrap_or_else(corrupt))
    }

    pub(crate) async fn verify(&self, stripe: u32, index: usize, payload: &[u8]) -> io::Result<()> {
        let record = self.record(stripe).await?;
        // Authentication of the shared record is cached; payload digests are
        // always recomputed, including skip_verify and repaired-shard paths.
        let expected = record.get(index * 32..(index + 1) * 32).ok_or_else(corrupt)?;
        if self
            .part
            .shard_digest(stripe, index, payload)
            .map_err(|_| corrupt())?
            .as_slice()
            != expected
        {
            return Err(corrupt());
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct ShardVerifier {
    proof: Arc<PartProofReader>,
    coding_index: usize,
    first_stripe: u32,
    consumed: u32,
    advanced: Option<Arc<AtomicUsize>>,
}

impl ShardVerifier {
    pub(crate) fn proof(&self) -> Arc<PartProofReader> {
        Arc::clone(&self.proof)
    }
    pub(crate) fn new(
        proof: Arc<PartProofReader>,
        coding_index: usize,
        first_stripe: usize,
        advanced: Option<Arc<AtomicUsize>>,
    ) -> io::Result<Self> {
        if coding_index >= proof.part.layout.shards() {
            return Err(corrupt());
        }
        Ok(Self {
            proof,
            coding_index,
            first_stripe: first_stripe.try_into().map_err(|_| corrupt())?,
            consumed: 0,
            advanced,
        })
    }

    pub(crate) async fn verify(&mut self, payload: &[u8]) -> io::Result<()> {
        let advanced = self.advanced.as_ref().map_or(0, |value| value.load(Ordering::Acquire));
        let stripe = self
            .first_stripe
            .checked_add(u32::try_from(advanced).map_err(|_| corrupt())?)
            .and_then(|value| value.checked_add(self.consumed))
            .ok_or_else(corrupt)?;
        self.proof.verify(stripe, self.coding_index, payload).await?;
        self.consumed = self.consumed.checked_add(1).ok_or_else(corrupt)?;
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReconstructionProof {
    part: PartIntegrity,
    stripe: u32,
    record: Bytes,
    missing: u16,
}

impl ReconstructionProof {
    pub(crate) fn verify<S: ShardBytes>(&self, shards: &[Option<S>]) -> io::Result<()> {
        for index in 0..usize::from(self.part.layout.data) {
            if self.missing & (1 << index) == 0 {
                continue;
            }
            let payload = shards
                .get(index)
                .and_then(|shard| shard.as_ref().map(ShardBytes::as_slice))
                .ok_or_else(corrupt)?;
            let actual = self.part.shard_digest(self.stripe, index, payload).map_err(|_| corrupt())?;
            if self.record.get(index * 32..(index + 1) * 32) != Some(actual.as_slice()) {
                return Err(corrupt());
            }
        }
        Ok(())
    }
}

/// Deep scans verify stripes across all disks in lockstep so a single bounded
/// proof fetch serves all N payload checks. VerifyFile from an older peer is
/// deliberately not treated as evidence of this independent commitment.
pub(crate) async fn verify_deep_parts(
    files: &[FileInfo],
    disks: &[Option<DiskStore>],
    expected: &FileInfo,
    volume: &str,
    object: &str,
    statuses: &mut std::collections::HashMap<usize, Vec<usize>>,
) -> crate::disk::error::Result<()> {
    use crate::disk::error::DiskError;
    use crate::disk::{CHECK_PART_FILE_CORRUPT, CHECK_PART_SUCCESS, CHECK_PART_UNKNOWN, conv_part_err_to_int};
    use crate::io_support::bitrot::create_bitrot_reader_from_bytes;
    let erasure = crate::erasure::coding::Erasure::try_new_with_options(
        expected.erasure.data_blocks,
        expected.erasure.parity_blocks,
        expected.erasure.block_size,
        expected.uses_legacy_checksum,
    )
    .map_err(DiskError::from)?;
    let read_timeout = crate::disk::disk_store::get_object_disk_read_timeout();
    for (part_index, part) in expected.parts.iter().enumerate() {
        let commitment = part.integrity.as_ref().ok_or(DiskError::FileCorrupt)?;
        let proof = PartProofReader::new(commitment.clone(), files, disks, volume, object, None).map_err(DiskError::from)?;
        if commitment.stripes == 0 && commitment.root != commitment.root_digest(&commitment.padding_digest(0)) {
            return Err(DiskError::FileCorrupt);
        }
        let part_status = statuses.get_mut(&part_index).ok_or(DiskError::FileCorrupt)?;
        // Deep verification must consume every encoded stripe, including a
        // partial final stripe, before certifying the shard's integrity.
        let length = usize::try_from(erasure.shard_file_size(part.size as i64)).map_err(|_| DiskError::FileCorrupt)?;
        let mut readers = Vec::with_capacity(disks.len());
        for (index, disk) in disks.iter().enumerate() {
            if part_status[index] != CHECK_PART_UNKNOWN {
                readers.push(None);
                continue;
            }
            let file = &files[index];
            if file.erasure.get_checksum_info(part.number).algorithm != rustfs_utils::HashAlgorithm::HighwayHash256S {
                return Err(DiskError::BitrotHashAlgoInvalid);
            }
            let path = format!("{object}/{}/part.{}", file.data_dir.unwrap_or_default(), part.number);
            let result = create_bitrot_reader_from_bytes(
                file.data.clone(),
                disk.as_ref(),
                volume,
                &path,
                0,
                length,
                erasure.shard_size(),
                rustfs_utils::HashAlgorithm::HighwayHash256S,
                false,
                false,
            )
            .await;
            match result {
                Ok(Some(mut reader)) => {
                    let coding_index = expected
                        .erasure
                        .distribution
                        .get(index)
                        .and_then(|index| index.checked_sub(1))
                        .ok_or(DiskError::FileCorrupt)?;
                    reader
                        .set_integrity(ShardVerifier::new(Arc::clone(&proof), coding_index, 0, None).map_err(DiskError::from)?)
                        .map_err(DiskError::from)?;
                    readers.push(Some(reader));
                    part_status[index] = CHECK_PART_SUCCESS;
                }
                Ok(None) => {
                    readers.push(None);
                    part_status[index] = CHECK_PART_FILE_CORRUPT;
                }
                Err(error) => {
                    if !matches!(error, DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::FileCorrupt) {
                        return Err(error);
                    }
                    readers.push(None);
                    part_status[index] = conv_part_err_to_int(&Some(error));
                }
            }
        }
        let mut remaining = length;
        let mut buffers = vec![vec![0; erasure.shard_size().min(length)]; disks.len()];
        while remaining > 0 {
            let want = remaining.min(erasure.shard_size());
            let results = futures::future::join_all(readers.iter_mut().zip(&mut buffers).map(|(reader, buffer)| async move {
                let Some(reader) = reader else { return Ok(()) };
                let read = reader.read(&mut buffer[..want]);
                if read_timeout.is_zero() {
                    read.await.map(|_| ())
                } else {
                    tokio::time::timeout(read_timeout, read)
                        .await
                        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "integrity scan timed out"))?
                        .map(|_| ())
                }
            }))
            .await;
            for (index, result) in results.into_iter().enumerate() {
                #[cfg(feature = "test-util")]
                let result = if readers[index].is_some() && crate::set_disk::force_shard_timeout(volume, index) {
                    Err(io::ErrorKind::TimedOut.into())
                } else {
                    result
                };
                if let Err(error) = result {
                    part_status[index] = deep_read_status(&error);
                    readers[index] = None;
                }
            }
            remaining -= want;
        }
    }
    Ok(())
}

async fn verify_index_file(disk: &DiskStore, volume: &str, path: &str, part: &PartIntegrity) -> io::Result<()> {
    let size = part.index_size().map_err(|_| corrupt())?;
    let source = disk.read_file_stream(volume, path, 0, size).await.map_err(proof_read_error)?;
    let mut source = tokio::io::BufReader::with_capacity(COPY_CHUNK_SIZE, source);
    let mut header = [0; rustfs_filemeta::shard_integrity::INDEX_HEADER_SIZE];
    source.read_exact(&mut header).await?;
    if header != part.index_header() {
        return Err(corrupt());
    }
    let mut record = vec![0; part.record_size()];
    for stripe in 0..part.stripes {
        source.read_exact(&mut record).await?;
        part.verify_record(stripe, &record).map_err(|_| corrupt())?;
    }
    Ok(())
}

/// Restore only untrusted/missing proof replicas, under the existing root and
/// the caller's exclusive object lock. This does not rewrite payload or xl.meta.
pub(crate) async fn restore_proof_replicas(
    expected: &FileInfo,
    disks: &[Option<DiskStore>],
    volume: &str,
    object: &str,
) -> crate::disk::error::Result<usize> {
    use crate::disk::DeleteOptions;
    use crate::disk::RUSTFS_META_TMP_BUCKET;
    use crate::disk::error::DiskError;
    if contains_key_str(&expected.metadata, SUFFIX_INLINE_INTEGRITY) || expected.deleted || expected.is_remote() {
        return Ok(0);
    }
    let directory = expected.data_dir.filter(|id| !id.is_nil()).ok_or(DiskError::FileCorrupt)?;
    let mut repaired = 0;
    for part in &expected.parts {
        let part = part.integrity.as_ref().ok_or(DiskError::FileCorrupt)?;
        let path = format!("{object}/{directory}/{}", part.file_name());
        let checks = futures::future::join_all(disks.iter().map(|disk| async {
            let Some(disk) = disk else { return true };
            matches!(
                tokio::time::timeout(std::time::Duration::from_secs(60), verify_index_file(disk, volume, &path, part)).await,
                Ok(Ok(()))
            )
        }))
        .await;
        if checks.iter().all(|valid| *valid) {
            continue;
        }
        let proof = PartProofReader {
            part: part.clone(),
            sources: disks.iter().flatten().map(|disk| (disk.clone(), None)).collect(),
            shared_path: path.clone(),
            volume: volume.to_owned(),
            inline: None,
            read_end: None,
            cached: Mutex::new(ProofCache::default()),
        };
        let prepared = PreparedIntegrity::copy_from(&proof).await.map_err(DiskError::from)?;
        let temporary = format!("integrity-{}", uuid::Uuid::new_v4());
        let mut targets: Vec<_> = disks
            .iter()
            .zip(&checks)
            .map(|(disk, valid)| if *valid { None } else { disk.clone() })
            .collect();
        let result: crate::disk::error::Result<()> = async {
            prepared
                .write(&mut targets, volume, RUSTFS_META_TMP_BUCKET, &temporary)
                .await
                .map_err(DiskError::from)?;
            let source_path = format!("{temporary}/{}", part.file_name());
            for (index, valid) in checks.iter().enumerate() {
                if *valid {
                    continue;
                }
                let disk = targets[index].as_ref().ok_or(DiskError::ErasureWriteQuorum)?;
                disk.rename_file_durable(RUSTFS_META_TMP_BUCKET, &source_path, volume, &path)
                    .await?;
                repaired += 1;
            }
            Ok(())
        }
        .await;
        for disk in disks.iter().flatten() {
            let _ = disk
                .delete(
                    RUSTFS_META_TMP_BUCKET,
                    &temporary,
                    DeleteOptions {
                        recursive: true,
                        immediate: true,
                        ..Default::default()
                    },
                )
                .await;
        }
        result?;
    }
    Ok(repaired)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proof_read_keeps_missing_sidecars_distinct_from_outages() {
        use crate::disk::error::DiskError;
        use crate::disk::{CHECK_PART_FILE_CORRUPT, CHECK_PART_UNKNOWN};
        assert_eq!(deep_read_status(&proof_read_error(DiskError::FileNotFound)), CHECK_PART_FILE_CORRUPT);
        for error in [
            DiskError::DiskNotFound,
            DiskError::Timeout,
            DiskError::RemoteClientUnavailable("peer".into()),
        ] {
            assert_eq!(deep_read_status(&proof_read_error(error)), CHECK_PART_UNKNOWN);
        }
    }

    #[tokio::test]
    async fn integrity_index_rejects_donor_payload_record_position_and_generation() {
        let layout = IntegrityLayout::new(2, 2, 8, false).expect("layout");
        let mut builder = IntegrityBuilder::new(layout, 1).expect("builder");
        builder.part.generation = uuid::Uuid::parse_str("00112233-4455-4677-8899-aabbccddeeff").expect("fixed generation");
        let shards = [b"ABCD".as_slice(), b"EFGH", b"IJKL", b"MNOP"];
        builder.push(shards.into_iter()).await.expect("first stripe");
        builder.push(shards.into_iter()).await.expect("second stripe");
        let prepared = builder.finish(16).await.expect("index");
        let bytes = prepared.inline_bytes().expect("inline index");
        let part = prepared.part;
        // Frozen independently with Python hashlib from the v1 byte layout.
        let expected_root = [
            33, 254, 159, 226, 214, 235, 239, 175, 182, 132, 172, 81, 6, 234, 125, 187, 25, 98, 190, 6, 251, 241, 171, 33, 150,
            188, 179, 250, 26, 60, 47, 198,
        ];
        assert_eq!(part.root, expected_root);
        let offset = part.record_offset(0).expect("offset");
        let record = &bytes[offset..offset + part.record_size()];
        part.verify_shard(0, 0, shards[0], record).expect("target payload");
        assert!(part.verify_shard(0, 0, shards[1], record).is_err());
        assert!(part.verify_record(1, record).is_err());
        let mut other = part.clone();
        other.generation = uuid::Uuid::new_v4();
        assert!(other.verify_record(0, record).is_err());
        for position in [0, 32, record.len() - 1] {
            let mut corrupt_record = record.to_vec();
            corrupt_record[position] ^= 1;
            assert!(part.verify_record(0, &corrupt_record).is_err());
        }
        let proof = Arc::new(PartProofReader {
            part,
            sources: vec![],
            shared_path: String::new(),
            volume: "bucket".to_owned(),
            inline: Some(bytes),
            read_end: None,
            cached: Mutex::new(ProofCache::default()),
        });
        let mut verifier = ShardVerifier::new(proof, 0, 0, None).expect("verifier");
        verifier.verify(shards[0]).await.expect("stripe 0");
        verifier.verify(shards[0]).await.expect("stripe 1");
        assert!(verifier.verify(shards[0]).await.is_err(), "no clean success past committed stripes");
    }

    #[tokio::test]
    async fn integrity_reconstruction_rejects_wrong_decoder_output() {
        let mut builder = IntegrityBuilder::new(IntegrityLayout::new(2, 2, 8, false).expect("layout"), 1).expect("builder");
        builder
            .push([b"abcd".as_slice(), b"efgh", b"ijkl", b"mnop"].into_iter())
            .await
            .expect("stripe");
        let prepared = builder.finish(8).await.expect("index");
        let index = prepared.inline_bytes().expect("bytes");
        let proof = PartProofReader {
            part: prepared.part,
            inline: Some(index),
            read_end: None,
            sources: Vec::new(),
            shared_path: String::new(),
            volume: String::new(),
            cached: Mutex::new(ProofCache::default()),
        };
        let mut shards = vec![None, Some(b"efgh".to_vec()), Some(b"ijkl".to_vec()), Some(b"mnop".to_vec())];
        let verification = proof
            .reconstruction_proof(0, &shards)
            .await
            .expect("proof")
            .expect("missing data");
        shards[0] = Some(b"donr".to_vec());
        assert!(verification.verify(&shards).is_err());
        shards[0] = Some(b"abcd".to_vec());
        verification.verify(&shards).expect("verified reconstruction");
    }

    #[tokio::test]
    async fn integrity_builder_spills_without_changing_proofs() {
        let layout = IntegrityLayout::new(12, 4, 12, false).expect("layout");
        let mut builder = IntegrityBuilder::new(layout, 7).expect("builder");
        let shards = [b"x".as_slice(); 16];
        for _ in 0..2050 {
            builder.push(shards.into_iter()).await.expect("stripe");
        }
        assert!(builder.spill.is_some(), "digest rows exceed memory bound");
        let mut prepared = builder.finish(2050 * 12).await.expect("spilled tree");
        assert!(matches!(prepared.index, Spool::File(_)), "materialized index is also bounded");
        let mut record = vec![0; prepared.part.record_size()];
        for stripe in [0, 1025, 2049] {
            let offset = prepared.part.record_offset(stripe).expect("offset");
            prepared
                .index
                .read_at(u64::try_from(offset).expect("offset fits"), &mut record)
                .expect("proof");
            prepared.part.verify_shard(stripe, 15, b"x", &record).expect("spilled proof");
        }
    }

    #[tokio::test]
    async fn verified_stripe_record_cache_requires_exact_part_descriptor_and_verifies_payload() {
        let layout = IntegrityLayout::new(2, 2, 8, false).expect("layout");
        let mut builder = IntegrityBuilder::new(layout, 1).expect("builder");
        let shards = [b"ABCD".as_slice(), b"EFGH", b"IJKL", b"MNOP"];
        builder.push(shards.into_iter()).await.expect("stripe");
        builder.push(shards.into_iter()).await.expect("next stripe");
        let prepared = builder.finish(16).await.expect("index");
        let bytes = prepared.inline_bytes().expect("index bytes");
        let part = prepared.part;
        let offset = part.record_offset(0).expect("record offset");
        let record = bytes.slice(offset..offset + part.record_size());
        part.verify_record(0, &record)
            .expect("cache admission requires the exact descriptor");
        put_verified_stripe_record(&part, 0, record);

        let mut shortened = part.clone();
        shortened.size = 8;
        shortened.stripes = 1;
        let mismatched_reader = PartProofReader::new(shortened, &[], &[], "bucket", "object", None)
            .expect("the altered descriptor is structurally valid");
        assert!(
            mismatched_reader.verify(0, 0, shards[0]).await.is_err(),
            "a matching generation and root must not admit a shortened part"
        );

        let cached_reader = PartProofReader::new(part.clone(), &[], &[], "bucket", "object", None).expect("matching descriptor");
        cached_reader.verify(0, 0, shards[0]).await.expect("cached verify");
        invalidate_verified_stripe_records(part.generation);
        assert!(get_verified_stripe_record(&part, 0).is_none());
        cached_reader.verify(0, 0, shards[0]).await.expect("request-local verify");
        assert!(
            cached_reader.verify(0, 0, shards[1]).await.is_err(),
            "cached record must still reject corrupt or mismatched shard payloads"
        );
    }

    #[tokio::test]
    async fn shard_verifier_rejects_out_of_bounds_index_and_empty_proof_sources_fail_closed() {
        let mut builder = IntegrityBuilder::new(IntegrityLayout::new(2, 2, 8, false).expect("layout"), 1).expect("builder");
        builder
            .push([b"abcd".as_slice(), b"efgh", b"ijkl", b"mnop"].into_iter())
            .await
            .expect("stripe");
        let prepared = builder.finish(8).await.expect("index");
        let proof = Arc::new(PartProofReader {
            part: prepared.part,
            sources: Vec::new(),
            shared_path: String::new(),
            volume: "bucket".to_owned(),
            inline: None,
            read_end: None,
            cached: Mutex::new(ProofCache::default()),
        });

        // coding_index >= layout.shards() is rejected at construction time.
        let err = ShardVerifier::new(proof.clone(), 4, 0, None)
            .err()
            .expect("coding_index out of bounds must fail");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("shard integrity verification failed"));

        // Valid coding_index with neither inline bytes nor disk sources fails closed when reading stripe record.
        let mut verifier = ShardVerifier::new(proof, 0, 0, None).expect("verifier");
        let err = verifier
            .verify(b"abcd")
            .await
            .expect_err("empty proof sources with no inline index must fail closed");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("shard integrity verification failed"));
    }

    #[tokio::test]
    async fn proof_stream_reuses_bounded_windows_and_recovers_from_damaged_replicas() {
        use crate::set_disk::disk_call_counters;
        let (_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(Default::default()).await;
        let disks = store.pools[0].disk_set[0].get_local_disks().await;
        let volume = "proof-window";
        let path = "part.integrity";
        let mut builder = IntegrityBuilder::new(IntegrityLayout::new(1, 1, 8, false).expect("layout"), 1).expect("builder");
        for _ in 0..20 {
            builder.push([b"abcdefgh".as_slice(); 2].into_iter()).await.expect("stripe");
        }
        let prepared = builder.finish(160).await.expect("index");
        let bytes = prepared.inline_bytes().expect("small proof index");
        let mut inline_file = FileInfo {
            data_dir: Some(prepared.part.generation),
            parts: vec![rustfs_filemeta::ObjectPartInfo {
                number: 1,
                integrity: Some(prepared.part.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        let external_file = inline_file.clone();
        let mut divergent_file = external_file.clone();
        let divergent_directory = uuid::Uuid::new_v4();
        divergent_file.data_dir = Some(divergent_directory);
        let external_proof = PartProofReader::new(
            prepared.part.clone(),
            &[external_file.clone(), divergent_file],
            &disks,
            volume,
            "object",
            None,
        )
        .expect("external proof reader");
        let file_name = prepared.part.file_name();
        assert_eq!(external_proof.shared_path, format!("object/{}/{file_name}", prepared.part.generation));
        assert!(external_proof.sources[0].1.is_none());
        assert_eq!(
            external_proof.sources[1].1.as_deref(),
            Some(format!("object/{divergent_directory}/{file_name}").as_str())
        );
        prepared
            .set_inline_metadata(&mut inline_file)
            .expect("attach authenticated inline index");
        let inline_proof =
            PartProofReader::new(prepared.part.clone(), &[external_file, inline_file], &disks, volume, "object", None)
                .expect("inline proof reader");
        assert!(inline_proof.sources.is_empty(), "inline proofs do not need disk paths");
        assert!(inline_proof.volume.is_empty(), "inline proofs do not retain a disk volume");
        let offset = prepared.part.record_offset(0).expect("record offset");
        assert_eq!(
            inline_proof.record(0).await.expect("inline record"),
            bytes.slice(offset..offset + prepared.part.record_size())
        );

        let part = prepared.part;
        let sources: Vec<_> = disks.into_iter().flatten().map(|disk| (disk, None)).collect();
        assert_eq!(sources.len(), 2);
        for (disk, _) in &sources {
            disk.make_volume(volume).await.expect("create volume");
            disk.write_all(volume, path, bytes.clone())
                .await
                .expect("write full proof index");
        }

        let proof = PartProofReader {
            part: part.clone(),
            sources: vec![sources[0].clone()],
            shared_path: path.to_owned(),
            volume: volume.to_owned(),
            inline: None,
            read_end: Some(19),
            cached: Mutex::new(ProofCache::default()),
        };
        let calls = disk_call_counters::observe(path);
        for stripe in 2..19 {
            proof.verify(stripe, 0, b"abcdefgh").await.expect("verify requested stripe");
        }
        {
            let cached = proof.cached.lock().await;
            assert!(cached.window.is_none(), "the range ends inside the part");
            assert_eq!(
                [cached.next_record, cached.next_record ^ 1].map(|slot| cached.records[slot].as_ref().map(|(stripe, _)| *stripe)),
                [Some(17), Some(18)],
            );
        }
        proof
            .verify(17, 0, b"abcdefgh")
            .await
            .expect("the older retained stripe should still verify");
        assert!(proof.record(19).await.is_err(), "the request must not fetch a stripe outside its range");
        assert_eq!(calls.total(disk_call_counters::KIND_PROOF_STREAM_OPEN), 2, "17 stripes need two streams");
        drop(calls);

        let (mut stalled_writer, stalled_reader) = tokio::io::duplex(64);
        let hedged = PartProofReader {
            part: part.clone(),
            sources: sources.clone(),
            shared_path: path.to_owned(),
            volume: volume.to_owned(),
            inline: None,
            read_end: None,
            cached: Mutex::new(ProofCache {
                window: Some(ProofWindow {
                    next: 2,
                    end: 18,
                    reader: Box::new(stalled_reader),
                }),
                ..Default::default()
            }),
        };
        hedged
            .verify(2, 0, b"abcdefgh")
            .await
            .expect("a healthy replica must replace a stalled continuation");
        assert_eq!(hedged.cached.lock().await.preferred, 1);
        assert_eq!(
            stalled_writer
                .write_u8(0)
                .await
                .expect_err("the losing continuation must be dropped")
                .kind(),
            io::ErrorKind::BrokenPipe
        );

        let missing_path = "missing-part.integrity";
        let missing = PartProofReader {
            part: part.clone(),
            sources: vec![sources[0].clone()],
            shared_path: missing_path.to_owned(),
            volume: volume.to_owned(),
            inline: None,
            read_end: None,
            cached: Mutex::new(ProofCache::default()),
        };
        let calls = disk_call_counters::observe(missing_path);
        assert!(missing.record(2).await.is_err(), "a missing sidecar cannot authenticate the record");
        assert_eq!(
            calls.total(disk_call_counters::KIND_PROOF_STREAM_OPEN),
            1,
            "a shorter read cannot open a missing file"
        );
        drop(calls);

        let short_end = part.record_offset(4).expect("end of shortened index");
        let corrupt_offset = part.record_offset(3).expect("record offset");
        let mut damaged = bytes[..short_end].to_vec();
        damaged[corrupt_offset] ^= 1;
        sources[0]
            .0
            .write_all(volume, path, Bytes::from(damaged))
            .await
            .expect("damage preferred replica");
        let degraded = PartProofReader {
            part,
            sources: vec![sources[0].clone()],
            shared_path: path.to_owned(),
            volume: volume.to_owned(),
            inline: None,
            read_end: None,
            cached: Mutex::new(ProofCache::default()),
        };
        degraded
            .verify(2, 0, b"abcdefgh")
            .await
            .expect("intact record in a truncated replica");
        {
            let cached = degraded.cached.lock().await;
            assert_eq!(cached.preferred, 0, "a truncated suffix must not reject a valid requested record");
            assert!(cached.window.is_none());
        }
        let degraded = PartProofReader { sources, ..degraded };
        degraded
            .verify(3, 0, b"abcdefgh")
            .await
            .expect("recover the corrupt record from another replica");
        assert_eq!(degraded.cached.lock().await.preferred, 1);
    }

    #[tokio::test]
    async fn spilled_index_write_verify_and_restore_proof_replicas_round_trip() {
        let (_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(Default::default()).await;
        let mut disk_slots = store.pools[0].disk_set[0].get_local_disks().await;
        let disks: Vec<_> = disk_slots.iter().flatten().cloned().collect();
        assert_eq!(disks.len(), 2);
        let volume = "spilled-integrity-bucket";
        for disk in &disks {
            disk.make_volume(volume).await.expect("make volume");
        }

        // 2 shards (1 data + 1 parity) matches the 2-disk fixture; 2350 stripes * 448B > 1 MiB spills to Spool::File(_).
        let layout = IntegrityLayout::new(1, 1, 8, false).expect("layout");
        let mut builder = IntegrityBuilder::new(layout, 1).expect("builder");
        let shards = [b"abcdefgh".as_slice(); 2];
        for _ in 0..2350 {
            builder.push(shards.into_iter()).await.expect("stripe");
        }
        let part_size = 2350 * 8;
        let prepared = builder.finish(part_size).await.expect("spilled index");
        assert!(matches!(prepared.index, Spool::File(_)));

        let data_dir = uuid::Uuid::new_v4();
        let object = "object";
        let directory = format!("{object}/{data_dir}");
        let part = prepared
            .write_with_quorum(&mut disk_slots, volume, volume, &directory, Some(disks.len()))
            .await
            .expect("write spilled index");

        let rel_path = format!("{directory}/{}", part.file_name());
        for disk in &disks {
            verify_index_file(disk, volume, &rel_path, &part)
                .await
                .expect("verify spilled index on disk");
        }

        // Corrupt replica 0; restore_proof_replicas should repair it from healthy replica 1.
        disks[0]
            .write_all(volume, &rel_path, bytes::Bytes::from_static(b"corrupted-index"))
            .await
            .expect("corrupt disk 0");
        assert!(verify_index_file(&disks[0], volume, &rel_path, &part).await.is_err());

        let mut fi = rustfs_filemeta::FileInfo {
            volume: volume.to_owned(),
            name: object.to_owned(),
            data_dir: Some(data_dir),
            erasure: rustfs_filemeta::ErasureInfo {
                data_blocks: 1,
                parity_blocks: 1,
                block_size: 8,
                ..Default::default()
            },
            parts: vec![rustfs_filemeta::ObjectPartInfo {
                number: 1,
                size: part_size,
                actual_size: part_size as i64,
                integrity: Some(part.clone()),
                ..Default::default()
            }],
            ..Default::default()
        };
        fi.persist_shard_integrity().expect("persist shard integrity");
        let repaired = restore_proof_replicas(&fi, &disk_slots, volume, object)
            .await
            .expect("restore proof replica 0");
        assert_eq!(repaired, 1);
        verify_index_file(&disks[0], volume, &rel_path, &part)
            .await
            .expect("repaired replica 0 must verify");

        // Negative durability boundary: when all replicas are corrupted, restore_proof_replicas must fail closed.
        for disk in &disks {
            disk.write_all(volume, &rel_path, bytes::Bytes::from_static(b"all-corrupted"))
                .await
                .expect("corrupt all replicas");
        }
        let err = restore_proof_replicas(&fi, &disk_slots, volume, object)
            .await
            .expect_err("all corrupted proof replicas must fail closed");
        assert!(
            err.to_string().contains("shard integrity verification failed"),
            "unexpected error when all proof replicas are corrupt: {err}"
        );
    }
}
