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

//! Ephemeral AEAD-encrypted, byte-capped [`SpillStore`] for Lance `Session` scratch data.
//!
//! Each spill writer generates an independent random 256-bit key held in
//! [`Zeroizing<[u8; 32]>`], encrypts fixed-size frames via AES-256-GCM before
//! touching the OS filesystem, enforces both per-store and process-global byte
//! caps (returning `lance_core::Error::IO` on overflow), and unlinks the backing
//! file + releases reserved bytes + zeroizes key material on drop.

use std::{
    io,
    ops::Range,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll, ready},
    time::Duration,
};

use aes_gcm::{
    Aes256Gcm, Nonce,
    aead::{AeadInOut, KeyInit},
};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, future::BoxFuture, stream};
use lance_core::{
    Error, Result,
    deepsize::{Context as DeepSizeContext, DeepSizeOf},
};
use lance_io::{
    object_store::DEFAULT_LOCAL_IO_PARALLELISM,
    object_writer::WriteResult,
    spill::{Spill, SpillStore},
    traits::{ByteStream, Reader, Writer},
};
use object_store_lance::path::Path;
use rand::{TryRng as _, rngs::SysRng};
use tokio::io::AsyncWrite;
use zeroize::Zeroizing;

/// Default per-store encrypted spill cap (512 MiB).
pub(super) const DEFAULT_ENCRYPTED_SPILL_CAP_BYTES: u64 = 512 * 1024 * 1024;
/// Process-wide encrypted spill backstop (1 GiB) across all stores on the host.
const GLOBAL_ENCRYPTED_SPILL_CAP_BYTES: u64 = 1024 * 1024 * 1024;

/// Logical plaintext bytes per full encrypted frame (64 KiB).
pub(super) const FRAME_PLAINTEXT_BYTES: usize = 64 * 1024;
/// AES-256-GCM authentication tag length (128 bits).
pub(super) const GCM_TAG_BYTES: usize = 16;
/// Physical ciphertext + tag size for a full 64 KiB frame on disk.
const FULL_FRAME_PHYSICAL_BYTES: u64 = (FRAME_PLAINTEXT_BYTES + GCM_TAG_BYTES) as u64;
/// Stream read chunk size (16 frames = 1 MiB).
const STREAM_READ_BYTES: usize = 16 * FRAME_PLAINTEXT_BYTES;
const SPILL_AAD_DOMAIN: &[u8] = b"rustfs.vector.spill.v1\0";

static GLOBAL_SPILL_USED_BYTES: AtomicU64 = AtomicU64::new(0);

#[inline]
pub(super) fn physical_size_for_logical(logical_bytes: u64) -> Option<u64> {
    if logical_bytes == 0 {
        return Some(0);
    }
    let frames = logical_bytes.div_ceil(FRAME_PLAINTEXT_BYTES as u64);
    let tag_overhead = frames.checked_mul(GCM_TAG_BYTES as u64)?;
    logical_bytes.checked_add(tag_overhead)
}

fn try_reserve_atomic(counter: &AtomicU64, cap_bytes: u64, delta: u64) -> std::result::Result<(), u64> {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let Some(next) = current.checked_add(delta).filter(|&total| total <= cap_bytes) else {
            return Err(current);
        };
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return Ok(()),
            Err(observed) => current = observed,
        }
    }
}

fn release_atomic(counter: &AtomicU64, bytes: u64) {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current.saturating_sub(bytes);
        match counter.compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return,
            Err(observed) => current = observed,
        }
    }
}

#[derive(Debug, Clone)]
struct SpillQuota {
    cap_bytes: u64,
    used_bytes: Arc<AtomicU64>,
}

impl SpillQuota {
    fn new(cap_bytes: u64) -> Self {
        Self {
            cap_bytes,
            used_bytes: Arc::new(AtomicU64::new(0)),
        }
    }

    fn try_reserve(&self, delta: u64) -> io::Result<()> {
        if delta == 0 {
            return Ok(());
        }
        if let Err(used) = try_reserve_atomic(&self.used_bytes, self.cap_bytes, delta) {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "encrypted spill store byte cap exceeded: requested {delta} bytes with {used} of {} bytes already reserved",
                    self.cap_bytes
                ),
            ));
        }
        if let Err(global_used) = try_reserve_atomic(&GLOBAL_SPILL_USED_BYTES, GLOBAL_ENCRYPTED_SPILL_CAP_BYTES, delta) {
            release_atomic(&self.used_bytes, delta);
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "global encrypted spill byte cap exceeded: requested {delta} bytes with {global_used} of {GLOBAL_ENCRYPTED_SPILL_CAP_BYTES} bytes already reserved"
                ),
            ));
        }
        Ok(())
    }

    fn release(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        release_atomic(&GLOBAL_SPILL_USED_BYTES, bytes);
        release_atomic(&self.used_bytes, bytes);
    }

    #[cfg(test)]
    fn used(&self) -> u64 {
        self.used_bytes.load(Ordering::Acquire)
    }
}

struct EncryptedSpillKey {
    /// Explicit zeroizing raw 256-bit key material.
    _raw_key: Zeroizing<[u8; 32]>,
    nonce_prefix: [u8; 4],
    cipher: Aes256Gcm,
}

impl std::fmt::Debug for EncryptedSpillKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedSpillKey")
            .field("nonce_prefix", &self.nonce_prefix)
            .finish_non_exhaustive()
    }
}

impl EncryptedSpillKey {
    fn generate() -> io::Result<Self> {
        let mut raw_key = Zeroizing::new([0u8; 32]);
        SysRng.try_fill_bytes(raw_key.as_mut()).map_err(io::Error::other)?;
        let mut nonce_prefix = [0u8; 4];
        SysRng.try_fill_bytes(&mut nonce_prefix).map_err(io::Error::other)?;
        let cipher =
            Aes256Gcm::new_from_slice(raw_key.as_ref()).map_err(|_| io::Error::other("invalid AES-256-GCM spill key length"))?;
        Ok(Self {
            _raw_key: raw_key,
            nonce_prefix,
            cipher,
        })
    }

    fn frame_nonce_and_aad(
        &self,
        frame_idx: u64,
        plaintext_len: usize,
        is_final: bool,
    ) -> io::Result<([u8; 12], [u8; SPILL_AAD_DOMAIN.len() + 17])> {
        let len_u32 = u32::try_from(plaintext_len).map_err(|_| io::Error::other("encrypted spill frame length overflow"))?;
        let mut nonce = [0u8; 12];
        nonce[..4].copy_from_slice(&self.nonce_prefix);
        nonce[4..].copy_from_slice(&frame_idx.to_be_bytes());

        let mut aad = [0u8; SPILL_AAD_DOMAIN.len() + 17];
        let mut cursor = 0;
        aad[cursor..cursor + SPILL_AAD_DOMAIN.len()].copy_from_slice(SPILL_AAD_DOMAIN);
        cursor += SPILL_AAD_DOMAIN.len();
        aad[cursor..cursor + 4].copy_from_slice(&self.nonce_prefix);
        cursor += 4;
        aad[cursor..cursor + 8].copy_from_slice(&frame_idx.to_be_bytes());
        cursor += 8;
        aad[cursor] = u8::from(is_final);
        cursor += 1;
        aad[cursor..cursor + 4].copy_from_slice(&len_u32.to_be_bytes());

        Ok((nonce, aad))
    }

    fn encrypt_frame(&self, frame_idx: u64, plaintext: &[u8], is_final: bool, out: &mut Vec<u8>) -> io::Result<()> {
        if plaintext.is_empty() || plaintext.len() > FRAME_PLAINTEXT_BYTES {
            return Err(io::Error::other("invalid encrypted spill frame size"));
        }
        let (nonce, aad) = self.frame_nonce_and_aad(frame_idx, plaintext.len(), is_final)?;
        out.clear();
        out.reserve(plaintext.len() + GCM_TAG_BYTES);
        out.extend_from_slice(plaintext);
        self.cipher
            .encrypt_in_place(&Nonce::from(nonce), &aad, out)
            .map_err(|_| io::Error::other("AES-256-GCM spill frame encryption failed"))
    }

    fn decrypt_frame_in_place(
        &self,
        frame_idx: u64,
        plaintext_len: usize,
        is_final: bool,
        frame_bytes: &mut Vec<u8>,
    ) -> io::Result<()> {
        if plaintext_len == 0 || plaintext_len > FRAME_PLAINTEXT_BYTES || frame_bytes.len() != plaintext_len + GCM_TAG_BYTES {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "corrupt encrypted spill frame length"));
        }
        let (nonce, aad) = self.frame_nonce_and_aad(frame_idx, plaintext_len, is_final)?;
        self.cipher
            .decrypt_in_place(&Nonce::from(nonce), &aad, frame_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "AES-256-GCM spill authentication failed"))
    }
}

#[derive(Debug, Clone, Copy)]
struct SpillCompleted {
    logical_size: usize,
    total_frames: u64,
}

#[derive(Debug, Default)]
struct SpillSharedState {
    completed: OnceLock<SpillCompleted>,
}

#[derive(Debug)]
struct SpillAllocation {
    fs_path: PathBuf,
    os_path: Path,
    quota: SpillQuota,
    reserved_bytes: AtomicU64,
    key: Arc<EncryptedSpillKey>,
    shared_state: Arc<SpillSharedState>,
    _temp_dir: Arc<tempfile::TempDir>,
}

impl SpillAllocation {
    fn try_reserve(&self, delta_physical: u64) -> io::Result<()> {
        if delta_physical == 0 {
            return Ok(());
        }
        self.quota.try_reserve(delta_physical)?;
        self.reserved_bytes.fetch_add(delta_physical, Ordering::AcqRel);
        Ok(())
    }
}

impl Drop for SpillAllocation {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.fs_path);
        let reserved = self.reserved_bytes.swap(0, Ordering::AcqRel);
        self.quota.release(reserved);
    }
}

fn create_restricted_temp_dir() -> Result<tempfile::TempDir> {
    const ATTEMPTS: u32 = 5;
    let mut attempt = 0;
    loop {
        let mut builder = tempfile::Builder::new();
        builder.prefix("rustfs-vector-spill-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            builder.permissions(std::fs::Permissions::from_mode(0o700));
        }
        match builder.tempdir() {
            Ok(dir) => return Ok(dir),
            Err(err) if err.kind() == io::ErrorKind::PermissionDenied && attempt + 1 < ATTEMPTS => {
                attempt += 1;
                std::thread::sleep(Duration::from_millis(10 * u64::from(attempt)));
            }
            Err(err) => return Err(Error::from(err)),
        }
    }
}

fn open_restricted_spill_file(path: &std::path::Path) -> io::Result<std::fs::File> {
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    opts.open(path)
}

/// Ephemeral AEAD-encrypted, byte-capped [`SpillStore`].
#[derive(Debug)]
pub(crate) struct EncryptedSpillStore {
    temp_dir: Mutex<Option<Arc<tempfile::TempDir>>>,
    file_counter: AtomicU64,
    quota: SpillQuota,
}

impl Default for EncryptedSpillStore {
    fn default() -> Self {
        Self::with_cap(DEFAULT_ENCRYPTED_SPILL_CAP_BYTES)
    }
}

impl EncryptedSpillStore {
    pub(crate) fn with_cap(cap_bytes: u64) -> Self {
        Self {
            temp_dir: Mutex::new(None),
            file_counter: AtomicU64::new(0),
            quota: SpillQuota::new(cap_bytes),
        }
    }

    fn ensure_temp_dir(&self) -> Result<Arc<tempfile::TempDir>> {
        let mut guard = self
            .temp_dir
            .lock()
            .map_err(|_| Error::from(io::Error::other("encrypted spill directory mutex poisoned")))?;
        if let Some(existing) = guard.as_ref() {
            return Ok(existing.clone());
        }
        let dir = Arc::new(create_restricted_temp_dir()?);
        *guard = Some(dir.clone());
        Ok(dir)
    }

    #[cfg(test)]
    pub(crate) fn temp_dir_path(&self) -> Option<PathBuf> {
        self.temp_dir.lock().ok()?.as_ref().map(|dir| dir.path().to_path_buf())
    }

    #[cfg(test)]
    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.quota.used()
    }
}

#[async_trait]
impl SpillStore for EncryptedSpillStore {
    async fn new_spill(&self) -> Result<(Box<dyn Writer>, Box<dyn Spill>)> {
        let temp_dir = self.ensure_temp_dir()?;
        let idx = self.file_counter.fetch_add(1, Ordering::Relaxed);
        let fs_path = temp_dir.path().join(format!("spill_{idx:06}.enc"));
        let os_path = Path::from_absolute_path(&fs_path)?;
        let key = Arc::new(EncryptedSpillKey::generate()?);

        let create_path = fs_path.clone();
        let std_file = tokio::task::spawn_blocking(move || open_restricted_spill_file(&create_path))
            .await
            .map_err(|err| Error::from(io::Error::other(format!("encrypted spill file open task failed: {err}"))))??;
        let file = tokio::fs::File::from_std(std_file);

        let allocation = Arc::new(SpillAllocation {
            fs_path,
            os_path,
            quota: self.quota.clone(),
            reserved_bytes: AtomicU64::new(0),
            key,
            shared_state: Arc::new(SpillSharedState::default()),
            _temp_dir: temp_dir,
        });

        let writer = Box::new(EncryptedSpillWriter {
            inner: file,
            plaintext_buf: Zeroizing::new(Vec::with_capacity(FRAME_PLAINTEXT_BYTES)),
            pending_ciphertext: Vec::new(),
            pending_ciphertext_pos: 0,
            frame_idx: 0,
            logical_bytes: 0,
            stage: WriterStage::Active,
            allocation: allocation.clone(),
        });
        let spill = Box::new(EncryptedSpill { allocation });
        Ok((writer, spill))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WriterStage {
    Active,
    EncryptFinal,
    FlushingFinal,
    Done,
}

struct EncryptedSpillWriter {
    inner: tokio::fs::File,
    plaintext_buf: Zeroizing<Vec<u8>>,
    pending_ciphertext: Vec<u8>,
    pending_ciphertext_pos: usize,
    frame_idx: u64,
    logical_bytes: usize,
    stage: WriterStage,
    allocation: Arc<SpillAllocation>,
}

impl EncryptedSpillWriter {
    fn poll_drain_pending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while self.pending_ciphertext_pos < self.pending_ciphertext.len() {
            let n = ready!(Pin::new(&mut self.inner).poll_write(cx, &self.pending_ciphertext[self.pending_ciphertext_pos..]))?;
            if n == 0 {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "encrypted spill file write returned zero bytes",
                )));
            }
            self.pending_ciphertext_pos += n;
        }
        self.pending_ciphertext.clear();
        self.pending_ciphertext_pos = 0;
        Poll::Ready(Ok(()))
    }

    fn stage_current_frame(&mut self, is_final: bool) -> io::Result<()> {
        let next_frame = self
            .frame_idx
            .checked_add(1)
            .ok_or_else(|| io::Error::other("encrypted spill frame index overflow"))?;
        self.allocation
            .key
            .encrypt_frame(self.frame_idx, &self.plaintext_buf, is_final, &mut self.pending_ciphertext)?;
        self.pending_ciphertext_pos = 0;
        self.plaintext_buf.clear();
        self.frame_idx = next_frame;
        Ok(())
    }
}

impl AsyncWrite for EncryptedSpillWriter {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        if this.stage != WriterStage::Active {
            return Poll::Ready(Err(io::Error::other("cannot write to encrypted spill writer after shutdown")));
        }
        if buf.is_empty() {
            return Poll::Ready(Ok(0));
        }

        ready!(this.poll_drain_pending(cx))?;

        // A full frame in `plaintext_buf` plus a non-empty incoming `buf` proves
        // another frame will follow, so this frame is definitively `is_final = false`.
        if this.plaintext_buf.len() == FRAME_PLAINTEXT_BYTES {
            this.stage_current_frame(false)?;
            ready!(this.poll_drain_pending(cx))?;
        }

        let accept = buf.len().min(FRAME_PLAINTEXT_BYTES - this.plaintext_buf.len());
        let next_logical = this
            .logical_bytes
            .checked_add(accept)
            .ok_or_else(|| io::Error::other("encrypted spill logical size overflow"))?;
        let prev_physical = physical_size_for_logical(this.logical_bytes as u64)
            .ok_or_else(|| io::Error::other("encrypted spill physical size overflow"))?;
        let next_physical = physical_size_for_logical(next_logical as u64)
            .ok_or_else(|| io::Error::other("encrypted spill physical size overflow"))?;
        let delta_physical = next_physical
            .checked_sub(prev_physical)
            .ok_or_else(|| io::Error::other("encrypted spill physical size regression"))?;

        this.allocation.try_reserve(delta_physical)?;
        this.plaintext_buf.extend_from_slice(&buf[..accept]);
        this.logical_bytes = next_logical;
        Poll::Ready(Ok(accept))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        ready!(this.poll_drain_pending(cx))?;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        loop {
            match this.stage {
                WriterStage::Active => {
                    this.stage = WriterStage::EncryptFinal;
                }
                WriterStage::EncryptFinal => {
                    ready!(this.poll_drain_pending(cx))?;
                    if !this.plaintext_buf.is_empty() {
                        this.stage_current_frame(true)?;
                    }
                    this.stage = WriterStage::FlushingFinal;
                }
                WriterStage::FlushingFinal => {
                    ready!(this.poll_drain_pending(cx))?;
                    ready!(Pin::new(&mut this.inner).poll_shutdown(cx))?;
                    let _ = this.allocation.shared_state.completed.set(SpillCompleted {
                        logical_size: this.logical_bytes,
                        total_frames: this.frame_idx,
                    });
                    this.stage = WriterStage::Done;
                }
                WriterStage::Done => return Poll::Ready(Ok(())),
            }
        }
    }
}

#[async_trait]
impl Writer for EncryptedSpillWriter {
    async fn tell(&mut self) -> Result<usize> {
        Ok(self.logical_bytes)
    }

    async fn shutdown(&mut self) -> Result<WriteResult> {
        tokio::io::AsyncWriteExt::shutdown(self).await?;
        Ok(WriteResult {
            size: self.logical_bytes,
            e_tag: None,
        })
    }
}

struct EncryptedSpill {
    allocation: Arc<SpillAllocation>,
}

impl Drop for EncryptedSpill {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.allocation.fs_path);
    }
}

#[async_trait]
impl Spill for EncryptedSpill {
    async fn reader(&self) -> Result<Box<dyn Reader>> {
        let Some(&completed) = self.allocation.shared_state.completed.get() else {
            return Err(Error::invalid_input("spill reader requested before the writer was shut down"));
        };
        let path = self.allocation.fs_path.clone();
        let file = tokio::task::spawn_blocking(move || std::fs::File::open(path))
            .await
            .map_err(|err| Error::from(io::Error::other(format!("encrypted spill reader open task failed: {err}"))))??;
        Ok(Box::new(EncryptedSpillReader {
            file: Arc::new(file),
            path: self.allocation.os_path.clone(),
            logical_size: completed.logical_size,
            total_frames: completed.total_frames,
            key: self.allocation.key.clone(),
            _allocation: self.allocation.clone(),
        }))
    }
}

struct EncryptedSpillReader {
    file: Arc<std::fs::File>,
    path: Path,
    logical_size: usize,
    total_frames: u64,
    key: Arc<EncryptedSpillKey>,
    _allocation: Arc<SpillAllocation>,
}

impl std::fmt::Debug for EncryptedSpillReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptedSpillReader")
            .field("path", &self.path)
            .field("logical_size", &self.logical_size)
            .field("total_frames", &self.total_frames)
            .finish_non_exhaustive()
    }
}

impl DeepSizeOf for EncryptedSpillReader {
    fn deep_size_of_children(&self, context: &mut DeepSizeContext) -> usize {
        self.path.as_ref().deep_size_of_children(context)
    }
}

fn to_object_store_err(err: io::Error) -> object_store_lance::Error {
    object_store_lance::Error::Generic {
        store: "EncryptedSpillStore",
        source: Box::new(err),
    }
}

#[cfg(unix)]
fn read_exact_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::os::unix::fs::FileExt as _;
    file.read_exact_at(buf, offset)
}

#[cfg(not(unix))]
fn read_exact_at(file: &std::fs::File, buf: &mut [u8], offset: u64) -> io::Result<()> {
    use std::io::{Read as _, Seek as _, SeekFrom};
    let mut clone = file.try_clone()?;
    clone.seek(SeekFrom::Start(offset))?;
    clone.read_exact(buf)
}

impl EncryptedSpillReader {
    fn decrypt_range_blocking(
        file: &std::fs::File,
        key: &EncryptedSpillKey,
        logical_size: usize,
        total_frames: u64,
        range: Range<usize>,
    ) -> io::Result<Bytes> {
        if range.start > range.end || range.end > logical_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("encrypted spill range {range:?} exceeds logical size {logical_size}"),
            ));
        }
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        if total_frames == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "non-empty encrypted spill has zero frames"));
        }

        let first_frame = (range.start / FRAME_PLAINTEXT_BYTES) as u64;
        let last_frame = ((range.end - 1) / FRAME_PLAINTEXT_BYTES) as u64;
        if last_frame >= total_frames {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "encrypted spill frame index out of bounds"));
        }

        let frame_plaintext_len = |frame_idx: u64| -> usize {
            if frame_idx + 1 < total_frames {
                FRAME_PLAINTEXT_BYTES
            } else {
                let rem = logical_size % FRAME_PLAINTEXT_BYTES;
                if rem == 0 { FRAME_PLAINTEXT_BYTES } else { rem }
            }
        };

        let physical_start = first_frame
            .checked_mul(FULL_FRAME_PHYSICAL_BYTES)
            .ok_or_else(|| io::Error::other("encrypted spill physical offset overflow"))?;
        let last_frame_physical = (frame_plaintext_len(last_frame) + GCM_TAG_BYTES) as u64;
        let physical_end = last_frame
            .checked_mul(FULL_FRAME_PHYSICAL_BYTES)
            .and_then(|off| off.checked_add(last_frame_physical))
            .ok_or_else(|| io::Error::other("encrypted spill physical end overflow"))?;
        let physical_len = usize::try_from(physical_end - physical_start)
            .map_err(|_| io::Error::other("encrypted spill read buffer size overflow"))?;

        let mut encrypted_window = vec![0u8; physical_len];
        read_exact_at(file, &mut encrypted_window, physical_start)?;

        let mut output = Vec::with_capacity(range.len());
        let mut window_cursor = 0usize;
        let mut frame_buf = Zeroizing::new(Vec::with_capacity(FRAME_PLAINTEXT_BYTES + GCM_TAG_BYTES));

        for frame_idx in first_frame..=last_frame {
            let pt_len = frame_plaintext_len(frame_idx);
            let ct_len = pt_len + GCM_TAG_BYTES;
            let slice = encrypted_window
                .get(window_cursor..window_cursor + ct_len)
                .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "truncated encrypted spill window"))?;
            window_cursor += ct_len;

            frame_buf.clear();
            frame_buf.extend_from_slice(slice);
            let is_final = frame_idx + 1 == total_frames;
            key.decrypt_frame_in_place(frame_idx, pt_len, is_final, &mut frame_buf)?;

            let frame_logical_start = usize::try_from(frame_idx)
                .map_err(|_| io::Error::other("frame offset overflow"))?
                .checked_mul(FRAME_PLAINTEXT_BYTES)
                .ok_or_else(|| io::Error::other("frame offset overflow"))?;
            let copy_start = range.start.saturating_sub(frame_logical_start);
            let copy_end = (range.end - frame_logical_start).min(pt_len);
            output.extend_from_slice(&frame_buf[copy_start..copy_end]);
        }

        Ok(Bytes::from(output))
    }
}

impl Reader for EncryptedSpillReader {
    fn path(&self) -> &Path {
        &self.path
    }

    fn block_size(&self) -> usize {
        FRAME_PLAINTEXT_BYTES
    }

    fn io_parallelism(&self) -> usize {
        DEFAULT_LOCAL_IO_PARALLELISM
    }

    fn size(&self) -> BoxFuture<'_, object_store_lance::Result<usize>> {
        let logical_size = self.logical_size;
        Box::pin(async move { Ok(logical_size) })
    }

    fn get_range(&self, range: Range<usize>) -> BoxFuture<'static, object_store_lance::Result<Bytes>> {
        let file = self.file.clone();
        let key = self.key.clone();
        let logical_size = self.logical_size;
        let total_frames = self.total_frames;
        Box::pin(async move {
            tokio::task::spawn_blocking(move || Self::decrypt_range_blocking(&file, &key, logical_size, total_frames, range))
                .await
                .map_err(|err| to_object_store_err(io::Error::other(format!("encrypted spill read task panicked: {err}"))))?
                .map_err(to_object_store_err)
        })
    }

    fn get_all(&self) -> BoxFuture<'_, object_store_lance::Result<Bytes>> {
        self.get_range(0..self.logical_size)
    }

    fn get_stream(&self) -> BoxFuture<'_, object_store_lance::Result<ByteStream>> {
        self.get_range_stream(0..self.logical_size)
    }

    fn get_range_stream(&self, range: Range<usize>) -> BoxFuture<'_, object_store_lance::Result<ByteStream>> {
        if range.start > range.end || range.end > self.logical_size {
            let logical_size = self.logical_size;
            return Box::pin(async move {
                Err(to_object_store_err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("encrypted spill stream range {range:?} exceeds logical size {logical_size}"),
                )))
            });
        }
        let file = self.file.clone();
        let key = self.key.clone();
        let logical_size = self.logical_size;
        let total_frames = self.total_frames;
        Box::pin(async move {
            let stream = stream::unfold(range.start, move |cursor| {
                let file = file.clone();
                let key = key.clone();
                let end = range.end;
                async move {
                    if cursor >= end {
                        return None;
                    }
                    let next_end = cursor.saturating_add(STREAM_READ_BYTES).min(end);
                    let chunk = tokio::task::spawn_blocking(move || {
                        Self::decrypt_range_blocking(&file, &key, logical_size, total_frames, cursor..next_end)
                    })
                    .await
                    .map_err(|err| to_object_store_err(io::Error::other(format!("encrypted spill stream task panicked: {err}"))))
                    .and_then(|res| res.map_err(to_object_store_err));
                    Some((chunk, next_end))
                }
            })
            .boxed();
            Ok(stream)
        })
    }
}
