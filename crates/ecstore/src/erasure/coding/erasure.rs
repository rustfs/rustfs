// Copyright 2024 RustFS Team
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

//! Erasure coding implementation using rustfs-erasure-codec (GF(2^8)).
//! Supports legacy (reed-solomon-simd) for reading/healing old-version files.
//!

use crate::disk::background_memory::{BackgroundBuffer, Reservation};
use crate::disk::{BackgroundMemoryBudget, current_resource_unit};
use crate::erasure::codec::buffer_pool::{
    PooledEncodeBytesMut, checkout_encode_bytes_mut, freeze_pooled_encode_bytes_mut, return_encode_bytes_mut,
};
use crate::erasure::codec::shard_buf::ShardBytes;
use bytes::{Bytes, BytesMut};
use reed_solomon_simd;
use rustfs_erasure_codec::galois_8::ReedSolomon;
use rustfs_utils::HashAlgorithm;
use smallvec::SmallVec;
use std::{
    collections::HashMap,
    io,
    sync::{Arc, OnceLock, RwLock},
};
use tokio::io::AsyncRead;
use tracing::warn;
use uuid::Uuid;

pub(crate) struct EncodedBlock {
    data: Bytes,
    shard_size: usize,
}

enum EncodedBlockBuffer {
    Unpooled(BytesMut),
    Pooled(PooledEncodeBytesMut),
}

impl EncodedBlockBuffer {
    #[inline]
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Unpooled(buf) => buf.as_ref(),
            Self::Pooled(buf) => buf.as_slice(),
        }
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u8] {
        match self {
            Self::Unpooled(buf) => buf.as_mut(),
            Self::Pooled(buf) => buf.as_mut_slice(),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        self.as_slice().len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.as_slice().is_empty()
    }

    #[inline]
    fn truncate(&mut self, len: usize) {
        match self {
            Self::Unpooled(buf) => buf.truncate(len),
            Self::Pooled(buf) => buf.truncate(len),
        }
    }

    #[inline]
    fn resize(&mut self, new_len: usize, value: u8) {
        match self {
            Self::Unpooled(buf) => buf.resize(new_len, value),
            Self::Pooled(buf) => buf.resize(new_len, value),
        }
    }

    #[inline]
    fn freeze(self) -> Bytes {
        match self {
            Self::Unpooled(buf) => buf.freeze(),
            Self::Pooled(buf) => freeze_pooled_encode_bytes_mut(buf),
        }
    }
}

pub(crate) struct MutableEncodedBlock {
    data: EncodedBlockBuffer,
    shard_size: usize,
}

impl EncodedBlock {
    pub(crate) fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub(crate) fn queued_bytes(&self) -> usize {
        self.data.len()
    }

    pub(crate) fn shards(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        debug_assert!(self.shard_size > 0, "only non-empty encoded blocks reach shard writers");
        debug_assert_eq!(self.data.len() % self.shard_size, 0);
        self.data.chunks_exact(self.shard_size)
    }

    pub(crate) fn shards_bytes(&self) -> impl ExactSizeIterator<Item = Bytes> + '_ {
        debug_assert!(self.shard_size > 0, "only non-empty encoded blocks reach shard writers");
        debug_assert_eq!(self.data.len() % self.shard_size, 0);
        let count = self.data.len() / self.shard_size;
        (0..count).map(move |i| self.data.slice(i * self.shard_size..(i + 1) * self.shard_size))
    }

    fn into_shards(mut self, shard_count: usize) -> Vec<Bytes> {
        if self.shard_size == 0 {
            return vec![Bytes::new(); shard_count];
        }

        let mut shards = Vec::with_capacity(shard_count);
        for _ in 0..shard_count {
            shards.push(self.data.split_to(self.shard_size));
        }
        shards
    }
}

impl MutableEncodedBlock {
    fn freeze(self) -> EncodedBlock {
        EncodedBlock {
            data: self.data.freeze(),
            shard_size: self.shard_size,
        }
    }

    pub(crate) fn shards(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        debug_assert!(self.shard_size > 0, "only non-empty encoded blocks reach shard writers");
        debug_assert_eq!(self.data.len() % self.shard_size, 0);
        self.data.as_slice().chunks_exact(self.shard_size)
    }

    pub(crate) fn into_inline_shards(self) -> io::Result<Vec<Bytes>> {
        if self.data.is_empty() {
            return Ok(Vec::new());
        }

        debug_assert!(self.shard_size > 0, "non-empty encoded blocks have a shard size");
        debug_assert_eq!(self.data.len() % self.shard_size, 0);
        let shard_count = self.data.len() / self.shard_size;
        let hash_algorithm = HashAlgorithm::HighwayHash256S;
        let hash_size = hash_algorithm.size();
        let frame_size = self
            .shard_size
            .checked_add(hash_size)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "inline shard frame size overflows usize"))?;
        let framed_size = shard_count
            .checked_mul(frame_size)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "inline shard frames exceed usize"))?;
        let mut data = self.data;
        data.resize(framed_size, 0);

        // Expand from the last shard so each move only overwrites raw shards
        // whose payload has already reached its final, hash-prefixed location.
        let raw = data.as_mut_slice();
        for index in (0..shard_count).rev() {
            let source = index * self.shard_size;
            let frame = index * frame_size;
            raw.copy_within(source..source + self.shard_size, frame + hash_size);
            let (hash, payload) = raw[frame..frame + frame_size].split_at_mut(hash_size);
            hash.copy_from_slice(hash_algorithm.hash_encode(payload).as_ref());
        }

        let shared = data.freeze();
        let mut shards = Vec::with_capacity(shard_count);
        for index in 0..shard_count {
            shards.push(shared.slice(index * frame_size..(index + 1) * frame_size));
        }
        Ok(shards)
    }
}

const MODERN_MAX_TOTAL_SHARDS: usize = <rustfs_erasure_codec::galois_8::Field as rustfs_erasure_codec::Field>::ORDER;
const MODERN_REED_SOLOMON_CACHE_MAX_ENTRIES: usize = 64;
const LEGACY_REED_SOLOMON_CACHE_MAX_ENTRIES: usize = 16;
// Vec growth may retain twice the requested logical length. Keeping the logical
// workspace at half the budget bounds each cached workspace's shard allocation to 1 MiB.
const LEGACY_REED_SOLOMON_CACHE_MAX_LOGICAL_SHARD_BYTES_PER_WORKSPACE: usize = 512 * 1024;
/// Maximum exclusion subsets evaluated per stripe during background heal/verify
/// localization. Allows 1-bad and 2-bad localization on 12+4 stripes (16 + 120 = 136)
/// while refusing the 3rd-tier 560-subset combinatorial blowup on wide stripes.
pub(crate) const MAX_LOCALIZE_CANDIDATES_HEAL: usize = 160;
/// Tighter per-stripe exclusion budget on foreground GET reads so a multi-corrupt
/// wide stripe fails closed quickly instead of blocking async GET workers.
pub(crate) const MAX_LOCALIZE_CANDIDATES_FOREGROUND: usize = 64;
const MAX_LOCALIZE_PROBE_WINDOWS: usize = 4;

const MAX_FOREGROUND_PARITY_SCRATCH_BYTES: usize = 4 * 1024 * 1024;

thread_local! {
    /// Reusable scratch buffer for foreground RS parity checks when no background memory budget applies.
    /// Avoids allocating/zeroing and dropping a multi-hundred-KiB buffer on every healthy GET stripe.
    static FOREGROUND_PARITY_SCRATCH: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

struct LocalizationScratch {
    reconstruct_buf: BackgroundBuffer,
    parity_buf: BackgroundBuffer,
    use_thread_local_parity: bool,
}

impl LocalizationScratch {
    fn new(budget: Option<Arc<BackgroundMemoryBudget>>) -> Self {
        let use_thread_local_parity = budget.is_none();
        Self {
            reconstruct_buf: BackgroundBuffer::new(budget.clone()),
            parity_buf: BackgroundBuffer::new(budget),
            use_thread_local_parity,
        }
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TestVerificationInvocation {
    pub(crate) max_candidates: usize,
    pub(crate) candidates_evaluated: usize,
}

#[cfg(test)]
static TEST_VERIFICATION_RECORDERS: OnceLock<std::sync::Mutex<HashMap<usize, Vec<TestVerificationInvocation>>>> = OnceLock::new();
#[cfg(test)]
static TEST_VERIFICATION_RECORDER_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
pub(crate) struct TestVerificationRecorder {
    block_size: usize,
}

#[cfg(test)]
impl TestVerificationRecorder {
    pub(crate) fn for_block_size(block_size: usize) -> Self {
        let map = TEST_VERIFICATION_RECORDERS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
        let mut guard = map.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let prev = guard.insert(block_size, Vec::new());
        assert!(prev.is_none(), "duplicate TestVerificationRecorder for block_size={block_size}");
        TEST_VERIFICATION_RECORDER_COUNT.fetch_add(1, std::sync::atomic::Ordering::Release);
        Self { block_size }
    }

    pub(crate) fn snapshot(&self) -> Vec<TestVerificationInvocation> {
        let map = TEST_VERIFICATION_RECORDERS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
        let guard = map.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.get(&self.block_size).cloned().unwrap_or_default()
    }
}

#[cfg(test)]
impl Drop for TestVerificationRecorder {
    fn drop(&mut self) {
        let map = TEST_VERIFICATION_RECORDERS.get_or_init(|| std::sync::Mutex::new(HashMap::new()));
        let mut guard = map.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if guard.remove(&self.block_size).is_some() {
            TEST_VERIFICATION_RECORDER_COUNT.fetch_sub(1, std::sync::atomic::Ordering::Release);
        }
    }
}

#[cfg(test)]
fn record_test_verification_invocation(block_size: usize, max_candidates: usize, candidates_evaluated: usize) {
    if TEST_VERIFICATION_RECORDER_COUNT.load(std::sync::atomic::Ordering::Acquire) == 0 {
        return;
    }
    if let Some(map) = TEST_VERIFICATION_RECORDERS.get() {
        let mut guard = map.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entries) = guard.get_mut(&block_size) {
            entries.push(TestVerificationInvocation {
                max_candidates,
                candidates_evaluated,
            });
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct LocalizationStats {
    candidates_evaluated: usize,
    #[allow(dead_code)]
    full_stripe_checks: usize,
}

fn binomial_candidates(n: usize, k: usize) -> usize {
    match k {
        0 => 1,
        1 => n,
        2 => n.saturating_mul(n.saturating_sub(1)) / 2,
        3 => n.saturating_mul(n.saturating_sub(1)).saturating_mul(n.saturating_sub(2)) / 6,
        _ => usize::MAX,
    }
}

/// Maps a mismatch byte offset to its self-contained 64-byte RS chunk
/// `[offset..offset + len]`. Both modern GF(2^8) and legacy `reed-solomon-simd`
/// GF(2^16) Leopard encode every 64-byte chunk (and the trailing even-length
/// partial chunk) independently.
fn localization_probe_window(mismatch_offset: usize, shard_len: usize, uses_legacy: bool) -> (usize, usize) {
    if shard_len <= 64 {
        return (0, shard_len);
    }
    let clamped = mismatch_offset.min(shard_len.saturating_sub(1));
    let offset = (clamped / 64) * 64;
    let len = (shard_len - offset).min(64);
    if uses_legacy && !len.is_multiple_of(2) {
        (0, shard_len)
    } else {
        (offset, len)
    }
}

type ModernReedSolomonCache = RwLock<HashMap<(usize, usize), Arc<ReedSolomon>>>;
type LegacyReedSolomonCache = RwLock<HashMap<(usize, usize), Arc<LegacyReedSolomonEncoder>>>;

static MODERN_REED_SOLOMON_CACHE: OnceLock<ModernReedSolomonCache> = OnceLock::new();
static LEGACY_REED_SOLOMON_CACHE: OnceLock<LegacyReedSolomonCache> = OnceLock::new();

/// Errors returned when constructing an [`Erasure`] codec.
#[derive(Debug, thiserror::Error)]
pub enum ErasureConstructionError {
    /// Erasure coding requires at least one data shard.
    #[error("data_shards must be greater than zero")]
    ZeroDataShards,

    /// Erasure coding requires a non-zero logical block size.
    #[error("block_size must be greater than zero")]
    ZeroBlockSize,

    /// The total shard count cannot be represented by `usize`.
    #[error("data_shards ({data_shards}) + parity_shards ({parity_shards}) overflows usize")]
    ShardCountOverflow { data_shards: usize, parity_shards: usize },

    /// The modern GF(2^8) codec cannot represent this shard configuration.
    #[error("modern codec does not support {data_shards} data shards and {parity_shards} parity shards")]
    UnsupportedModernShardCount { data_shards: usize, parity_shards: usize },

    /// The legacy SIMD codec cannot represent this shard configuration.
    #[error("legacy codec does not support {data_shards} data shards and {parity_shards} parity shards")]
    UnsupportedLegacyShardCount { data_shards: usize, parity_shards: usize },

    /// The modern encoder rejected dimensions that passed the preflight checks.
    #[error("failed to construct modern Reed-Solomon encoder")]
    ModernEncoder {
        #[source]
        source: rustfs_erasure_codec::Error,
    },

    /// The legacy encoder wrapper failed to initialize.
    #[error("failed to construct legacy Reed-Solomon encoder")]
    LegacyEncoder {
        #[source]
        source: io::Error,
    },
}

#[derive(Debug, thiserror::Error)]
#[error("{source}")]
struct ErasureConstructionIoSource {
    #[source]
    source: ErasureConstructionError,
}

impl ErasureConstructionError {
    pub(crate) fn into_io_error(self) -> io::Error {
        // `io::Error::source` forwards to the wrapped error's source rather
        // than exposing the wrapped error itself. This adapter keeps the
        // construction error as an observable link in the source chain.
        io::Error::other(ErasureConstructionIoSource { source: self })
    }
}

/// Legacy calc_shard_size formula: (block_size.div_ceil(data_shards) + 1) & !1
/// Matches main branch and filemeta::ErasureInfo for old-version files.
pub fn calc_shard_size_legacy(block_size: usize, data_shards: usize) -> usize {
    (block_size.div_ceil(data_shards) + 1) & !1
}

/// Reed-Solomon encoder for legacy (main branch) format using reed-solomon-simd.
/// Used when decoding/encoding files with uses_legacy_checksum == true.
struct LegacyWorkspace<T> {
    codec: T,
    // The cached payload is freed before its reservation.
    memory: Option<Reservation>,
    payload_bound: usize,
}

impl<T> LegacyWorkspace<T> {
    fn prepare(
        cached: Option<Self>,
        payload_bound: usize,
        budget: Option<&Arc<BackgroundMemoryBudget>>,
        create: impl FnOnce() -> io::Result<T>,
        reset: impl FnOnce(&mut T) -> io::Result<()>,
    ) -> io::Result<Self> {
        if let Some(mut cached) = cached {
            let reusable = match (&cached.memory, budget) {
                (None, None) => true,
                (Some(memory), budget) => {
                    payload_bound <= cached.payload_bound && budget.is_none_or(|budget| memory.belongs_to(budget))
                }
                // Uncharged foreground caches can have larger retained Vec
                // capacities after reset; start a measured background workspace.
                (None, Some(_)) => false,
            };
            if reusable && reset(&mut cached.codec).is_ok() {
                return Ok(cached);
            }
            // A fresh allocation avoids hidden geometric Vec growth. No payload
            // references escape codec calls, so dropping this cache is safe.
            drop(cached);
        }
        let memory = budget.map(|budget| budget.reserve(payload_bound)).transpose()?;
        let codec = create()?;
        Ok(Self {
            codec,
            memory,
            payload_bound,
        })
    }
}

struct LegacyReedSolomonEncoder {
    data_shards: usize,
    parity_shards: usize,
    cache_workspaces: bool,
    encoder_cache: RwLock<Option<LegacyWorkspace<reed_solomon_simd::ReedSolomonEncoder>>>,
    decoder_cache: RwLock<Option<LegacyWorkspace<reed_solomon_simd::ReedSolomonDecoder>>>,
}

impl LegacyReedSolomonEncoder {
    fn new(data_shards: usize, parity_shards: usize) -> io::Result<Self> {
        Self::with_workspace_cache(data_shards, parity_shards, false)
    }

    fn with_workspace_cache(data_shards: usize, parity_shards: usize, cache_workspaces: bool) -> io::Result<Self> {
        Ok(Self {
            data_shards,
            parity_shards,
            cache_workspaces,
            encoder_cache: RwLock::new(None),
            decoder_cache: RwLock::new(None),
        })
    }

    fn logical_shard_bytes_upper_bound(&self, shard_len: usize) -> Option<usize> {
        let aligned_shard_len = shard_len.checked_add(63)?.checked_div(64)?.checked_mul(64)?;
        let high_rate_decoder_work_count = self
            .parity_shards
            .checked_next_power_of_two()?
            .checked_add(self.data_shards)?
            .checked_next_power_of_two()?;
        let low_rate_decoder_work_count = self
            .data_shards
            .checked_next_power_of_two()?
            .checked_add(self.parity_shards)?
            .checked_next_power_of_two()?;
        aligned_shard_len.checked_mul(high_rate_decoder_work_count.max(low_rate_decoder_work_count))
    }

    fn should_cache_workspace(&self, shard_len: usize) -> bool {
        self.cache_workspaces
            && self
                .logical_shard_bytes_upper_bound(shard_len)
                .is_some_and(|bytes| bytes <= LEGACY_REED_SOLOMON_CACHE_MAX_LOGICAL_SHARD_BYTES_PER_WORKSPACE)
    }

    fn encode(&self, mut shards: SmallVec<&mut [u8], 16>) -> io::Result<()> {
        if shards.is_empty() {
            return Ok(());
        }
        let shard_len = shards[0].len();
        let (data, parity) = shards
            .split_at_mut_checked(self.data_shards)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing data shards for SIMD encoding"))?;
        self.with_encoded_parity(data.iter().map(|shard| &**shard), shard_len, |result| {
            for (output, recovery) in parity.iter_mut().zip(result.recovery_iter()) {
                output.copy_from_slice(recovery);
            }
        })
    }

    fn with_encoded_parity<'a, T>(
        &self,
        data: impl IntoIterator<Item = &'a [u8]>,
        shard_len: usize,
        use_parity: impl FnOnce(&reed_solomon_simd::EncoderResult<'_>) -> T,
    ) -> io::Result<T> {
        let cached_encoder = self
            .encoder_cache
            .write()
            .map_err(|_| io::Error::other("Failed to acquire encoder cache lock"))?
            .take();
        let budget = current_resource_unit().and_then(|resources| resources.memory_budget());
        // reed-solomon-simd 3.1.0 Shards::resize allocates 64-byte units. A
        // fresh Vec has at least four units; the decoder work-count bound also
        // covers both encoder rate strategies.
        let payload_bound = self
            .logical_shard_bytes_upper_bound(shard_len)
            .ok_or(io::ErrorKind::OutOfMemory)?
            .max(256);
        let mut workspace = LegacyWorkspace::prepare(
            cached_encoder,
            payload_bound,
            budget.as_ref(),
            || {
                reed_solomon_simd::ReedSolomonEncoder::new(self.data_shards, self.parity_shards, shard_len)
                    .map_err(|e| io::Error::other(format!("Failed to create SIMD encoder: {e:?}")))
            },
            |encoder| {
                encoder
                    .reset(self.data_shards, self.parity_shards, shard_len)
                    .map_err(|e| io::Error::other(format!("Failed to reset SIMD encoder: {e:?}")))
            },
        )?;
        let encoder = &mut workspace.codec;
        for (i, shard) in data.into_iter().enumerate() {
            encoder
                .add_original_shard(shard)
                .map_err(|e| io::Error::other(format!("Failed to add shard {i}: {e:?}")))?;
        }
        let result = encoder
            .encode()
            .map_err(|e| io::Error::other(format!("SIMD encoding failed: {e:?}")))?;
        let output = use_parity(&result);
        drop(result);
        if self.should_cache_workspace(shard_len) {
            let mut cache = self
                .encoder_cache
                .write()
                .map_err(|_| io::Error::other("Failed to return encoder to cache"))?;
            if cache.is_none() {
                *cache = Some(workspace);
            }
        }
        Ok(output)
    }

    fn reconstruct_missing_data<S: ShardBytes>(&self, shards: &mut [Option<S>]) -> io::Result<()> {
        let shard_len = shards
            .iter()
            .find_map(|s| s.as_ref().map(|v| v.len()))
            .ok_or_else(|| io::Error::other("No valid shards found for reconstruction"))?;

        let cached_decoder = self
            .decoder_cache
            .write()
            .map_err(|_| io::Error::other("Failed to acquire decoder cache lock"))?
            .take();
        let budget = current_resource_unit().and_then(|resources| resources.memory_budget());
        let payload_bound = self
            .logical_shard_bytes_upper_bound(shard_len)
            .ok_or(io::ErrorKind::OutOfMemory)?
            .max(256);
        let mut workspace = LegacyWorkspace::prepare(
            cached_decoder,
            payload_bound,
            budget.as_ref(),
            || {
                reed_solomon_simd::ReedSolomonDecoder::new(self.data_shards, self.parity_shards, shard_len)
                    .map_err(|e| io::Error::other(format!("Failed to create SIMD decoder: {e:?}")))
            },
            |decoder| {
                decoder
                    .reset(self.data_shards, self.parity_shards, shard_len)
                    .map_err(|e| io::Error::other(format!("Failed to reset SIMD decoder: {e:?}")))
            },
        )?;
        let decoder = &mut workspace.codec;

        for (i, shard_opt) in shards.iter().enumerate() {
            if let Some(shard) = shard_opt {
                if i < self.data_shards {
                    decoder
                        .add_original_shard(i, shard)
                        .map_err(|e| io::Error::other(format!("Failed to add original shard for reconstruction: {e:?}")))?;
                } else {
                    let recovery_idx = i - self.data_shards;
                    decoder
                        .add_recovery_shard(recovery_idx, shard)
                        .map_err(|e| io::Error::other(format!("Failed to add recovery shard for reconstruction: {e:?}")))?;
                }
            }
        }

        let result = decoder
            .decode()
            .map_err(|e| io::Error::other(format!("SIMD decode error: {e:?}")))?;

        for (index, shard) in shards[..self.data_shards].iter_mut().enumerate() {
            if shard.is_none() {
                let restored = result
                    .restored_original(index)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing data shard after SIMD reconstruction"))?;
                *shard = Some(S::from(restored.to_vec()));
            }
        }

        drop(result);

        if self.should_cache_workspace(shard_len) {
            let mut cache = self
                .decoder_cache
                .write()
                .map_err(|_| io::Error::other("Failed to return decoder to cache"))?;
            if cache.is_none() {
                *cache = Some(workspace);
            }
        }

        Ok(())
    }

    /// Reconstructs inactive data shards for the slice window `[offset..offset + check_len]`
    /// into the reusable `reconstructed_buf` and returns the local byte offset of the
    /// first parity mismatch across active parity shards (or `None` when consistent).
    fn find_inconsistency_in_masked_slices(
        &self,
        shards: &[Option<&[u8]>],
        active_mask: &[bool],
        offset: usize,
        check_len: usize,
        reconstructed_buf: &mut BackgroundBuffer,
    ) -> io::Result<Option<usize>> {
        let cached_decoder = self
            .decoder_cache
            .write()
            .map_err(|_| io::Error::other("Failed to acquire decoder cache lock"))?
            .take();
        let budget = current_resource_unit().and_then(|resources| resources.memory_budget());
        let payload_bound = self
            .logical_shard_bytes_upper_bound(check_len)
            .ok_or(io::ErrorKind::OutOfMemory)?
            .max(256);
        let mut workspace = LegacyWorkspace::prepare(
            cached_decoder,
            payload_bound,
            budget.as_ref(),
            || {
                reed_solomon_simd::ReedSolomonDecoder::new(self.data_shards, self.parity_shards, check_len)
                    .map_err(|_| io::Error::other("Failed to create SIMD decoder"))
            },
            |decoder| {
                decoder
                    .reset(self.data_shards, self.parity_shards, check_len)
                    .map_err(|_| io::Error::other("Failed to reset SIMD decoder"))
            },
        )?;
        let decoder = &mut workspace.codec;

        for (i, (&active, slot)) in active_mask.iter().zip(shards.iter()).enumerate() {
            if !active {
                continue;
            }
            let slice = slot.ok_or_else(|| io::Error::other("missing active shard slice"))?;
            let window = &slice[offset..offset + check_len];
            if i < self.data_shards {
                decoder
                    .add_original_shard(i, window)
                    .map_err(|_| io::Error::other("Failed to add original shard for reconstruction"))?;
            } else {
                decoder
                    .add_recovery_shard(i - self.data_shards, window)
                    .map_err(|_| io::Error::other("Failed to add recovery shard for reconstruction"))?;
            }
        }

        let result = decoder.decode().map_err(|_| io::Error::other("SIMD decode error"))?;

        let missing_data_count = active_mask.iter().take(self.data_shards).filter(|&&active| !active).count();
        let needed_bytes = missing_data_count.checked_mul(check_len).ok_or(io::ErrorKind::OutOfMemory)?;
        reconstructed_buf.ensure_len(needed_bytes)?;
        let reconstructed_mut = reconstructed_buf.as_mut_slice();
        let mut missing_slot: SmallVec<Option<usize>, 16> = SmallVec::with_capacity(self.data_shards);
        let mut next_slot = 0usize;
        for (index, &active) in active_mask.iter().take(self.data_shards).enumerate() {
            if active {
                missing_slot.push(None);
            } else {
                let restored = result
                    .restored_original(index)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing data shard after SIMD reconstruction"))?;
                let start = next_slot * check_len;
                reconstructed_mut[start..start + check_len].copy_from_slice(restored);
                missing_slot.push(Some(next_slot));
                next_slot += 1;
            }
        }

        drop(result);

        if self.should_cache_workspace(check_len) {
            let mut cache = self
                .decoder_cache
                .write()
                .map_err(|_| io::Error::other("Failed to return decoder to cache"))?;
            if cache.is_none() {
                *cache = Some(workspace);
            }
        }

        let reconstructed_slice = reconstructed_buf.as_slice();
        let mut data_refs: SmallVec<&[u8], 16> = SmallVec::with_capacity(self.data_shards);
        for (index, slot_idx) in missing_slot.into_iter().enumerate() {
            if let Some(slot) = slot_idx {
                let start = slot * check_len;
                data_refs.push(&reconstructed_slice[start..start + check_len]);
            } else {
                let slice = shards[index].ok_or_else(|| io::Error::other("missing active data shard slice"))?;
                data_refs.push(&slice[offset..offset + check_len]);
            }
        }

        self.with_encoded_parity(data_refs.iter().copied(), check_len, |encoded| {
            for (p_offset, recovery) in encoded.recovery_iter().enumerate() {
                let idx = self.data_shards + p_offset;
                if active_mask[idx] {
                    let Some(actual) = shards[idx] else {
                        return Err(io::Error::other("missing active parity shard slice"));
                    };
                    let actual_window = &actual[offset..offset + check_len];
                    if actual_window != recovery {
                        let pos = actual_window.iter().zip(recovery).position(|(a, b)| a != b).unwrap_or(0);
                        return Ok(Some(pos));
                    }
                }
            }
            Ok(None)
        })?
    }

    #[cfg(test)]
    fn verify(&self, shards: &[&[u8]]) -> io::Result<bool> {
        let expected_shards = self.data_shards + self.parity_shards;
        if shards.len() != expected_shards {
            return Err(io::Error::other(format!(
                "invalid shard count: got {}, expected {}",
                shards.len(),
                expected_shards
            )));
        }
        if shards.iter().all(|shard| shard.is_empty()) {
            return Ok(true);
        }

        let expected_bytes = shards.iter().try_fold(0usize, |total, shard| {
            total
                .checked_add(shard.len())
                .ok_or_else(|| io::Error::from(io::ErrorKind::OutOfMemory))
        })?;
        let memory = current_resource_unit().and_then(|resources| resources.memory_budget());
        let _expected_memory = memory.as_ref().map(|memory| memory.reserve(expected_bytes)).transpose()?;
        let mut expected = shards.iter().map(|shard| Some(shard.to_vec())).collect::<Vec<_>>();
        self.encode_parity(&mut expected)?;

        for index in self.data_shards..expected_shards {
            let Some(expected_parity) = expected[index].as_ref() else {
                return Err(io::Error::other(format!("missing parity shard {index} after verification encode")));
            };
            if expected_parity.as_slice() != shards[index] {
                return Ok(false);
            }
        }

        Ok(true)
    }

    fn encode_parity<S: ShardBytes>(&self, shards: &mut [Option<S>]) -> io::Result<()> {
        encode_parity_shards(shards, self.data_shards, self.parity_shards, |shards| self.encode(shards))
    }

    fn verify_and_rebuild_parity<S: ShardBytes>(&self, shards: &mut [Option<S>]) -> io::Result<Option<usize>> {
        verify_rebuilt_parity(shards, self.data_shards, |data, parity, shard_len| {
            self.with_encoded_parity(data.iter().copied(), shard_len, |result| {
                let mismatch = parity
                    .iter()
                    .zip(result.recovery_iter())
                    .position(|(slot, rebuilt)| slot.as_ref().is_some_and(|source| source.as_slice() != rebuilt));
                if mismatch.is_none() {
                    for (slot, rebuilt) in parity.iter_mut().zip(result.recovery_iter()) {
                        if slot.is_none() {
                            *slot = Some(S::from(rebuilt.to_vec()));
                        }
                    }
                }
                mismatch
            })
        })
    }
}

/// Reed-Solomon encoder using rustfs-erasure-codec
pub struct ReedSolomonEncoder {
    data_shards: usize,
    parity_shards: usize,
    encoder: Option<Arc<ReedSolomon>>,
}

impl Clone for ReedSolomonEncoder {
    fn clone(&self) -> Self {
        Self {
            data_shards: self.data_shards,
            parity_shards: self.parity_shards,
            encoder: self.encoder.clone(),
        }
    }
}

impl ReedSolomonEncoder {
    fn try_new_typed(data_shards: usize, parity_shards: usize) -> Result<Self, rustfs_erasure_codec::Error> {
        let encoder = if parity_shards > 0 {
            Some(cached_modern_reed_solomon(data_shards, parity_shards)?)
        } else {
            None
        };

        Ok(ReedSolomonEncoder {
            data_shards,
            parity_shards,
            encoder,
        })
    }

    /// Create a new Reed-Solomon encoder with specified data and parity shards.
    pub fn new(data_shards: usize, parity_shards: usize) -> io::Result<Self> {
        Self::try_new_typed(data_shards, parity_shards)
            .map_err(|error| io::Error::other(format!("Failed to create Reed-Solomon encoder: {error:?}")))
    }

    /// Encode data shards with parity.
    pub fn encode(&self, mut shards: SmallVec<&mut [u8], 16>) -> io::Result<()> {
        if shards.is_empty() {
            return Ok(());
        }

        if let Some(ref rs) = self.encoder {
            rs.encode(shards.as_mut_slice())
                .map_err(|e| io::Error::other(format!("Reed-Solomon encode failed: {e:?}")))
        } else {
            Ok(())
        }
    }

    /// Reconstruct missing data shards.
    ///
    /// # Errors
    /// Returns an error for incorrect shard counts, insufficient source
    /// shards, or failed reconstruction.
    pub fn reconstruct_data<S: ShardBytes>(&self, shards: &mut [Option<S>]) -> io::Result<()> {
        let sources = data_reconstruction_sources(shards, self.data_shards, self.parity_shards)?;
        if self.parity_shards == 0 {
            return Ok(());
        }
        let rs = self
            .encoder
            .as_deref()
            .ok_or_else(|| io::Error::other("missing Reed-Solomon encoder"))?;
        if sources.is_some() && !recover_empty_payload_data_shards(shards, self.data_shards) {
            Self::reconstruct_missing_data(rs, shards)?;
        }
        Ok(())
    }

    fn reconstruct_missing_data<S: ShardBytes>(rs: &ReedSolomon, shards: &mut [Option<S>]) -> io::Result<()> {
        // The codec works on plain vectors: a move for vectors, a copy out
        // of arena blocks (reconstruction is the rare path).
        let mut owned: Vec<Option<Vec<u8>>> = shards.iter_mut().map(|slot| slot.take().map(S::into_vec)).collect();
        let result = rs
            .reconstruct_data(owned.as_mut_slice())
            .map_err(|e| io::Error::other(format!("Reed-Solomon reconstruct failed: {e:?}")));
        for (slot, shard) in shards.iter_mut().zip(owned) {
            *slot = shard.map(S::from);
        }
        result
    }

    /// Reconstruct missing data shards and regenerate parity shards.
    pub fn reconstruct<S: ShardBytes>(&self, shards: &mut [Option<S>]) -> io::Result<()> {
        self.reconstruct_data(shards)?;
        self.encode_parity(shards)
    }

    pub fn verify(&self, shards: &[&[u8]]) -> io::Result<bool> {
        if shards.iter().all(|shard| shard.is_empty()) {
            return Ok(true);
        }

        if let Some(ref rs) = self.encoder {
            let result = if let Some(memory) = current_resource_unit().and_then(|resources| resources.memory_budget())
                && let Some(shard_len) = shards.first().map(|shard| shard.len()).filter(|len| *len != 0)
            {
                let scratch_len = shard_len.checked_mul(self.parity_shards).ok_or(io::ErrorKind::OutOfMemory)?;
                let mut scratch = BackgroundBuffer::new(Some(memory));
                scratch.ensure_len(scratch_len)?;
                let mut buffers: SmallVec<&mut [u8], 16> = scratch.as_mut_slice().chunks_mut(shard_len).collect();
                rs.verify_with_buffer(shards, &mut buffers)
            } else {
                rs.verify(shards)
            };
            result.map_err(|e| io::Error::other(format!("Reed-Solomon verify failed: {e:?}")))
        } else {
            Ok(true)
        }
    }

    fn encode_parity<S: ShardBytes>(&self, shards: &mut [Option<S>]) -> io::Result<()> {
        encode_parity_shards(shards, self.data_shards, self.parity_shards, |shards| self.encode(shards))
    }

    fn verify_and_rebuild_parity<S: ShardBytes>(&self, rs: &ReedSolomon, shards: &mut [Option<S>]) -> io::Result<Option<usize>> {
        verify_rebuilt_parity(shards, self.data_shards, |data, parity, shard_len| {
            let missing_count = parity.iter().filter(|slot| slot.is_none()).count();
            let source_count = parity.len() - missing_count;
            let scratch_len = shard_len.checked_mul(source_count).ok_or(io::ErrorKind::OutOfMemory)?;
            let mut scratch = vec![0; scratch_len];
            let mut rebuilt: SmallVec<S, 16> = (0..missing_count).map(|_| S::from(vec![0; shard_len])).collect();

            let mut source_outputs = scratch.chunks_exact_mut(shard_len);
            let mut missing_outputs = rebuilt.iter_mut().map(ShardBytes::as_mut_slice);
            let mut outputs: SmallVec<&mut [u8], 16> = SmallVec::with_capacity(parity.len());
            for slot in parity.iter() {
                let output = if slot.is_some() {
                    source_outputs.next()
                } else {
                    missing_outputs.next()
                };
                outputs.push(output.ok_or_else(|| io::Error::other("missing parity verification output"))?);
            }
            rs.encode_sep(data, &mut outputs)
                .map_err(|error| io::Error::other(format!("Reed-Solomon encode failed: {error:?}")))?;
            drop(outputs);

            let mismatch = parity
                .iter()
                .enumerate()
                .filter_map(|(index, slot)| slot.as_ref().map(|source| (index, source)))
                .zip(scratch.chunks_exact(shard_len))
                .find_map(|((index, source), expected)| (source.as_slice() != expected).then_some(index));
            if mismatch.is_none() {
                for (slot, shard) in parity.iter_mut().filter(|slot| slot.is_none()).zip(rebuilt) {
                    *slot = Some(shard);
                }
            }
            Ok(mismatch)
        })
    }
}

fn cached_modern_reed_solomon(data_shards: usize, parity_shards: usize) -> Result<Arc<ReedSolomon>, rustfs_erasure_codec::Error> {
    let key = (data_shards, parity_shards);
    let cache = MODERN_REED_SOLOMON_CACHE.get_or_init(|| RwLock::new(HashMap::new()));

    if let Some(encoder) = cache
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key)
        .cloned()
    {
        return Ok(encoder);
    }

    let encoder = Arc::new(ReedSolomon::new(data_shards, parity_shards)?);
    let mut cache = cache.write().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(existing) = cache.get(&key) {
        return Ok(Arc::clone(existing));
    }
    if cache.len() < MODERN_REED_SOLOMON_CACHE_MAX_ENTRIES {
        cache.insert(key, Arc::clone(&encoder));
    }
    Ok(encoder)
}

fn cached_legacy_reed_solomon(data_shards: usize, parity_shards: usize) -> io::Result<Arc<LegacyReedSolomonEncoder>> {
    let cache = LEGACY_REED_SOLOMON_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    cached_legacy_reed_solomon_in(cache, data_shards, parity_shards)
}

fn cached_legacy_reed_solomon_in(
    cache: &LegacyReedSolomonCache,
    data_shards: usize,
    parity_shards: usize,
) -> io::Result<Arc<LegacyReedSolomonEncoder>> {
    let key = (data_shards, parity_shards);
    if let Some(encoder) = cache
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(&key)
        .cloned()
    {
        return Ok(encoder);
    }

    let mut cache = cache.write().unwrap_or_else(|poisoned| poisoned.into_inner());
    if let Some(existing) = cache.get(&key) {
        return Ok(Arc::clone(existing));
    }
    if cache.len() < LEGACY_REED_SOLOMON_CACHE_MAX_ENTRIES {
        let encoder = Arc::new(LegacyReedSolomonEncoder::with_workspace_cache(data_shards, parity_shards, true)?);
        cache.insert(key, Arc::clone(&encoder));
        return Ok(encoder);
    }
    drop(cache);
    Ok(Arc::new(LegacyReedSolomonEncoder::new(data_shards, parity_shards)?))
}

fn encode_parity_shards<S: ShardBytes, F>(
    shards: &mut [Option<S>],
    data_shards: usize,
    parity_shards: usize,
    encode: F,
) -> io::Result<()>
where
    F: FnOnce(SmallVec<&mut [u8], 16>) -> io::Result<()>,
{
    let expected_shards = data_shards + parity_shards;
    if shards.len() != expected_shards {
        return Err(io::Error::other(format!(
            "invalid shard count: got {}, expected {}",
            shards.len(),
            expected_shards
        )));
    }

    let shard_len = shards
        .iter()
        .find_map(|s| s.as_ref().map(ShardBytes::len))
        .ok_or_else(|| io::Error::other("No valid shards found for parity encoding"))?;

    for shard in shards.iter_mut().skip(data_shards) {
        if shard.is_none() {
            *shard = Some(S::from(vec![0; shard_len]));
        }
    }

    if shard_len == 0 {
        for (index, shard) in shards.iter().enumerate() {
            let shard = shard
                .as_ref()
                .ok_or_else(|| io::Error::other(format!("missing shard {index} after data reconstruction")))?;
            if !shard.is_empty() {
                return Err(io::Error::other(format!(
                    "inconsistent shard length at index {index}: got {}, expected {}",
                    shard.len(),
                    shard_len
                )));
            }
        }
        return Ok(());
    }

    let mut shard_refs: SmallVec<&mut [u8], 16> = SmallVec::new();
    for (index, shard) in shards.iter_mut().enumerate() {
        let shard = shard
            .as_mut()
            .ok_or_else(|| io::Error::other(format!("missing shard {index} after data reconstruction")))?;
        if shard.len() != shard_len {
            return Err(io::Error::other(format!(
                "inconsistent shard length at index {index}: got {}, expected {}",
                shard.len(),
                shard_len
            )));
        }
        shard_refs.push(shard.as_mut_slice());
    }

    encode(shard_refs)
}

// Keep surviving parity read-only. Backends can compare against their own
// encoding workspace or generate into scratch without copying the sources.
fn verify_rebuilt_parity<S: ShardBytes>(
    shards: &mut [Option<S>],
    data_shards: usize,
    rebuild: impl FnOnce(&[&[u8]], &mut [Option<S>], usize) -> io::Result<Option<usize>>,
) -> io::Result<Option<usize>> {
    let (data, parity) = shards.split_at_mut(data_shards);
    let shard_len = data
        .first()
        .and_then(Option::as_ref)
        .map(ShardBytes::len)
        .ok_or_else(|| io::Error::other("missing data shard after reconstruction"))?;
    let mut inputs: SmallVec<&[u8], 16> = SmallVec::with_capacity(data.len());
    for slot in data {
        let shard = slot
            .as_ref()
            .ok_or_else(|| io::Error::other("missing data shard after reconstruction"))?;
        if shard.len() != shard_len {
            return Err(io::Error::other("inconsistent shard length after reconstruction"));
        }
        inputs.push(shard.as_slice());
    }
    if parity.iter().flatten().any(|shard| shard.len() != shard_len) {
        return Err(io::Error::other("inconsistent shard length after reconstruction"));
    }
    if shard_len == 0 {
        for slot in parity {
            slot.get_or_insert_with(|| S::from(Vec::new()));
        }
        return Ok(None);
    }
    rebuild(&inputs, parity, shard_len)
}

/// Returns the available source count when any data shard needs reconstruction.
/// Complete data returns `None` without scanning the parity slots.
pub(crate) fn data_reconstruction_sources<S>(
    shards: &[Option<S>],
    data_shards: usize,
    parity_shards: usize,
) -> io::Result<Option<usize>> {
    let expected = data_shards.checked_add(parity_shards).ok_or(io::ErrorKind::InvalidData)?;
    if shards.len() != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid shard count: got {}, expected {expected}", shards.len()),
        ));
    }
    if shards[..data_shards].iter().all(Option::is_some) {
        return Ok(None);
    }
    if parity_shards == 0 {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "missing data shard with zero parity"));
    }
    let available = shards.iter().flatten().count();
    if available < data_shards {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "insufficient source shards to reconstruct data",
        ));
    }
    Ok(Some(available))
}

/// Older part records store a bare 128-bit ETag without an algorithm tag.
/// A bucket can change its ETag policy later, and Content-MD5 overrides it
/// per upload. Check the stored value against the bytes, never today's policy.
#[derive(Clone, Default)]
pub(crate) struct LegacyPartDigest {
    pub(crate) md5: rustfs_utils::hash::FastMd5,
    xxh3: xxhash_rust::xxh3::Xxh3Default,
}

impl LegacyPartDigest {
    pub(crate) fn update(&mut self, bytes: &[u8]) {
        self.md5.update(bytes);
        self.xxh3.update(bytes);
    }

    pub(crate) fn matches(&self, expected: [u8; 16]) -> bool {
        self.md5.finalize_bytes() == expected || self.xxh3.digest128().to_be_bytes() == expected
    }
}

/// Lockstep reconstruction without an independent proof needs a verification shard.
pub(super) fn require_reconstruction_surplus(available: usize, data_shards: usize) -> io::Result<()> {
    if available <= data_shards {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "insufficient source shards to verify reconstructed data",
        ));
    }
    Ok(())
}

/// Recovers an empty stripe after its source quorum has been established.
pub(crate) fn recover_empty_payload_data_shards<S: ShardBytes>(shards: &mut [Option<S>], data_shards: usize) -> bool {
    let mut present = shards.iter().flatten();
    let Some(first) = present.next() else {
        return false;
    };
    if !first.is_empty() || present.any(|shard| !shard.is_empty()) {
        return false;
    }

    for shard in shards.iter_mut().take(data_shards) {
        if shard.is_none() {
            *shard = Some(S::from(Vec::new()));
        }
    }
    true
}

#[derive(Clone, Copy)]
enum DecodeMode {
    Data,
    All,
    Verified,
    VerifiedLockstep,
}

fn validate_decoder_geometry(expected: (usize, usize), actual: (usize, usize)) -> io::Result<()> {
    if expected != actual {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "erasure decoder geometry mismatch"));
    }
    Ok(())
}

/// Erasure coding utility for data reliability using Reed-Solomon codes.
///
/// This struct provides encoding and decoding of data into data and parity shards.
/// It supports splitting data into multiple shards, generating parity for fault tolerance,
/// and reconstructing lost shards.
///
/// # Fields
/// - `data_shards`: Number of data shards.
/// - `parity_shards`: Number of parity shards.
/// - `encoder`: Optional ReedSolomon encoder instance.
/// - `block_size`: Block size for each shard.
/// - `_id`: Unique identifier for the erasure instance.
///
/// # Example
/// ```ignore
/// use rustfs_ecstore::api::erasure::Erasure;
/// let erasure = Erasure::new(4, 2, 8);
/// let data = b"hello world";
/// let shards = erasure.encode_data(data).expect("operation should succeed");
/// // Simulate loss and recovery...
/// ```
pub struct Erasure {
    pub data_shards: usize,
    pub parity_shards: usize,
    encoder: Option<ReedSolomonEncoder>,
    legacy_encoder: Option<Arc<LegacyReedSolomonEncoder>>,
    pub block_size: usize,
    uses_legacy: bool,
    _id: Uuid,
}

impl Default for Erasure {
    fn default() -> Self {
        Self {
            data_shards: 0,
            parity_shards: 0,
            encoder: None,
            legacy_encoder: None,
            block_size: 0,
            uses_legacy: false,
            _id: Uuid::nil(),
        }
    }
}

impl Clone for Erasure {
    fn clone(&self) -> Self {
        Self {
            data_shards: self.data_shards,
            parity_shards: self.parity_shards,
            encoder: self.encoder.clone(),
            legacy_encoder: self.legacy_encoder.clone(),
            block_size: self.block_size,
            uses_legacy: self.uses_legacy,
            _id: self._id, // Shared by clones; this field is unused in hot paths.
        }
    }
}

pub fn calc_shard_size(block_size: usize, data_shards: usize) -> usize {
    block_size.div_ceil(data_shards)
}

impl Erasure {
    pub(crate) fn uses_legacy_codec(&self) -> bool {
        self.uses_legacy
    }

    /// Create a new Erasure instance
    ///
    /// # Arguments
    /// * `data_shards` - Number of data shards.
    /// * `parity_shards` - Number of parity shards.
    /// * `block_size` - Block size for each shard.
    ///
    /// # Panics
    /// Panics when the dimensions are invalid or unsupported. RustFS production
    /// paths use [`Self::try_new`] instead.
    pub fn new(data_shards: usize, parity_shards: usize, block_size: usize) -> Self {
        match Self::try_new(data_shards, parity_shards, block_size) {
            Ok(erasure) => erasure,
            Err(error) => panic!("invalid erasure codec configuration: {error}"),
        }
    }

    /// Create a new Erasure instance with legacy format support.
    ///
    /// When `uses_legacy` is true, uses main-branch shard_size formula and reed-solomon-simd
    /// for decode/reconstruct (for reading and healing old-version files).
    ///
    /// # Panics
    /// Panics when the dimensions are invalid or unsupported. RustFS production
    /// paths use [`Self::try_new_with_options`] instead.
    pub fn new_with_options(data_shards: usize, parity_shards: usize, block_size: usize, uses_legacy: bool) -> Self {
        match Self::try_new_with_options(data_shards, parity_shards, block_size, uses_legacy) {
            Ok(erasure) => erasure,
            Err(error) => panic!("invalid erasure codec configuration: {error}"),
        }
    }

    /// Tries to create a modern Erasure codec.
    ///
    /// # Errors
    /// Returns [`ErasureConstructionError`] when dimensions are zero,
    /// overflow the shard count, exceed the modern codec's supported range, or
    /// the underlying encoder rejects the configuration.
    pub fn try_new(data_shards: usize, parity_shards: usize, block_size: usize) -> Result<Self, ErasureConstructionError> {
        Self::try_new_with_options(data_shards, parity_shards, block_size, false)
    }

    /// Tries to create an Erasure codec using the selected format backend.
    ///
    /// # Errors
    /// Returns [`ErasureConstructionError`] when dimensions are zero,
    /// overflow the shard count, are unsupported by the selected codec, or the
    /// selected encoder fails to initialize.
    pub fn try_new_with_options(
        data_shards: usize,
        parity_shards: usize,
        block_size: usize,
        uses_legacy: bool,
    ) -> Result<Self, ErasureConstructionError> {
        if data_shards == 0 {
            return Err(ErasureConstructionError::ZeroDataShards);
        }
        if block_size == 0 {
            return Err(ErasureConstructionError::ZeroBlockSize);
        }

        let total_shards = data_shards
            .checked_add(parity_shards)
            .ok_or(ErasureConstructionError::ShardCountOverflow {
                data_shards,
                parity_shards,
            })?;

        if parity_shards > 0 {
            if uses_legacy
                && (total_shards > reed_solomon_simd::engine::GF_ORDER
                    || !reed_solomon_simd::ReedSolomonEncoder::supports(data_shards, parity_shards))
            {
                return Err(ErasureConstructionError::UnsupportedLegacyShardCount {
                    data_shards,
                    parity_shards,
                });
            }
            if !uses_legacy && total_shards > MODERN_MAX_TOTAL_SHARDS {
                return Err(ErasureConstructionError::UnsupportedModernShardCount {
                    data_shards,
                    parity_shards,
                });
            }
        }

        let encoder = if !uses_legacy && parity_shards > 0 {
            Some(
                ReedSolomonEncoder::try_new_typed(data_shards, parity_shards)
                    .map_err(|source| ErasureConstructionError::ModernEncoder { source })?,
            )
        } else {
            None
        };

        let legacy_encoder = if uses_legacy && parity_shards > 0 {
            Some(
                cached_legacy_reed_solomon(data_shards, parity_shards)
                    .map_err(|source| ErasureConstructionError::LegacyEncoder { source })?,
            )
        } else {
            None
        };

        Ok(Erasure {
            data_shards,
            parity_shards,
            block_size,
            encoder,
            legacy_encoder,
            uses_legacy,
            _id: Uuid::nil(), // Unused in hot paths; avoid CSPRNG syscall
        })
    }

    /// Encode data into data and parity shards.
    ///
    /// # Arguments
    /// * `data` - The input data to encode.
    ///
    /// # Returns
    /// A vector of encoded shards as `Bytes`.
    #[tracing::instrument(level = "debug", skip_all, fields(data_len=data.len()))]
    #[hotpath::measure(impl_type = "Erasure")]
    pub fn encode_data(&self, data: &[u8]) -> io::Result<Vec<Bytes>> {
        self.encode_data_block_inner(data)
            .map(|block| block.into_shards(self.total_shard_count()))
    }

    #[tracing::instrument(level = "debug", skip_all, fields(data_len=data.len()))]
    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn encode_data_block(&self, data: &[u8]) -> io::Result<EncodedBlock> {
        self.encode_data_block_inner(data)
    }

    fn encode_data_block_inner(&self, data: &[u8]) -> io::Result<EncodedBlock> {
        let mut data_buffer = checkout_encode_bytes_mut(self.encoded_capacity_for_data_len(data.len()));
        data_buffer.extend_from_slice(data);
        self.encode_pooled_bytes_mut_block(data_buffer, data.len())
    }

    /// Encode owned data, avoiding a copy when the caller already has a heap buffer.
    /// Falls back to copying into a new buffer if zero-copy conversion fails.
    #[hotpath::measure(impl_type = "Erasure")]
    pub fn encode_data_owned(&self, data: Vec<u8>) -> io::Result<Vec<Bytes>> {
        self.encode_data_owned_block_inner(data)
            .map(|block| block.into_shards(self.total_shard_count()))
    }

    #[cfg(test)]
    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn encode_data_owned_block(&self, data: Vec<u8>) -> io::Result<EncodedBlock> {
        self.encode_data_owned_block_inner(data)
    }

    fn encode_data_owned_block_inner(&self, data: Vec<u8>) -> io::Result<EncodedBlock> {
        let data_len = data.len();
        // Try zero-copy: Vec<u8> -> Bytes -> BytesMut (succeeds when refcount == 1)
        match Bytes::from(data).try_into_mut() {
            Ok(data_buffer) => self.encode_buffer(data_buffer, data_len),
            Err(b) => {
                // Rare path: refcount != 1, fall back to copy into a pooled slab
                let mut data_buffer = checkout_encode_bytes_mut(self.encoded_capacity_for_data_len(data_len));
                data_buffer.extend_from_slice(&b);
                self.encode_pooled_bytes_mut_block(data_buffer, data_len)
            }
        }
    }

    /// Encode data from an owned `BytesMut` buffer, avoiding the initial copy
    /// from a borrowed slice into a fresh `BytesMut`.
    ///
    /// Capacity contract: when the caller pre-reserves
    /// `shard_size() * total_shard_count()` bytes (the EC-expanded size of a full
    /// block), the `resize(need_total_size)` below stays within capacity for every
    /// `data_len <= block_size` — both shard-size formulas are monotone in
    /// `data_len` — so this function never reallocates the buffer.
    #[hotpath::measure(impl_type = "Erasure")]
    pub fn encode_data_bytes_mut(&self, data_buffer: BytesMut, data_len: usize) -> io::Result<Vec<Bytes>> {
        self.encode_buffer(data_buffer, data_len)
            .map(|block| block.into_shards(self.total_shard_count()))
    }

    #[cfg(test)]
    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn encode_data_bytes_mut_block(&self, data_buffer: BytesMut, data_len: usize) -> io::Result<EncodedBlock> {
        self.encode_buffer(data_buffer, data_len)
    }

    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn encode_pooled_bytes_mut_block(
        &self,
        data_buffer: PooledEncodeBytesMut,
        data_len: usize,
    ) -> io::Result<EncodedBlock> {
        self.encode_pooled_buffer_mut(data_buffer, data_len)
            .map(MutableEncodedBlock::freeze)
    }

    fn encode_buffer(&self, data_buffer: BytesMut, data_len: usize) -> io::Result<EncodedBlock> {
        self.encode_buffer_mut(data_buffer, data_len).map(MutableEncodedBlock::freeze)
    }

    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn encode_buffer_mut(&self, data_buffer: BytesMut, data_len: usize) -> io::Result<MutableEncodedBlock> {
        self.encode_block_storage(EncodedBlockBuffer::Unpooled(data_buffer), data_len)
    }

    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn encode_pooled_buffer_mut(
        &self,
        data_buffer: PooledEncodeBytesMut,
        data_len: usize,
    ) -> io::Result<MutableEncodedBlock> {
        self.encode_block_storage(EncodedBlockBuffer::Pooled(data_buffer), data_len)
    }

    fn encode_block_storage(&self, mut data_buffer: EncodedBlockBuffer, data_len: usize) -> io::Result<MutableEncodedBlock> {
        let shard_size_fn = if self.uses_legacy {
            calc_shard_size_legacy
        } else {
            calc_shard_size
        };
        let per_shard_size = shard_size_fn(data_len, self.data_shards);
        if per_shard_size == 0 {
            let empty_data = match data_buffer {
                EncodedBlockBuffer::Unpooled(_) => EncodedBlockBuffer::Unpooled(BytesMut::new()),
                EncodedBlockBuffer::Pooled(buf) => {
                    return_encode_bytes_mut(buf);
                    EncodedBlockBuffer::Pooled(PooledEncodeBytesMut::empty())
                }
            };
            return Ok(MutableEncodedBlock {
                data: empty_data,
                shard_size: 0,
            });
        }
        let need_total_size = per_shard_size * self.total_shard_count();

        if data_buffer.len() > data_len {
            data_buffer.truncate(data_len);
        }
        data_buffer.resize(need_total_size, 0u8);

        {
            let data_slices: SmallVec<&mut [u8], 16> = data_buffer.as_mut_slice().chunks_exact_mut(per_shard_size).collect();

            if self.parity_shards > 0 {
                if self.uses_legacy {
                    if let Some(encoder) = self.legacy_encoder.as_ref() {
                        encoder.encode(data_slices)?;
                    } else {
                        warn!("parity_shards > 0, uses_legacy but legacy_encoder is None");
                    }
                } else if let Some(encoder) = self.encoder.as_ref() {
                    encoder.encode(data_slices)?;
                } else {
                    warn!("parity_shards > 0, but encoder is None");
                }
            }
        }

        Ok(MutableEncodedBlock {
            data: data_buffer,
            shard_size: per_shard_size,
        })
    }

    /// Decode and reconstruct missing data shards in-place.
    ///
    /// # Arguments
    /// * `shards` - Mutable slice of optional shard data. Missing shards should be `None`.
    ///
    /// # Errors
    /// Returns an error for an incorrect shard count, insufficient source
    /// shards, or failed reconstruction.
    #[hotpath::measure(impl_type = "Erasure")]
    pub fn decode_data<S: ShardBytes>(&self, shards: &mut [Option<S>]) -> io::Result<()> {
        self.decode_shards(shards, DecodeMode::Data).map(drop)
    }

    /// Decode and reconstruct missing data shards, then regenerate parity shards.
    ///
    /// # Errors
    /// Returns an error for an incorrect shard count, failed reconstruction,
    /// or failed parity generation.
    #[hotpath::measure(impl_type = "Erasure")]
    pub fn decode_data_and_parity<S: ShardBytes>(&self, shards: &mut [Option<S>]) -> io::Result<()> {
        self.decode_shards(shards, DecodeMode::All).map(drop)
    }

    /// Returns whether any data shard had to be reconstructed.
    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn decode_data_with_reconstruction_verification<S: ShardBytes>(
        &self,
        shards: &mut [Option<S>],
    ) -> io::Result<bool> {
        self.decode_shards(shards, DecodeMode::Verified)
    }

    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn decode_data_with_reconstruction_verification_for_lockstep<S: ShardBytes>(
        &self,
        shards: &mut [Option<S>],
    ) -> io::Result<bool> {
        self.decode_shards(shards, DecodeMode::VerifiedLockstep)
    }

    #[hotpath::measure(impl_type = "Erasure")]
    pub(crate) fn decode_data_with_reconstruction_verification_for_lockstep_with_proof<S: ShardBytes>(
        &self,
        shards: &mut [Option<S>],
        has_integrity_proof: bool,
    ) -> io::Result<bool> {
        let mode = if has_integrity_proof {
            DecodeMode::Verified
        } else {
            DecodeMode::VerifiedLockstep
        };
        self.decode_shards(shards, mode)
    }

    fn decode_shards<S: ShardBytes>(&self, shards: &mut [Option<S>], mode: DecodeMode) -> io::Result<bool> {
        let sources = data_reconstruction_sources(shards, self.data_shards, self.parity_shards)?;
        if self.parity_shards == 0 {
            return Ok(false);
        }

        if matches!(mode, DecodeMode::VerifiedLockstep)
            && let Some(available) = sources
        {
            require_reconstruction_surplus(available, self.data_shards)?;
        }
        let verify_parity = matches!(mode, DecodeMode::Verified | DecodeMode::VerifiedLockstep)
            && sources.is_some_and(|available| available > self.data_shards);
        let missing = sources.is_some();
        let needs_decode = |shards: &mut [Option<S>]| missing && !recover_empty_payload_data_shards(shards, self.data_shards);
        let geometry = (self.data_shards, self.parity_shards);
        let mismatch = if self.uses_legacy {
            let encoder = self
                .legacy_encoder
                .as_ref()
                .ok_or_else(|| io::Error::other("missing legacy erasure encoder"))?;
            validate_decoder_geometry(geometry, (encoder.data_shards, encoder.parity_shards))?;
            if needs_decode(shards) {
                encoder.reconstruct_missing_data(shards)?;
            }
            if verify_parity {
                encoder.verify_and_rebuild_parity(shards)?
            } else {
                if matches!(mode, DecodeMode::All) {
                    encoder.encode_parity(shards)?;
                }
                None
            }
        } else {
            let encoder = self
                .encoder
                .as_ref()
                .ok_or_else(|| io::Error::other("missing erasure encoder"))?;
            validate_decoder_geometry(geometry, (encoder.data_shards, encoder.parity_shards))?;
            let rs = encoder
                .encoder
                .as_deref()
                .ok_or_else(|| io::Error::other("missing Reed-Solomon encoder"))?;
            if needs_decode(shards) {
                ReedSolomonEncoder::reconstruct_missing_data(rs, shards)?;
            }
            if verify_parity {
                encoder.verify_and_rebuild_parity(rs, shards)?
            } else {
                if matches!(mode, DecodeMode::All) {
                    encoder.encode_parity(shards)?;
                }
                None
            }
        };

        if let Some(index) = mismatch {
            let index = self.data_shards + index;
            warn!(
                shard_index = index,
                data_shards = self.data_shards,
                parity_shards = self.parity_shards,
                "erasure decode rejected inconsistent read source shards"
            );
            return Err(io::Error::new(io::ErrorKind::InvalidData, "inconsistent read source shards"));
        }

        Ok(missing)
    }

    #[cfg(test)]
    pub(crate) fn verify_data_and_parity<S: ShardBytes>(&self, shards: &[Option<S>]) -> io::Result<bool> {
        let expected_shards = self.total_shard_count();
        if shards.len() != expected_shards {
            return Err(io::Error::other(format!(
                "invalid shard count: got {}, expected {}",
                shards.len(),
                expected_shards
            )));
        }
        if self.parity_shards == 0 {
            return Ok(true);
        }

        let mut shard_refs: SmallVec<&[u8], 16> = SmallVec::with_capacity(expected_shards);
        let mut shard_len = None;
        for (index, shard) in shards.iter().enumerate() {
            let shard = shard
                .as_ref()
                .map(ShardBytes::as_slice)
                .ok_or_else(|| io::Error::other(format!("missing shard {index} for data/parity verification")))?;
            if let Some(expected_len) = shard_len {
                if shard.len() != expected_len {
                    return Err(io::Error::other(format!(
                        "inconsistent shard length at index {index}: got {}, expected {}",
                        shard.len(),
                        expected_len
                    )));
                }
            } else {
                shard_len = Some(shard.len());
            }
            shard_refs.push(shard);
        }

        if self.uses_legacy {
            if let Some(encoder) = self.legacy_encoder.as_ref() {
                encoder.verify(&shard_refs)
            } else {
                Err(io::Error::other("parity_shards > 0, uses_legacy but legacy_encoder is None"))
            }
        } else if let Some(encoder) = self.encoder.as_ref() {
            encoder.verify(&shard_refs)
        } else {
            Err(io::Error::other("parity_shards > 0, but encoder is None"))
        }
    }

    /// Verify Reed-Solomon parity across all present shards and, when a parity
    /// mismatch is detected, uniquely localize up to
    /// `min(parity_shards, present - (data_shards + 1), 3)` corrupt/swapped
    /// shards whose complement (`>= data_shards + 1` shards) is mutually
    /// RS-consistent within the default (heal) candidate budget. Reconstructs
    /// all missing and localized shards in-place and returns the localized
    /// corrupt shard indices.
    ///
    /// Fails closed with `ErrorKind::InvalidData` when parity fails and either
    /// zero, multiple, or over-budget subsets would be required.
    pub fn verify_and_localize_corrupt_shards(&self, shards: &mut [Option<Bytes>], shard_len: usize) -> io::Result<Vec<usize>> {
        self.verify_and_localize_corrupt_shard_buffers_with_budget(shards, shard_len, MAX_LOCALIZE_CANDIDATES_HEAL)
    }

    pub(crate) fn verify_and_localize_corrupt_shard_buffers<S: ShardBytes>(
        &self,
        shards: &mut [Option<S>],
        shard_len: usize,
    ) -> io::Result<Vec<usize>> {
        self.verify_and_localize_corrupt_shard_buffers_with_budget(shards, shard_len, MAX_LOCALIZE_CANDIDATES_HEAL)
    }

    pub(crate) fn verify_and_localize_corrupt_shard_buffers_with_budget<S: AsRef<[u8]> + From<Vec<u8>>>(
        &self,
        shards: &mut [Option<S>],
        shard_len: usize,
        max_candidates: usize,
    ) -> io::Result<Vec<usize>> {
        let found = {
            let slice_refs: SmallVec<Option<&[u8]>, 16> = shards.iter().map(|slot| slot.as_ref().map(AsRef::as_ref)).collect();
            let mut stats = LocalizationStats::default();
            let result = self.find_corrupt_shards_and_reconstruct_with_budget(&slice_refs, shard_len, max_candidates, &mut stats);
            #[cfg(test)]
            record_test_verification_invocation(self.block_size, max_candidates, stats.candidates_evaluated);
            result?
        };
        let Some((bad_indices, rebuilt)) = found else {
            return Ok(Vec::new());
        };
        for &idx in &bad_indices {
            shards[idx] = None;
        }
        for (slot, shard) in shards.iter_mut().zip(rebuilt) {
            if slot.is_none() {
                *slot = Some(S::from(shard));
            }
        }
        Ok(bad_indices)
    }

    #[allow(clippy::type_complexity)]
    fn find_corrupt_shards_and_reconstruct_with_budget(
        &self,
        shards: &[Option<&[u8]>],
        shard_len: usize,
        max_candidates: usize,
        stats: &mut LocalizationStats,
    ) -> io::Result<Option<(Vec<usize>, Vec<Vec<u8>>)>> {
        let expected_shards = self
            .data_shards
            .checked_add(self.parity_shards)
            .ok_or(io::ErrorKind::InvalidData)?;
        if shards.len() != expected_shards {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid shard count: got {}, expected {expected_shards}", shards.len()),
            ));
        }

        let mut present: SmallVec<usize, 16> = SmallVec::with_capacity(expected_shards);
        let mut active_mask: SmallVec<bool, 16> = SmallVec::with_capacity(expected_shards);
        for (index, slot) in shards.iter().enumerate() {
            if let Some(slice) = slot {
                if slice.len() != shard_len {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("inconsistent shard length at index {index}: got {}, expected {shard_len}", slice.len()),
                    ));
                }
                present.push(index);
                active_mask.push(true);
            } else {
                active_mask.push(false);
            }
        }

        if self.parity_shards == 0 || shard_len == 0 || present.len() <= self.data_shards {
            return Ok(None);
        }

        let budget = current_resource_unit().and_then(|resources| resources.memory_budget());
        let mut scratch = LocalizationScratch::new(budget.clone());
        stats.full_stripe_checks += 1;
        let Some(initial_mismatch) = self.find_first_slice_inconsistency(shards, &active_mask, 0, shard_len, &mut scratch)?
        else {
            return Ok(None);
        };

        let max_t = self
            .parity_shards
            .min(present.len().saturating_sub(self.data_shards + 1))
            .min(3);
        if max_t == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "inconsistent read source shards"));
        }

        let mut probe_windows: SmallVec<(usize, usize), MAX_LOCALIZE_PROBE_WINDOWS> = SmallVec::new();
        let initial_window = localization_probe_window(initial_mismatch, shard_len, self.uses_legacy);
        if initial_window.1 < shard_len {
            probe_windows.push(initial_window);
        }

        for t in 1..=max_t {
            // Uniqueness requires checking an entire tier; stop before entering
            // any tier whose size would exceed the caller's candidate budget.
            let tier_candidates = binomial_candidates(present.len(), t);
            if stats.candidates_evaluated.saturating_add(tier_candidates) > max_candidates {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "inconsistent read source shards"));
            }

            let mut matched: Option<SmallVec<usize, 4>> = None;
            let mut ambiguous = false;

            {
                let mut test_candidate = |mask: &mut [bool], candidate: &[usize]| -> io::Result<bool> {
                    stats.candidates_evaluated += 1;
                    for &idx in candidate {
                        mask[idx] = false;
                    }
                    let mut consistent = true;
                    for &(w_off, w_len) in &probe_windows {
                        if self
                            .find_first_slice_inconsistency(shards, mask, w_off, w_len, &mut scratch)?
                            .is_some()
                        {
                            consistent = false;
                            break;
                        }
                    }
                    if consistent {
                        stats.full_stripe_checks += 1;
                        if let Some(full_mismatch) =
                            self.find_first_slice_inconsistency(shards, mask, 0, shard_len, &mut scratch)?
                        {
                            consistent = false;
                            let new_window = localization_probe_window(full_mismatch, shard_len, self.uses_legacy);
                            if new_window.1 < shard_len
                                && probe_windows.len() < MAX_LOCALIZE_PROBE_WINDOWS
                                && !probe_windows.contains(&new_window)
                            {
                                probe_windows.push(new_window);
                            }
                        }
                    }
                    for &idx in candidate {
                        mask[idx] = true;
                    }
                    if consistent {
                        if matched.is_some() {
                            return Ok(true);
                        }
                        matched = Some(SmallVec::from(candidate));
                    }
                    Ok(false)
                };

                match t {
                    1 => {
                        for &b0 in &present {
                            if test_candidate(&mut active_mask, &[b0])? {
                                ambiguous = true;
                                break;
                            }
                        }
                    }
                    2 => {
                        'outer2: for (i0, &b0) in present.iter().enumerate() {
                            for &b1 in &present[(i0 + 1)..] {
                                if test_candidate(&mut active_mask, &[b0, b1])? {
                                    ambiguous = true;
                                    break 'outer2;
                                }
                            }
                        }
                    }
                    3 => {
                        'outer3: for (i0, &b0) in present.iter().enumerate() {
                            for (offset1, &b1) in present[(i0 + 1)..].iter().enumerate() {
                                for &b2 in &present[(i0 + 1 + offset1 + 1)..] {
                                    if test_candidate(&mut active_mask, &[b0, b1, b2])? {
                                        ambiguous = true;
                                        break 'outer3;
                                    }
                                }
                            }
                        }
                    }
                    _ => unreachable!(),
                }
            }

            if ambiguous {
                return Err(io::Error::new(io::ErrorKind::InvalidData, "inconsistent read source shards"));
            }

            if let Some(bad) = matched {
                drop(scratch);
                let rebuilt_bytes = expected_shards.checked_mul(shard_len).ok_or(io::ErrorKind::OutOfMemory)?;
                let _rebuilt_memory = budget.as_ref().map(|budget| budget.reserve(rebuilt_bytes)).transpose()?;
                let mut rebuilt: Vec<Option<Vec<u8>>> = (0..expected_shards)
                    .map(|idx| {
                        if active_mask[idx] && !bad.contains(&idx) {
                            shards[idx].map(<[u8]>::to_vec)
                        } else {
                            None
                        }
                    })
                    .collect();
                self.decode_data_and_parity(&mut rebuilt)?;
                let mut full_shards = Vec::with_capacity(expected_shards);
                for slot in rebuilt {
                    let shard = slot.ok_or_else(|| {
                        io::Error::new(io::ErrorKind::InvalidData, "missing shard after outlier reconstruction")
                    })?;
                    full_shards.push(shard);
                }
                return Ok(Some((bad.into_vec(), full_shards)));
            }
        }

        Err(io::Error::new(io::ErrorKind::InvalidData, "inconsistent read source shards"))
    }

    fn find_first_slice_inconsistency(
        &self,
        shards: &[Option<&[u8]>],
        active_mask: &[bool],
        offset: usize,
        check_len: usize,
        scratch: &mut LocalizationScratch,
    ) -> io::Result<Option<usize>> {
        let total = self.total_shard_count();
        let k = self.data_shards;
        let m = self.parity_shards;
        if m == 0 || check_len == 0 {
            return Ok(None);
        }
        let active_count = active_mask.iter().filter(|&&active| active).count();
        if active_count <= k {
            return Ok(Some(0));
        }

        let geometry = (k, m);
        if active_mask.iter().take(k).all(|&active| active) {
            let mut data_refs: SmallVec<&[u8], 16> = SmallVec::with_capacity(k);
            for slot in shards.iter().take(k) {
                let slice = slot.ok_or_else(|| io::Error::other("missing active data shard slice"))?;
                data_refs.push(&slice[offset..offset + check_len]);
            }
            return if self.uses_legacy {
                let encoder = self
                    .legacy_encoder
                    .as_ref()
                    .ok_or_else(|| io::Error::other("missing legacy erasure encoder"))?;
                validate_decoder_geometry(geometry, (encoder.data_shards, encoder.parity_shards))?;
                encoder.with_encoded_parity(data_refs.iter().copied(), check_len, |result| {
                    for (p_offset, recovery) in result.recovery_iter().enumerate() {
                        let idx = k + p_offset;
                        if active_mask[idx] {
                            let Some(actual) = shards[idx] else {
                                return Err(io::Error::other("missing active parity shard slice"));
                            };
                            let actual_window = &actual[offset..offset + check_len];
                            if actual_window != recovery {
                                let pos = actual_window.iter().zip(recovery).position(|(a, b)| a != b).unwrap_or(0);
                                return Ok(Some(pos));
                            }
                        }
                    }
                    Ok(None)
                })?
            } else {
                let encoder = self
                    .encoder
                    .as_ref()
                    .ok_or_else(|| io::Error::other("missing erasure encoder"))?;
                validate_decoder_geometry(geometry, (encoder.data_shards, encoder.parity_shards))?;
                let rs = encoder
                    .encoder
                    .as_deref()
                    .ok_or_else(|| io::Error::other("missing Reed-Solomon encoder"))?;
                // A healthy lockstep read normally opens one parity shard. Use
                // its actual matrix row, including when a later row was chosen
                // for locality. Generating the other rows only wastes scratch.
                let single_row = if m > 1 && active_count == k + 1 && data_refs.len() == k {
                    active_mask.iter().rposition(|&active| active).and_then(|idx| {
                        rs.encoding_format()
                            .matrix_row(idx)
                            .filter(|row| row.len() == k)
                            .map(|row| (idx, row))
                    })
                } else {
                    None
                };
                let rows = if single_row.is_some() { 1 } else { m };
                let scratch_len = check_len.checked_mul(rows).ok_or(io::ErrorKind::OutOfMemory)?;
                let verify_with_buf = |buf: &mut [u8]| -> io::Result<Option<usize>> {
                    let buf = &mut buf[..scratch_len];
                    let first_row = if let Some((idx, coefficients)) = single_row {
                        for (i, (&coefficient, data)) in coefficients.iter().zip(&data_refs).enumerate() {
                            if i == 0 {
                                rustfs_erasure_codec::galois_8::mul_slice(coefficient, data, buf);
                            } else {
                                rustfs_erasure_codec::galois_8::mul_slice_xor(coefficient, data, buf);
                            }
                        }
                        idx
                    } else {
                        let mut outputs: SmallVec<&mut [u8], 16> = buf.chunks_exact_mut(check_len).collect();
                        rs.encode_sep(&data_refs, &mut outputs)
                            .map_err(|_| io::Error::other("Reed-Solomon encode failed"))?;
                        k
                    };
                    for (idx, expected_parity) in (first_row..).zip(buf.chunks_exact(check_len)) {
                        if active_mask[idx] {
                            let actual = shards[idx].ok_or_else(|| io::Error::other("missing active parity shard slice"))?;
                            let actual_window = &actual[offset..offset + check_len];
                            if actual_window != expected_parity {
                                let pos = actual_window
                                    .iter()
                                    .zip(expected_parity)
                                    .position(|(a, b)| a != b)
                                    .unwrap_or(0);
                                return Ok(Some(pos));
                            }
                        }
                    }
                    Ok(None)
                };
                if scratch.use_thread_local_parity && scratch_len <= MAX_FOREGROUND_PARITY_SCRATCH_BYTES {
                    FOREGROUND_PARITY_SCRATCH.with(|cell| {
                        let mut buf = cell.borrow_mut();
                        if buf.len() < scratch_len {
                            buf.resize(scratch_len, 0);
                        }
                        verify_with_buf(&mut buf[..scratch_len])
                    })
                } else {
                    scratch.parity_buf.ensure_len(scratch_len)?;
                    verify_with_buf(scratch.parity_buf.as_mut_slice())
                }
            };
        }

        if self.uses_legacy {
            let encoder = self
                .legacy_encoder
                .as_ref()
                .ok_or_else(|| io::Error::other("missing legacy erasure encoder"))?;
            validate_decoder_geometry(geometry, (encoder.data_shards, encoder.parity_shards))?;
            encoder.find_inconsistency_in_masked_slices(shards, active_mask, offset, check_len, &mut scratch.reconstruct_buf)
        } else {
            let encoder = self
                .encoder
                .as_ref()
                .ok_or_else(|| io::Error::other("missing erasure encoder"))?;
            validate_decoder_geometry(geometry, (encoder.data_shards, encoder.parity_shards))?;
            let rs = encoder
                .encoder
                .as_deref()
                .ok_or_else(|| io::Error::other("missing Reed-Solomon encoder"))?;
            let total_buf_len = total.checked_mul(check_len).ok_or(io::ErrorKind::OutOfMemory)?;
            scratch.reconstruct_buf.ensure_len(total_buf_len)?;
            for (idx, dst) in scratch.reconstruct_buf.as_mut_slice()[..total_buf_len]
                .chunks_exact_mut(check_len)
                .enumerate()
            {
                if active_mask[idx] {
                    let slice = shards[idx].ok_or_else(|| io::Error::other("missing active shard slice"))?;
                    dst.copy_from_slice(&slice[offset..offset + check_len]);
                }
            }
            let mut slots: SmallVec<(&mut [u8], bool), 16> = scratch.reconstruct_buf.as_mut_slice()[..total_buf_len]
                .chunks_exact_mut(check_len)
                .zip(active_mask.iter().copied())
                .collect();
            rs.reconstruct_data(&mut slots)
                .map_err(|_| io::Error::other("Reed-Solomon reconstruct failed"))?;
            drop(slots);

            let data_refs: SmallVec<&[u8], 16> = scratch.reconstruct_buf.as_slice()[..(k * check_len)]
                .chunks_exact(check_len)
                .collect();
            let parity_len = check_len.checked_mul(m).ok_or(io::ErrorKind::OutOfMemory)?;
            scratch.parity_buf.ensure_len(parity_len)?;
            let mut outputs: SmallVec<&mut [u8], 16> = scratch.parity_buf.as_mut_slice()[..parity_len]
                .chunks_exact_mut(check_len)
                .collect();
            rs.encode_sep(&data_refs, &mut outputs)
                .map_err(|_| io::Error::other("Reed-Solomon encode failed"))?;
            drop(outputs);

            for (p_offset, expected_parity) in scratch.parity_buf.as_slice()[..parity_len]
                .chunks_exact(check_len)
                .enumerate()
            {
                let idx = k + p_offset;
                if active_mask[idx] {
                    let actual = shards[idx].ok_or_else(|| io::Error::other("missing active parity shard slice"))?;
                    let actual_window = &actual[offset..offset + check_len];
                    if actual_window != expected_parity {
                        let pos = actual_window
                            .iter()
                            .zip(expected_parity)
                            .position(|(a, b)| a != b)
                            .unwrap_or(0);
                        return Ok(Some(pos));
                    }
                }
            }
            Ok(None)
        }
    }

    /// Get the total number of shards (data + parity).
    pub fn total_shard_count(&self) -> usize {
        self.data_shards + self.parity_shards
    }

    fn shard_layout(&self) -> ShardLayout {
        ShardLayout {
            data_shards: self.data_shards,
            block_size: self.block_size,
            uses_legacy: self.uses_legacy,
        }
    }

    pub(crate) fn encoded_capacity_for_data_len(&self, data_len: usize) -> usize {
        self.shard_layout()
            .shard_size_for(data_len)
            .saturating_mul(self.total_shard_count())
    }

    /// Whether the erasure dimensions are safe for the shard/offset arithmetic.
    ///
    /// `block_size` and `data_shards` come straight from on-disk metadata; a
    /// corrupted or crafted `xl.meta` can carry zero values that would panic the
    /// `block_size`/`data_shards` divisions in [`Self::shard_size`],
    /// [`Self::shard_file_size`] and [`Self::shard_file_offset`]. Read paths must
    /// reject such metadata before performing those divisions.
    pub fn has_valid_dimensions(&self) -> bool {
        self.block_size > 0 && self.data_shards > 0
    }
    // /// Calculate the shard size and total size for a given data size.
    // // Returns (shard_size, total_size) for the given data size
    // fn need_size(&self, data_size: usize) -> (usize, usize) {
    //     let shard_size = self.shard_size(data_size);
    //     (shard_size, shard_size * (self.total_shard_count()))
    // }

    /// Calculate the size of each shard.
    pub fn shard_size(&self) -> usize {
        self.shard_layout().shard_size()
    }

    /// Calculate the logical shard file size before bitrot framing.
    pub fn shard_file_size(&self, total_length: i64) -> i64 {
        self.shard_layout().shard_file_size(total_length)
    }

    /// Return the exclusive logical shard offset for the requested object bytes.
    /// Only stripes touched by the range are included, clipped to the final partial stripe.
    /// An empty range ends at the start of its stripe.
    pub fn shard_file_offset(&self, start_offset: usize, length: usize, total_length: usize) -> usize {
        self.shard_layout().shard_file_offset(start_offset, length, total_length)
    }
}

// Keep the arithmetic independent of encoder state. Both codecs share the same range clipping.
struct ShardLayout {
    data_shards: usize,
    block_size: usize,
    uses_legacy: bool,
}

impl ShardLayout {
    fn shard_size(&self) -> usize {
        self.shard_size_for(self.block_size)
    }

    fn shard_size_for(&self, block_size: usize) -> usize {
        if self.uses_legacy {
            calc_shard_size_legacy(block_size, self.data_shards)
        } else {
            calc_shard_size(block_size, self.data_shards)
        }
    }

    fn shard_file_size(&self, total_length: i64) -> i64 {
        if total_length <= 0 {
            return total_length;
        }
        let total_length = usize::try_from(total_length).unwrap_or(usize::MAX);
        i64::try_from(self.shard_file_size_bytes(total_length)).unwrap_or(i64::MAX)
    }

    fn shard_file_size_bytes(&self, total_length: usize) -> usize {
        let num_shards = total_length / self.block_size;
        let last_block_size = total_length % self.block_size;
        let last_shard_size = self.shard_size_for(last_block_size);
        num_shards.saturating_mul(self.shard_size()).saturating_add(last_shard_size)
    }

    fn shard_file_offset(&self, start_offset: usize, length: usize, total_length: usize) -> usize {
        let end = start_offset.saturating_add(length).min(total_length);
        let end_stripe = if length == 0 {
            end / self.block_size
        } else {
            end.div_ceil(self.block_size)
        };
        if end_stripe <= total_length / self.block_size {
            end_stripe.saturating_mul(self.shard_size())
        } else {
            self.shard_file_size_bytes(total_length)
        }
    }
}

impl Erasure {
    /// Encode all data from a reader in blocks, calling an async callback for each encoded block.
    /// This method is async and returns the total bytes read after all blocks are processed.
    ///
    /// # Arguments
    /// * `reader` - An async reader implementing AsyncRead + Send + Sync + Unpin
    /// * `mut on_block` - Async callback that receives encoded blocks and returns a Result
    /// * `F` - Callback type: FnMut(Result<Vec<Bytes>, std::io::Error>) -> Future<Output=Result<(), E>> + Send
    /// * `Fut` - Future type returned by the callback
    /// * `E` - Error type returned by the callback
    /// * `R` - Reader type implementing AsyncRead + Send + Sync + Unpin
    ///
    /// # Returns
    /// Result<usize, E> containing total bytes read, or error from callback
    ///
    /// # Errors
    /// Returns error if reading from reader fails or if callback returns error
    #[allow(
        dead_code,
        reason = "callback encode path exercised only by this file's tests (backlog#1823)"
    )]
    pub(crate) async fn encode_stream_callback_async<F, Fut, E, R>(
        self: std::sync::Arc<Self>,
        reader: &mut R,
        mut on_block: F,
    ) -> Result<usize, E>
    where
        R: AsyncRead + Send + Sync + Unpin,
        F: FnMut(io::Result<Vec<Bytes>>) -> Fut + Send,
        Fut: Future<Output = Result<(), E>> + Send,
    {
        if self.block_size == 0 {
            on_block(Err(io::Error::new(io::ErrorKind::InvalidInput, "erasure block_size must be non-zero"))).await?;
            return Ok(0);
        }

        let block_size = self.block_size;
        let mut total = 0;
        let mut buf = vec![0u8; block_size];
        loop {
            match rustfs_utils::read_full_or_eof(&mut *reader, &mut buf).await {
                Ok(Some(n)) => {
                    debug_assert!(n > 0, "non-zero block_size prevents zero-length reads");
                    warn!("encode_stream_callback_async read n={}", n);
                    total += n;
                    let erasure = self.clone();
                    let encode_buf = std::mem::take(&mut buf);
                    let (res, returned_buf) = match tokio::task::spawn_blocking(move || {
                        let res = erasure.encode_data(&encode_buf[..n]);
                        (res, encode_buf)
                    })
                    .await
                    {
                        Ok(result) => result,
                        Err(err) => {
                            on_block(Err(io::Error::other(format!("EC encode task failed: {err}")))).await?;
                            break;
                        }
                    };
                    buf = returned_buf;
                    on_block(res).await?
                }
                Ok(None) => {
                    warn!("encode_stream_callback_async read unexpected ok");
                    break;
                }
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    warn!("encode_stream_callback_async read unexpected eof");
                    break;
                }
                Err(e) => {
                    warn!("encode_stream_callback_async read error={:?}", e);
                    on_block(Err(e)).await?;
                    break;
                }
            }
        }
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn background_legacy_workspaces_keep_their_memory_in_cache() {
        use crate::disk::{test_resource_units, with_optional_resource_unit};
        use std::time::Duration;

        let codec = LegacyReedSolomonEncoder::with_workspace_cache(2, 1, true).expect("isolated cached codec");
        let memory = BackgroundMemoryBudget::new();
        memory.set_sampled_limit(512, Duration::from_secs(30));
        let mut shards = [vec![7; 8], vec![9; 8], vec![0; 8]];
        let (resources, _) = test_resource_units(1);
        with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
            codec
                .encode(shards.iter_mut().map(Vec::as_mut_slice).collect())
                .expect("accounted encoder");
        })
        .await;
        assert_eq!(memory.snapshot().used, 256, "fresh SIMD work storage uses at most four 64-byte units");
        memory.set_sampled_limit(0, Duration::ZERO);
        let (resources, _) = test_resource_units(1);
        with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
            codec
                .encode(shards.iter_mut().map(Vec::as_mut_slice).collect())
                .expect("cached payload survives shrink");
        })
        .await;
        assert_eq!(memory.snapshot().used, 256);

        memory.set_sampled_limit(512, Duration::from_secs(30));
        let mut decoded = vec![None, Some(shards[1].clone()), Some(shards[2].clone())];
        let (resources, _) = test_resource_units(1);
        with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
            codec.reconstruct_missing_data(&mut decoded).expect("accounted decoder");
        })
        .await;
        assert_eq!(decoded[0].as_deref(), Some(shards[0].as_slice()));
        assert_eq!(memory.snapshot().used, 512, "both cached codec payloads remain charged");
        drop(codec);
        assert_eq!(memory.snapshot().used, 0);
    }

    #[tokio::test]
    async fn background_legacy_cache_cannot_reuse_a_different_memory_owner() {
        use crate::disk::{test_resource_units, with_optional_resource_unit};
        use std::time::Duration;

        let codec = LegacyReedSolomonEncoder::with_workspace_cache(2, 1, true).expect("isolated cached codec");
        let first = BackgroundMemoryBudget::new();
        first.set_sampled_limit(256, Duration::from_secs(30));
        let mut shards = [vec![7; 8], vec![9; 8], vec![0; 8]];
        let (resources, _) = test_resource_units(1);
        with_optional_resource_unit(Some(resources.with_memory_budget(first.clone())), async {
            codec
                .encode(shards.iter_mut().map(Vec::as_mut_slice).collect())
                .expect("first owner");
        })
        .await;
        let second = BackgroundMemoryBudget::new();
        let (resources, _) = test_resource_units(1);
        let error = with_optional_resource_unit(Some(resources.with_memory_budget(second.clone())), async {
            codec.encode(shards.iter_mut().map(Vec::as_mut_slice).collect())
        })
        .await
        .expect_err("a foreign cache must not bypass a closed owner");
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(first.snapshot().used, 0);
        assert_eq!(second.snapshot().used, 0);
    }

    #[tokio::test]
    async fn background_modern_verification_charges_scratch_and_preserves_invalid_input_errors() {
        use crate::disk::{test_resource_units, with_optional_resource_unit};
        use std::time::Duration;

        let codec = ReedSolomonEncoder::new(2, 1).expect("modern codec");
        let mut shards = [vec![7; 8], vec![9; 8], vec![0; 8]];
        codec
            .encode(shards.iter_mut().map(Vec::as_mut_slice).collect())
            .expect("valid parity");
        let refs: Vec<_> = shards.iter().map(Vec::as_slice).collect();
        let memory = BackgroundMemoryBudget::new();
        let (resources, _) = test_resource_units(1);
        let error =
            with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async { codec.verify(&refs) })
                .await
                .expect_err("closed owner rejects verification scratch");
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        memory.set_sampled_limit(8, Duration::from_secs(30));
        let (resources, _) = test_resource_units(1);
        with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
            assert!(codec.verify(&refs).expect("exact parity scratch fits"));
            assert!(
                codec.verify(&[&[], &[9; 8], &[0; 8]]).is_err(),
                "empty first shard remains an error instead of a panic"
            );
        })
        .await;
        assert_eq!(memory.snapshot().used, 0);
    }

    #[test]
    fn one_active_parity_checks_the_selected_row_with_one_shard_of_scratch() {
        use std::time::Duration;

        // Exercise every position, including a parity shard that is not the
        // first row and a nonzero localization window into the stripe.
        let offset = 3;
        let len = 251usize;
        for (k, m) in [(2, 2), (4, 4), (8, 4), (8, 8), (12, 4)] {
            let erasure = Erasure::new(k, m, k * 257);
            let data: Vec<u8> = (0..k * 257).map(|i| (i * 13 + i / 97) as u8).collect();
            let encoded = erasure.encode_data(&data).expect("encode full stripe");
            let memory = BackgroundMemoryBudget::new();
            memory.set_sampled_limit(len as u64, Duration::from_secs(30));
            for parity in k..k + m {
                let mut scratch = LocalizationScratch::new(Some(memory.clone()));
                let mut shards: Vec<Option<&[u8]>> = encoded.iter().map(|shard| Some(shard.as_ref())).collect();
                let active: Vec<bool> = (0..k + m).map(|idx| idx < k || idx == parity).collect();
                let mismatch = erasure
                    .find_first_slice_inconsistency(&shards, &active, offset, len, &mut scratch)
                    .expect("one active parity must fit a single scratch row");
                assert_eq!(mismatch, None, "healthy {k}+{m}, row {parity}");
                assert_eq!(memory.snapshot().used, len as u64);
                let mut damaged = encoded[parity].to_vec();
                damaged[offset + len - 1] ^= 1;
                shards[parity] = Some(&damaged);
                let mismatch = erasure
                    .find_first_slice_inconsistency(&shards, &active, offset, len, &mut scratch)
                    .expect("check the same row for a mismatch");
                assert_eq!(mismatch, Some(len - 1), "damaged {k}+{m}, row {parity}");
            }
            assert_eq!(memory.snapshot().used, 0);
        }
    }

    #[tokio::test]
    async fn background_localization_charges_scratch_and_releases_budget_on_error_and_success() {
        use crate::disk::{test_resource_units, with_optional_resource_unit};
        use std::time::Duration;

        // 2+1 healthy stripe: parity scratch requires parity_shards * shard_len = 8 bytes.
        let erasure_2_1 = Erasure::new(2, 1, 16);
        let encoded_2_1 = erasure_2_1.encode_data(&[37u8; 16]).expect("encode 2+1 stripe");
        let memory = BackgroundMemoryBudget::new();
        memory.set_sampled_limit(7, Duration::from_secs(30));
        let (resources, _) = test_resource_units(1);
        let err = with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
            let mut shards: Vec<Option<Bytes>> = encoded_2_1.iter().cloned().map(Some).collect();
            erasure_2_1.verify_and_localize_corrupt_shards(&mut shards, 8)
        })
        .await
        .expect_err("parity scratch below 8 bytes must fail with WouldBlock");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(memory.snapshot().used, 0);

        memory.set_sampled_limit(8, Duration::from_secs(30));
        let (resources, _) = test_resource_units(1);
        let bad = with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
            let mut shards: Vec<Option<Bytes>> = encoded_2_1.iter().cloned().map(Some).collect();
            erasure_2_1.verify_and_localize_corrupt_shards(&mut shards, 8)
        })
        .await
        .expect("exact 8-byte parity scratch fits");
        assert!(bad.is_empty());
        assert_eq!(memory.snapshot().used, 0);

        // 2+2 stripe with 1 corrupt data shard: parity_buf (16) + reconstruct_buf (32) = 48 bytes.
        let erasure_2_2 = Erasure::new(2, 2, 16);
        let encoded_2_2 = erasure_2_2.encode_data(&[53u8; 16]).expect("encode 2+2 stripe");
        let mut corrupt_shard0 = encoded_2_2[0].to_vec();
        corrupt_shard0[0] ^= 0x80;

        memory.set_sampled_limit(47, Duration::from_secs(30));
        let (resources, _) = test_resource_units(1);
        let err = with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
            let mut shards: Vec<Option<Bytes>> = encoded_2_2.iter().cloned().map(Some).collect();
            shards[0] = Some(Bytes::from(corrupt_shard0.clone()));
            erasure_2_2.verify_and_localize_corrupt_shards(&mut shards, 8)
        })
        .await
        .expect_err("reconstruct scratch denial must surface WouldBlock");
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(memory.snapshot().used, 0);

        memory.set_sampled_limit(48, Duration::from_secs(30));
        let (resources, _) = test_resource_units(1);
        let (bad, repaired_shard0) = with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
            let mut shards: Vec<Option<Bytes>> = encoded_2_2.iter().cloned().map(Some).collect();
            shards[0] = Some(Bytes::from(corrupt_shard0));
            let bad = erasure_2_2.verify_and_localize_corrupt_shards(&mut shards, 8)?;
            Ok::<_, io::Error>((bad, shards[0].clone()))
        })
        .await
        .expect("exact 48-byte localization scratch fits");
        assert_eq!(bad, vec![0]);
        assert_eq!(repaired_shard0.as_ref(), Some(&encoded_2_2[0]));
        assert_eq!(memory.snapshot().used, 0);
    }
    use proptest::collection::{btree_set, vec};
    use proptest::prelude::*;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::ReadBuf;

    #[test]
    fn encode_preserves_codec_bytes_across_descriptor_boundary() {
        let data = (0..1025)
            .map(|index| u8::try_from((index * 29 + 17) % 251).expect("bounded byte"))
            .collect::<Vec<_>>();
        for uses_legacy in [false, true] {
            for (data_shards, parity_shards) in [(4, 2), (8, 8), (9, 8)] {
                let erasure = Erasure::new_with_options(data_shards, parity_shards, 2048, uses_legacy);
                let shards = erasure.encode_data(&data).expect("encode boundary layout");
                let joined = shards
                    .iter()
                    .take(data_shards)
                    .flat_map(|shard| shard.iter().copied())
                    .collect::<Vec<_>>();
                assert_eq!(&joined[..data.len()], &data);
                assert!(joined[data.len()..].iter().all(|byte| *byte == 0));
                if uses_legacy {
                    let mut reference = reed_solomon_simd::ReedSolomonEncoder::new(data_shards, parity_shards, shards[0].len())
                        .expect("independent legacy encoder");
                    for shard in shards.iter().take(data_shards) {
                        reference.add_original_shard(shard).expect("add original shard");
                    }
                    let result = reference.encode().expect("independent legacy parity");
                    for (index, parity) in result.recovery_iter().enumerate() {
                        assert_eq!(shards[data_shards + index].as_ref(), parity, "legacy parity {index}");
                    }
                } else {
                    let reference = ReedSolomon::new(data_shards, parity_shards).expect("independent modern codec");
                    let refs = shards.iter().map(Bytes::as_ref).collect::<Vec<_>>();
                    assert!(reference.verify(&refs).expect("verify independently generated parity"));
                }
                let mut optional = optional_shards(&shards);
                assert!(
                    erasure
                        .verify_data_and_parity(&optional)
                        .expect("verify complete boundary layout")
                );
                optional[data_shards].as_mut().expect("parity present")[0] ^= 1;
                assert!(
                    !erasure
                        .verify_data_and_parity(&optional)
                        .expect("detect corrupt boundary parity")
                );
            }
        }
    }

    fn erasure_with_invalid_dimensions(data_shards: usize, parity_shards: usize, block_size: usize) -> Erasure {
        Erasure {
            data_shards,
            parity_shards,
            block_size,
            ..Default::default()
        }
    }

    fn optional_shards(shards: &[Bytes]) -> Vec<Option<Vec<u8>>> {
        shards.iter().map(|shard| Some(shard.to_vec())).collect()
    }

    fn recover_data(shards: &[Option<Vec<u8>>], data_shards: usize, original_len: usize) -> Vec<u8> {
        let mut recovered = Vec::new();
        for shard in shards.iter().take(data_shards) {
            recovered.extend_from_slice(
                shard
                    .as_ref()
                    .expect("reconstructed data shard should be present after decode_data_and_parity"),
            );
        }
        recovered.truncate(original_len);
        recovered
    }

    fn erasure_recoverability_case_strategy()
    -> impl Strategy<Value = (usize, usize, usize, bool, Vec<u8>, std::collections::BTreeSet<usize>)> {
        (2usize..=8, 1usize..=4, prop::sample::select(vec![64usize, 256, 1024]), any::<bool>()).prop_flat_map(
            |(data_shards, parity_shards, block_size, uses_legacy)| {
                let total_shards = data_shards + parity_shards;
                (
                    Just(data_shards),
                    Just(parity_shards),
                    Just(block_size),
                    Just(uses_legacy),
                    vec(any::<u8>(), 0..=4096),
                    btree_set(0usize..total_shards, 0..=parity_shards),
                )
            },
        )
    }

    fn assert_owned_encode_matches_borrowed(erasure: &Erasure, data: Vec<u8>) {
        let borrowed = erasure.encode_data(&data).expect("borrowed encode should succeed");
        let owned = erasure.encode_data_owned(data).expect("owned encode should succeed");

        assert_eq!(owned, borrowed);
    }

    struct ErrorAfterPartialReader {
        emitted: bool,
    }

    impl AsyncRead for ErrorAfterPartialReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            if !self.emitted {
                self.emitted = true;
                buf.put_slice(&[1]);
                return Poll::Ready(Ok(()));
            }
            Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "partial read failure")))
        }
    }

    struct ImmediateErrorReader;

    impl AsyncRead for ImmediateErrorReader {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::other("immediate read failure")))
        }
    }

    #[test]
    fn try_new_rejects_zero_and_overflowing_dimensions_with_typed_errors() {
        let Err(zero_data) = Erasure::try_new(0, 2, 64) else {
            panic!("zero data shards must be rejected");
        };
        assert!(matches!(zero_data, ErasureConstructionError::ZeroDataShards));

        let Err(zero_block) = Erasure::try_new(2, 2, 0) else {
            panic!("zero block size must be rejected");
        };
        assert!(matches!(zero_block, ErasureConstructionError::ZeroBlockSize));

        let Err(overflow) = Erasure::try_new(usize::MAX, 1, 64) else {
            panic!("overflowing shard counts must be rejected");
        };
        assert!(matches!(
            overflow,
            ErasureConstructionError::ShardCountOverflow {
                data_shards: usize::MAX,
                parity_shards: 1,
            }
        ));
    }

    #[test]
    fn try_new_rejects_backend_specific_unsupported_dimensions() {
        let Err(modern) = Erasure::try_new(256, 1, 64) else {
            panic!("modern dimensions beyond GF(2^8) must be rejected");
        };
        assert!(matches!(
            modern,
            ErasureConstructionError::UnsupportedModernShardCount {
                data_shards: 256,
                parity_shards: 1,
            }
        ));

        let Err(legacy) = Erasure::try_new_with_options(60_000, 5_000, 64, true) else {
            panic!("unsupported legacy SIMD dimensions must be rejected");
        };
        assert!(matches!(
            legacy,
            ErasureConstructionError::UnsupportedLegacyShardCount {
                data_shards: 60_000,
                parity_shards: 5_000,
            }
        ));
    }

    #[test]
    fn try_new_accepts_exact_backend_shard_limits() {
        let modern_data_shards = MODERN_MAX_TOTAL_SHARDS - 1;
        let modern =
            Erasure::try_new(modern_data_shards, 1, 64).expect("the modern codec's exact field-size boundary must remain valid");
        assert_eq!(modern.total_shard_count(), MODERN_MAX_TOTAL_SHARDS);
        assert!(modern.encoder.is_some());
        assert!(modern.legacy_encoder.is_none());

        let legacy_data_shards = reed_solomon_simd::engine::GF_ORDER / 2;
        let legacy_parity_shards = reed_solomon_simd::engine::GF_ORDER - legacy_data_shards;
        let legacy = Erasure::try_new_with_options(legacy_data_shards, legacy_parity_shards, 64, true)
            .expect("the legacy codec's exact field-size boundary must remain valid");
        assert_eq!(legacy.total_shard_count(), reed_solomon_simd::engine::GF_ORDER);
        assert!(legacy.encoder.is_none());
        assert!(legacy.legacy_encoder.is_some());
    }

    #[test]
    fn try_new_accepts_zero_parity_without_backend_limits() {
        let no_parity = Erasure::try_new(2, 0, 64).expect("zero parity is a valid generic codec configuration");
        assert_eq!(no_parity.total_shard_count(), 2);
        assert!(no_parity.encoder.is_none());
        assert!(no_parity.legacy_encoder.is_none());

        let large_modern = Erasure::try_new(257, 0, 64).expect("zero parity must not inherit the modern backend shard limit");
        assert_eq!(large_modern.total_shard_count(), 257);
        assert!(large_modern.encoder.is_none());
        assert!(large_modern.legacy_encoder.is_none());

        let legacy_data_shards = reed_solomon_simd::engine::GF_ORDER + 1;
        let large_legacy = Erasure::try_new_with_options(legacy_data_shards, 0, 64, true)
            .expect("zero parity must not inherit the legacy backend shard limit");
        assert_eq!(large_legacy.total_shard_count(), legacy_data_shards);
        assert!(large_legacy.encoder.is_none());
        assert!(large_legacy.legacy_encoder.is_none());
    }

    #[test]
    fn try_new_accepts_generic_layouts_above_storage_drive_limits() {
        let erasure = Erasure::try_new(2, 3, 64).expect("generic 2+3 erasure coding must remain supported");
        assert_eq!(erasure.total_shard_count(), 5);
        assert!(erasure.encoder.is_some());
        assert!(erasure.legacy_encoder.is_none());

        let modern = Erasure::try_new(9, 8, 64).expect("the codec must not impose the storage layer's drive limit");
        assert_eq!(modern.total_shard_count(), 17);
        assert!(modern.encoder.is_some());
        assert!(modern.legacy_encoder.is_none());

        let legacy = Erasure::try_new_with_options(9, 8, 64, true)
            .expect("the legacy codec must not impose the storage layer's drive limit");
        assert_eq!(legacy.total_shard_count(), 17);
        assert!(legacy.encoder.is_none());
        assert!(legacy.legacy_encoder.is_some());
    }

    #[test]
    fn try_new_with_options_initializes_only_the_selected_backend() {
        let modern = Erasure::try_new_with_options(4, 2, 64, false).expect("modern codec should construct");
        assert!(modern.encoder.is_some());
        assert!(modern.legacy_encoder.is_none());

        let legacy = Erasure::try_new_with_options(4, 2, 64, true).expect("legacy codec should construct");
        assert!(legacy.encoder.is_none());
        assert!(legacy.legacy_encoder.is_some());
    }

    #[test]
    fn modern_encoder_construction_reuses_cached_codec() {
        let first = ReedSolomonEncoder::try_new_typed(31, 7).expect("modern codec should construct");
        let second = ReedSolomonEncoder::try_new_typed(31, 7).expect("modern codec should construct");

        let first = first.encoder.as_ref().expect("modern codec should initialize an encoder");
        let second = second.encoder.as_ref().expect("modern codec should initialize an encoder");
        assert!(Arc::ptr_eq(first, second));
    }

    #[test]
    fn construction_errors_preserve_encoder_sources() {
        let modern = ErasureConstructionError::ModernEncoder {
            source: rustfs_erasure_codec::Error::TooManyShards,
        };
        assert!(
            std::error::Error::source(&modern)
                .and_then(|source| source.downcast_ref::<rustfs_erasure_codec::Error>())
                .is_some()
        );

        let legacy = ErasureConstructionError::LegacyEncoder {
            source: io::Error::other("legacy encoder failure"),
        };
        assert!(
            std::error::Error::source(&legacy)
                .and_then(|source| source.downcast_ref::<io::Error>())
                .is_some()
        );
    }

    #[test]
    #[should_panic(expected = "invalid erasure codec configuration")]
    fn new_panics_on_invalid_dimensions() {
        let _ = Erasure::new(0, 1, 64);
    }

    #[test]
    #[should_panic(expected = "invalid erasure codec configuration")]
    fn new_with_options_panics_on_invalid_dimensions() {
        let _ = Erasure::new_with_options(1, 1, 0, true);
    }

    #[test]
    fn has_valid_dimensions_rejects_zero_block_size_or_data_shards() {
        // Well-formed erasure metadata is accepted.
        assert!(Erasure::new(4, 2, 64).has_valid_dimensions());
        assert!(Erasure::new_with_options(6, 4, 1, true).has_valid_dimensions());

        // Corrupted on-disk metadata with a zero block_size or zero data_shards
        // must be rejected before it reaches the shard/offset divisions.
        assert!(!erasure_with_invalid_dimensions(4, 2, 0).has_valid_dimensions());
        assert!(!erasure_with_invalid_dimensions(0, 0, 64).has_valid_dimensions());
        assert!(!erasure_with_invalid_dimensions(0, 0, 0).has_valid_dimensions());
    }

    #[tokio::test]
    async fn encode_stream_callback_async_stops_on_reader_errors() {
        let erasure = std::sync::Arc::new(Erasure::new(2, 1, 4));
        let mut partial_error = ErrorAfterPartialReader { emitted: false };
        let mut partial_callbacks = Vec::new();
        let total = erasure
            .clone()
            .encode_stream_callback_async(&mut partial_error, |result| {
                partial_callbacks.push(result.map(|blocks| blocks.len()).map_err(|err| err.kind()));
                async { Ok::<(), io::Error>(()) }
            })
            .await
            .expect("partial read error should not make callback fail");
        assert_eq!(total, 0);
        assert!(
            partial_callbacks.is_empty(),
            "unexpected EOF after a partial read should stop without emitting a block"
        );

        let mut immediate_error = ImmediateErrorReader;
        let mut immediate_callbacks = Vec::new();
        let total = erasure
            .encode_stream_callback_async(&mut immediate_error, |result| {
                immediate_callbacks.push(result.map(|blocks| blocks.len()).map_err(|err| err.kind()));
                async { Ok::<(), io::Error>(()) }
            })
            .await
            .expect("immediate read error should be delivered to callback");
        assert_eq!(total, 0);
        assert_eq!(immediate_callbacks, vec![Err(io::ErrorKind::Other)]);
    }

    #[test]
    fn default_and_legacy_clone_preserve_safe_zero_state_and_restore_data() {
        let default = Erasure::default();
        assert_eq!(default.total_shard_count(), 0);
        assert!(!default.has_valid_dimensions());
        assert_eq!(default.shard_file_size(0), 0);
        assert_eq!(default.shard_file_size(-7), -7);

        let legacy = Erasure::new_with_options(2, 2, 64, true);
        let cloned = legacy.clone();
        assert_eq!(cloned.data_shards, legacy.data_shards);
        assert_eq!(cloned.parity_shards, legacy.parity_shards);
        assert_eq!(cloned.block_size, legacy.block_size);
        assert!(cloned.uses_legacy);

        let data = b"legacy clone should preserve SIMD codec behavior";
        let encoded = cloned.encode_data(data).expect("legacy clone should encode");
        let mut shards = optional_shards(&encoded);
        shards[0] = None;
        cloned.decode_data(&mut shards).expect("legacy clone should decode");
        assert_eq!(recover_data(&shards, cloned.data_shards, data.len()), data);
    }

    #[test]
    fn legacy_codecs_share_process_cache_across_erasure_instances() {
        let first = Erasure::new_with_options(6, 3, 64, true)
            .legacy_encoder
            .expect("legacy codec should be initialized");
        let second = Erasure::new_with_options(6, 3, 128, true)
            .legacy_encoder
            .expect("same legacy shard layout should be initialized");

        assert!(Arc::ptr_eq(&first, &second));
    }

    #[test]
    fn legacy_workspace_cache_rejects_oversize_buffers_and_isolates_layouts() {
        let four_plus_two = Erasure::new_with_options(4, 2, 64, true)
            .legacy_encoder
            .expect("legacy codec should be initialized");
        let four_plus_one = Erasure::new_with_options(4, 1, 64, true)
            .legacy_encoder
            .expect("distinct parity layout should be initialized");
        let three_plus_two = Erasure::new_with_options(3, 2, 64, true)
            .legacy_encoder
            .expect("distinct data layout should be initialized");

        assert!(!Arc::ptr_eq(&four_plus_two, &four_plus_one));
        assert!(!Arc::ptr_eq(&four_plus_two, &three_plus_two));
        assert_eq!(four_plus_two.logical_shard_bytes_upper_bound(64 * 1024), Some(512 * 1024));
        assert!(four_plus_two.should_cache_workspace(64 * 1024));
        assert!(!four_plus_two.should_cache_workspace(64 * 1024 + 1));

        let nine_plus_seven =
            LegacyReedSolomonEncoder::with_workspace_cache(9, 7, true).expect("9+7 legacy codec should construct");
        assert_eq!(nine_plus_seven.logical_shard_bytes_upper_bound(16 * 1024), Some(512 * 1024));
        assert!(nine_plus_seven.should_cache_workspace(16 * 1024));
        assert!(!nine_plus_seven.should_cache_workspace(16 * 1024 + 1));

        let uncached = LegacyReedSolomonEncoder::new(4, 2).expect("uncached legacy codec should construct");
        assert!(!uncached.should_cache_workspace(64));
    }

    #[test]
    fn saturated_legacy_codec_cache_does_not_retain_more_workspaces() {
        let cache = RwLock::new(HashMap::new());
        for parity_shards in 1..=LEGACY_REED_SOLOMON_CACHE_MAX_ENTRIES {
            let cached =
                cached_legacy_reed_solomon_in(&cache, 32, parity_shards).expect("cacheable legacy codec should construct");
            assert!(cached.cache_workspaces);
        }

        let uncached =
            cached_legacy_reed_solomon_in(&cache, 31, 1).expect("uncached legacy codec should construct after saturation");
        assert!(!uncached.cache_workspaces);
        assert_eq!(
            cache.read().expect("cache lock should remain healthy").len(),
            LEGACY_REED_SOLOMON_CACHE_MAX_ENTRIES
        );
    }

    #[test]
    fn concurrent_legacy_codecs_preserve_byte_exact_results() {
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let payloads = [vec![0x35; 257], vec![0xca; 1025]];

        std::thread::scope(|scope| {
            let handles = payloads.each_ref().map(|payload| {
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    let erasure = Erasure::new_with_options(6, 3, 2048, true);
                    barrier.wait();
                    let encoded = erasure.encode_data(payload).expect("concurrent legacy encode should succeed");
                    barrier.wait();

                    let mut shards = optional_shards(&encoded);
                    shards[0] = None;
                    erasure
                        .decode_data(&mut shards)
                        .expect("concurrent legacy decode should reconstruct the missing shard");
                    recover_data(&shards, erasure.data_shards, payload.len())
                })
            });

            for (handle, payload) in handles.into_iter().zip(payloads.iter()) {
                assert_eq!(handle.join().expect("concurrent legacy codec worker should not panic"), *payload);
            }
        });
    }

    #[test]
    fn legacy_verify_reports_invalid_empty_valid_and_corrupt_parity_sets() {
        let legacy = LegacyReedSolomonEncoder::new(2, 2).expect("legacy encoder should construct");
        let wrong_count: [&[u8]; 1] = [&[]];
        let err = legacy.verify(&wrong_count).expect_err("wrong shard count must be rejected");
        assert!(err.to_string().contains("invalid shard count"));

        let empty: [&[u8]; 4] = [&[], &[], &[], &[]];
        assert!(
            legacy
                .verify(&empty)
                .expect("all-empty legacy shards are internally consistent")
        );

        let erasure = Erasure::new_with_options(2, 2, 64, true);
        let encoded = erasure
            .encode_data(b"legacy verify should compare regenerated parity")
            .expect("legacy encode should succeed");
        let refs = encoded.iter().map(Bytes::as_ref).collect::<Vec<_>>();
        assert!(legacy.verify(&refs).expect("valid legacy shards should verify"));

        let mut corrupt = encoded.iter().map(|shard| shard.to_vec()).collect::<Vec<_>>();
        corrupt[erasure.data_shards][0] ^= 0x80;
        let corrupt_refs = corrupt.iter().map(Vec::as_slice).collect::<Vec<_>>();
        assert!(!legacy.verify(&corrupt_refs).expect("corrupt parity should be detected"));
    }

    #[test]
    fn parity_helper_and_empty_payload_recovery_fail_closed_on_malformed_shards() {
        let mut wrong_count = vec![Some(vec![1])];
        let err = encode_parity_shards(&mut wrong_count, 2, 1, |_| panic!("wrong count must fail before encode"))
            .expect_err("wrong shard count must be rejected");
        assert!(err.to_string().contains("invalid shard count"));

        let mut inconsistent_empty = vec![Some(Vec::new()), Some(vec![1])];
        let err = encode_parity_shards(&mut inconsistent_empty, 1, 1, |_| panic!("zero-length mismatch must fail before encode"))
            .expect_err("mixed empty and non-empty shards must be rejected");
        assert!(err.to_string().contains("inconsistent shard length"));

        let mut inconsistent_non_empty = vec![Some(vec![1]), Some(vec![2, 3])];
        let err = encode_parity_shards(&mut inconsistent_non_empty, 1, 1, |_| {
            panic!("non-empty length mismatch must fail before encode")
        })
        .expect_err("mismatched non-empty shards must be rejected");
        assert!(err.to_string().contains("inconsistent shard length"));

        let mut no_present_empty_payload: Vec<Option<Vec<u8>>> = vec![None, None, None];
        assert!(!recover_empty_payload_data_shards(&mut no_present_empty_payload, 2));
    }

    #[test]
    fn verify_data_and_parity_handles_zero_parity_and_rejects_wrong_count() {
        let no_parity = Erasure::new(2, 0, 64);
        assert!(
            no_parity
                .verify_data_and_parity(&[Some(vec![1]), Some(vec![2, 3])])
                .expect("zero parity requires no parity verification")
        );

        let erasure = Erasure::new(2, 2, 64);
        let err = erasure
            .verify_data_and_parity(&[Some(Vec::new())])
            .expect_err("wrong shard count must fail verification");
        assert!(err.to_string().contains("invalid shard count"));
    }

    #[test]
    fn inline_shards_reuse_the_bytesmut_ingest_allocation() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(2, 2, 128 * 1024, uses_legacy);
            let payload: Vec<_> = (0_u8..=250).cycle().take(128 * 1024).collect();
            let frame_size = erasure.encoded_capacity_for_data_len(payload.len())
                + erasure.total_shard_count() * HashAlgorithm::HighwayHash256S.size();
            let mut buffer = BytesMut::with_capacity(frame_size);
            buffer.extend_from_slice(&payload);
            let allocation = buffer.as_ptr();
            let block = erasure
                .encode_buffer_mut(buffer, payload.len())
                .expect("preallocated data must encode");
            let shards = block.into_inline_shards().expect("inline framing must succeed");

            assert_eq!(shards.len(), erasure.total_shard_count());
            let frame_len = frame_size / shards.len();
            for (index, shard) in shards.iter().enumerate() {
                assert_eq!(shard.as_ptr(), allocation.wrapping_add(index * frame_len));
                assert_eq!(shard.len(), frame_len);
            }
            assert_eq!(shards.iter().map(Bytes::len).sum::<usize>(), frame_size);
        }
    }

    #[test]
    fn encode_data_owned_matches_borrowed_path() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(4, 2, 64, uses_legacy);
            for data in [
                Vec::new(),
                vec![0xA5; 1],
                b"small payload".to_vec(),
                (0_u8..37).collect(),
                vec![0xA5; erasure.block_size - 1],
                vec![0x5A; erasure.block_size],
            ] {
                assert_owned_encode_matches_borrowed(&erasure, data);
            }
        }
    }

    #[test]
    fn encode_data_bytes_mut_matches_borrowed_path() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(4, 2, 64, uses_legacy);
            let block_size = erasure.block_size;
            let expanded_block_bytes = erasure.shard_size() * erasure.total_shard_count();
            let cases: Vec<Vec<u8>> = vec![
                Vec::new(),
                b"small payload".to_vec(),
                (0_u8..37).collect(),
                vec![0xA5; block_size - 1], // last block one byte short of full
                vec![0x5A; block_size],     // exactly one full block
            ];
            for data in cases {
                let borrowed = erasure.encode_data(&data).expect("borrowed encode should succeed");

                let owned = erasure
                    .encode_data_bytes_mut(BytesMut::from(&data[..]), data.len())
                    .expect("bytesmut encode should succeed");
                assert_eq!(owned, borrowed);

                // Ingest-shaped buffer: spare capacity pre-reserved for the EC-expanded
                // block, exactly what the HP-10 streaming ingest path hands over.
                let mut ingest = BytesMut::with_capacity(expanded_block_bytes.max(block_size));
                ingest.extend_from_slice(&data);
                let preallocated = erasure
                    .encode_data_bytes_mut(ingest, data.len())
                    .expect("preallocated bytesmut encode should succeed");
                assert_eq!(preallocated, borrowed);

                // Buffer longer than data_len (stale bytes past the logical block)
                // must be truncated before padding.
                let mut oversized = BytesMut::from(&data[..]);
                oversized.extend_from_slice(&[0xFF; 8]);
                let truncated = erasure
                    .encode_data_bytes_mut(oversized, data.len())
                    .expect("oversized bytesmut encode should succeed");
                assert_eq!(truncated, borrowed);
            }
        }
    }

    #[test]
    fn streaming_encoded_block_uses_one_contiguous_backing_buffer() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(8, 8, 64, uses_legacy);

            for data_len in [0, 1, 63, 64] {
                let data = (0..data_len).map(|i| i as u8).collect::<Vec<_>>();
                let expected = erasure.encode_data(&data).expect("public encode should succeed");
                let borrowed = erasure
                    .encode_data_block(&data)
                    .expect("borrowed streaming encode should succeed");
                let owned = erasure
                    .encode_data_owned_block(data.clone())
                    .expect("owned streaming encode should succeed");
                let bytes_mut = erasure
                    .encode_data_bytes_mut_block(BytesMut::from(&data[..]), data.len())
                    .expect("BytesMut streaming encode should succeed");

                assert_eq!(borrowed.queued_bytes(), owned.queued_bytes());
                assert_eq!(borrowed.queued_bytes(), bytes_mut.queued_bytes());

                if data_len == 0 {
                    assert!(expected.iter().all(Bytes::is_empty));
                    assert!(borrowed.is_empty());
                    assert!(owned.is_empty());
                    assert!(bytes_mut.is_empty());
                    continue;
                }

                assert!(borrowed.shards().eq(expected.iter().map(Bytes::as_ref)));
                assert!(owned.shards().eq(expected.iter().map(Bytes::as_ref)));
                assert!(bytes_mut.shards().eq(expected.iter().map(Bytes::as_ref)));
                assert_eq!(borrowed.shards().len(), 16);
                let first = borrowed.shards().next().expect("encoded block should have shards").as_ptr();
                for (index, shard) in borrowed.shards().enumerate() {
                    assert_eq!(shard.as_ptr(), first.wrapping_add(index * shard.len()));
                }
            }
        }
        assert_eq!(
            std::mem::size_of::<EncodedBlock>(),
            std::mem::size_of::<Bytes>() + std::mem::size_of::<usize>(),
            "queue entries must contain one backing buffer handle, not per-shard handles"
        );
    }

    #[test]
    fn encode_data_bytes_mut_does_not_pool_caller_split_bytes_mut_tails() {
        let erasure = Erasure::new(4, 2, 1024 * 1024);

        // Split an 8 KiB tail off a 16 MiB allocation so `tail.capacity() == 8192`
        // while `head` and `tail` share the 16 MiB backing slab. Once `shards` drops,
        // `head` must become uniquely owned again (`try_into_mut().is_ok()`), proving
        // without global-pool state that `EC_BYTES_MUT_POOL` retained no reference.
        let mut backing = BytesMut::with_capacity(16 * 1024 * 1024);
        backing.resize(16 * 1024 * 1024 - 8192, 0x11);
        let head = backing.split().freeze();
        let mut tail = backing;
        assert_eq!(tail.capacity(), 8192);
        tail.extend_from_slice(&[0x22u8; 4096]);

        let shards = erasure
            .encode_data_bytes_mut(tail, 4096)
            .expect("split BytesMut encode should succeed");
        let head = head
            .try_into_mut()
            .expect_err("backing slab is shared while encoded shard Bytes remain live");
        drop(shards);
        assert!(
            head.try_into_mut().is_ok(),
            "dropping encoded shards must release the split tail without parking the 16 MiB slab in EC_BYTES_MUT_POOL"
        );
    }

    /// HP-10 capacity invariant: both shard-size formulas are monotone in `data_len`,
    /// so pre-reserving `shard_size(block_size) * total_shard_count` covers the
    /// `need_total_size` of every block-or-smaller payload and the ingest buffer
    /// never reallocates inside `encode_data_bytes_mut`.
    #[test]
    fn shard_size_monotonicity_bounds_expanded_block_capacity() {
        for shard_fn in [calc_shard_size, calc_shard_size_legacy] {
            for data_shards in 1usize..=16 {
                for block_size in [1usize, 2, 63, 64, 65, 1024, 4096] {
                    let full = shard_fn(block_size, data_shards);
                    let mut prev = shard_fn(0, data_shards);
                    for data_len in 1..=block_size {
                        let cur = shard_fn(data_len, data_shards);
                        assert!(cur >= prev, "shard size must be monotone (len {data_len}, shards {data_shards})");
                        assert!(cur <= full, "per-block shard size must not exceed the full-block bound");
                        prev = cur;
                    }
                }
                // Spot-check the production-scale block size at its boundaries.
                let block_size = 1usize << 20;
                let full = shard_fn(block_size, data_shards);
                for data_len in [0usize, 1, block_size / 2, block_size - 1, block_size] {
                    assert!(shard_fn(data_len, data_shards) <= full);
                }
            }
        }
    }

    #[test]
    fn decode_data_keeps_missing_parity_shard_unreconstructed() {
        let erasure = Erasure::new(2, 2, 64);
        let data = b"read decode should not rebuild parity";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let mut shards = optional_shards(&encoded);
        let missing_parity = erasure.data_shards;
        shards[missing_parity] = None;

        erasure.decode_data(&mut shards).expect("decode should succeed");

        assert!(shards[missing_parity].is_none(), "read decode should leave parity missing");
        for index in 0..erasure.data_shards {
            assert_eq!(
                shards[index].as_deref(),
                Some(encoded[index].as_ref()),
                "data shard {index} should remain unchanged"
            );
        }
    }

    #[test]
    fn legacy_decode_data_keeps_missing_parity_shard_unreconstructed() {
        let erasure = Erasure::new_with_options(2, 2, 64, true);
        let data = b"legacy read decode should not rebuild parity";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let mut shards = optional_shards(&encoded);
        let missing_parity = erasure.data_shards + 1;
        shards[missing_parity] = None;

        erasure.decode_data(&mut shards).expect("decode should succeed");

        assert!(shards[missing_parity].is_none(), "legacy read decode should leave parity missing");
        for index in 0..erasure.data_shards {
            assert_eq!(
                shards[index].as_deref(),
                Some(encoded[index].as_ref()),
                "legacy data shard {index} should remain unchanged"
            );
        }
    }

    #[test]
    fn decode_data_rejects_missing_data_above_parity_budget() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(3, 2, 64, uses_legacy);
            let data = b"read restore must fail when too many data shards are gone";
            let encoded = erasure.encode_data(data).expect("encode should succeed");
            let mut shards = optional_shards(&encoded);
            shards[0] = None;
            shards[1] = None;
            shards[2] = None;

            let err = erasure
                .decode_data(&mut shards)
                .expect_err("decode_data must fail when missing data shards exceed parity");

            assert!(!err.to_string().is_empty());
            assert!(shards.iter().take(erasure.data_shards).any(Option::is_none));
        }
    }

    #[test]
    fn zero_parity_reconstruction_requires_exact_geometry_and_all_data() {
        type Decode<'a> = (&'a str, &'a dyn Fn(&mut [Option<Vec<u8>>]) -> io::Result<()>);

        for data_shards in [1, 4] {
            for uses_legacy in [false, true] {
                let erasure = Erasure::new_with_options(data_shards, 0, 64, uses_legacy);
                let encoder = ReedSolomonEncoder::new(data_shards, 0).expect("zero parity encoder");
                let decoders: [Decode<'_>; 6] = [
                    ("data", &|shards| erasure.decode_data(shards)),
                    ("data and parity", &|shards| erasure.decode_data_and_parity(shards)),
                    ("verified", &|shards| {
                        erasure.decode_data_with_reconstruction_verification(shards).map(drop)
                    }),
                    ("lockstep", &|shards| {
                        erasure
                            .decode_data_with_reconstruction_verification_for_lockstep(shards)
                            .map(drop)
                    }),
                    ("direct data", &|shards| encoder.reconstruct_data(shards)),
                    ("direct data and parity", &|shards| encoder.reconstruct(shards)),
                ];
                let complete = vec![Some(vec![42]); data_shards];
                let empty_payload = vec![Some(Vec::new()); data_shards];
                let mut missing = complete.clone();
                missing[data_shards - 1] = None;
                let mut missing_from_empty = empty_payload.clone();
                missing_from_empty[data_shards - 1] = None;
                let mut overlong = complete.clone();
                overlong.push(None);
                for (name, decode) in decoders {
                    for malformed in [&complete[..data_shards - 1], &overlong, &missing, &missing_from_empty] {
                        let mut shards = malformed.to_vec();
                        let error = decode(&mut shards).expect_err(name);
                        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{name}: {error}");
                        assert_eq!(shards, malformed, "{name} must reject before mutation");
                    }
                    for expected in [&complete, &empty_payload] {
                        let mut shards = expected.clone();
                        decode(&mut shards).expect(name);
                        assert_eq!(&shards, expected, "{name} must preserve complete data");
                    }
                }
            }
        }
    }

    #[test]
    fn complete_data_decode_does_not_read_payloads() {
        struct Present;

        impl AsRef<[u8]> for Present {
            fn as_ref(&self) -> &[u8] {
                panic!("complete data must not enter payload inspection");
            }
        }
        impl AsMut<[u8]> for Present {
            fn as_mut(&mut self) -> &mut [u8] {
                panic!("complete data must not be rewritten");
            }
        }
        impl From<Vec<u8>> for Present {
            fn from(_: Vec<u8>) -> Self {
                panic!("complete data must not allocate replacement shards");
            }
        }
        impl ShardBytes for Present {
            fn into_vec(self) -> Vec<u8> {
                panic!("complete data must not be copied");
            }
        }

        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(2, 2, 64, uses_legacy);
            let mut shards = [Some(Present), Some(Present), None, Some(Present)];
            erasure.decode_data(&mut shards).expect("complete data");
            assert!(
                !erasure
                    .decode_data_with_reconstruction_verification(&mut shards)
                    .expect("complete data"),
                "missing parity must not trigger data reconstruction"
            );
        }
    }

    #[test]
    fn reconstruction_errors_when_selected_encoder_is_absent() {
        for uses_legacy in [false, true] {
            let mut erasure = Erasure::new_with_options(2, 1, 64, uses_legacy);
            let mut shards = vec![Some(vec![1]); 3];
            erasure.encoder = None;
            erasure.legacy_encoder = None;
            assert_eq!(
                erasure.decode_data(&mut shards).expect_err("missing encoder").kind(),
                io::ErrorKind::Other
            );
            assert_eq!(
                erasure
                    .decode_data_and_parity(&mut shards)
                    .expect_err("missing encoder")
                    .kind(),
                io::ErrorKind::Other
            );
            assert_eq!(
                erasure
                    .decode_data_with_reconstruction_verification(&mut shards)
                    .expect_err("missing encoder")
                    .kind(),
                io::ErrorKind::Other
            );
        }
    }

    #[test]
    fn reconstruction_rejects_mismatched_decoder_geometry() {
        for uses_legacy in [false, true] {
            let mut erasure = Erasure::new_with_options(2, 2, 64, uses_legacy);
            erasure.data_shards = 3;
            erasure.parity_shards = 1;
            let original = [Some(vec![1]), Some(vec![2]), Some(vec![3]), Some(vec![4])];
            let mut shards = original.clone();
            let error = erasure
                .decode_data_and_parity(&mut shards)
                .expect_err("encoder dimensions differ");
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert_eq!(shards, original);
        }
    }

    #[test]
    fn reconstruction_requires_read_quorum_even_for_empty_shards() {
        let below_quorum = [Some(Vec::new()), None, None];
        let exact_quorum = [None, Some(Vec::new()), Some(Vec::new())];
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(2, 1, 64, uses_legacy);
            for mode in [
                DecodeMode::Data,
                DecodeMode::All,
                DecodeMode::Verified,
                DecodeMode::VerifiedLockstep,
            ] {
                let mut shards = below_quorum.clone();
                let error = erasure
                    .decode_shards(&mut shards, mode)
                    .expect_err("one empty source is below quorum");
                assert_eq!(error.kind(), io::ErrorKind::InvalidData);
                assert_eq!(shards, below_quorum);
            }
            for mode in [DecodeMode::Data, DecodeMode::All, DecodeMode::Verified] {
                let mut shards = exact_quorum.clone();
                assert!(
                    erasure
                        .decode_shards(&mut shards, mode)
                        .expect("two empty sources meet quorum")
                );
                assert_eq!(shards, [Some(Vec::new()), Some(Vec::new()), Some(Vec::new())]);
            }
            let mut shards = exact_quorum.clone();
            let error = erasure
                .decode_data_with_reconstruction_verification_for_lockstep(&mut shards)
                .expect_err("lockstep requires a surplus source for reconstruction");
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            assert_eq!(shards, exact_quorum);
        }
        let encoder = ReedSolomonEncoder::new(2, 1).expect("2+1 encoder");
        let mut shards = below_quorum.clone();
        let error = encoder
            .reconstruct_data(&mut shards)
            .expect_err("a direct reconstruction also needs quorum");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(shards, below_quorum);

        let mut shards = exact_quorum;
        encoder
            .reconstruct_data(&mut shards)
            .expect("direct empty reconstruction at quorum");
        assert_eq!(shards, [Some(Vec::new()), Some(Vec::new()), Some(Vec::new())]);
    }

    #[test]
    fn decode_data_and_parity_rejects_wrong_shard_count() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(4, 2, 128, uses_legacy);
            let data = b"wrong shard count should not be accepted as a restored object";
            let encoded = erasure.encode_data(data).expect("encode should succeed");
            let mut shards = optional_shards(&encoded);
            let _ = shards.pop();

            let err = erasure
                .decode_data_and_parity(&mut shards)
                .expect_err("decode_data_and_parity must reject wrong shard count");

            assert!(!err.to_string().is_empty());
        }
    }

    #[test]
    fn decode_data_with_verification_rejects_corrupt_surplus_parity() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(3, 3, 128, uses_legacy);
            let data = b"verified reads must fail closed on stale surplus parity";
            let encoded = erasure.encode_data(data).expect("encode should succeed");
            let mut shards = optional_shards(&encoded);
            shards[1] = None;
            shards[erasure.data_shards] = None;
            shards[erasure.data_shards + 1].as_mut().expect("source parity")[0] ^= 0x7d;
            let source_parity = shards[erasure.data_shards..].to_vec();

            let err = erasure
                .decode_data_with_reconstruction_verification(&mut shards)
                .expect_err("verified decode must reject inconsistent parity");
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert_eq!(&shards[erasure.data_shards..], source_parity);
        }
    }

    #[test]
    fn verified_decode_restores_missing_parity_with_surplus_sources() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(4, 3, 128, uses_legacy);
            for payload in [b"".as_slice(), b"reconstruct both a data shard and a parity shard"] {
                let encoded = erasure.encode_data(payload).expect("encode should succeed");
                let expected = optional_shards(&encoded);
                let mut shards = expected.clone();
                shards[1] = None;
                shards[erasure.data_shards + 1] = None;

                assert!(
                    erasure
                        .decode_data_with_reconstruction_verification(&mut shards)
                        .expect("enough sources"),
                    "data reconstruction must be reported"
                );
                assert_eq!(shards, expected);
            }
        }
    }

    #[test]
    fn decode_data_with_verification_scopes_exact_quorum_to_lockstep() {
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(3, 2, 128, uses_legacy);
            let data = b"verified reads must not accept reconstruction without a surplus source";
            let encoded = erasure.encode_data(data).expect("encode should succeed");
            let mut exact_quorum = optional_shards(&encoded);
            exact_quorum[0] = None;
            exact_quorum[erasure.total_shard_count() - 1] = None;

            let mut default_shards = exact_quorum.clone();
            erasure
                .decode_data_with_reconstruction_verification(&mut default_shards)
                .expect("default decode must preserve exact-quorum reconstruction");
            assert_eq!(default_shards[0].as_deref(), Some(encoded[0].as_ref()));

            let err = erasure
                .decode_data_with_reconstruction_verification_for_lockstep(&mut exact_quorum)
                .expect_err("data-shards-only lockstep must reject an exact decode quorum");

            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            assert!(err.to_string().contains("insufficient source shards"));
        }
    }

    #[test]
    fn verify_data_and_parity_rejects_missing_and_mismatched_shards() {
        let erasure = Erasure::new(4, 2, 128);
        let data = b"verification must reject incomplete or malformed shard sets";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let mut shards = optional_shards(&encoded);

        shards[0] = None;
        let missing = erasure
            .verify_data_and_parity(&shards)
            .expect_err("verification must reject missing shards");
        assert!(missing.to_string().contains("missing shard"));

        let mut mismatched = optional_shards(&encoded);
        let _ = mismatched[0].as_mut().expect("data shard should be present").pop();
        let mismatch = erasure
            .verify_data_and_parity(&mismatched)
            .expect_err("verification must reject mismatched shard lengths");
        assert!(mismatch.to_string().contains("inconsistent shard length"));
    }

    #[test]
    fn decode_data_and_parity_leaves_complete_shards_unchanged() {
        let erasure = Erasure::new(4, 2, 128);
        let data = b"complete shards should not be changed";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let original = optional_shards(&encoded);
        let mut shards = original.clone();

        erasure
            .decode_data_and_parity(&mut shards)
            .expect("decode should succeed without missing shards");

        assert_eq!(shards, original);
    }

    #[test]
    fn decode_data_and_parity_reconstructs_missing_parity_shard() {
        let erasure = Erasure::new(2, 2, 64);
        let data = b"parity shard must be rebuilt";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let mut shards = optional_shards(&encoded);
        shards[2] = None;

        erasure
            .decode_data_and_parity(&mut shards)
            .expect("decode should rebuild parity");

        for (index, shard) in shards.iter().enumerate() {
            assert_eq!(
                shard.as_deref(),
                Some(encoded[index].as_ref()),
                "shard {index} should match encoded source"
            );
        }
    }

    #[test]
    fn decode_data_and_parity_reconstructs_missing_data_and_parity_shards() {
        let erasure = Erasure::new(4, 2, 128);
        let data = b"data and parity shards should both be reconstructed";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let mut shards = optional_shards(&encoded);
        shards[1] = None;
        shards[4] = None;

        erasure
            .decode_data_and_parity(&mut shards)
            .expect("decode should rebuild all missing shards");

        for (index, shard) in shards.iter().enumerate() {
            assert_eq!(
                shard.as_deref(),
                Some(encoded[index].as_ref()),
                "shard {index} should match encoded source"
            );
        }
    }

    #[test]
    fn legacy_decode_data_and_parity_reconstructs_missing_parity_shard() {
        let erasure = Erasure::new_with_options(2, 2, 64, true);
        let data = b"legacy parity shard must be rebuilt";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let mut shards = optional_shards(&encoded);
        shards[3] = None;

        erasure
            .decode_data_and_parity(&mut shards)
            .expect("decode should rebuild parity");

        for (index, shard) in shards.iter().enumerate() {
            assert_eq!(
                shard.as_deref(),
                Some(encoded[index].as_ref()),
                "shard {index} should match encoded source"
            );
        }
    }

    #[test]
    fn legacy_decode_data_and_parity_reconstructs_empty_object_shards() {
        let erasure = Erasure::new_with_options(3, 3, 64, true);
        let encoded = erasure.encode_data(&[]).expect("empty encode should succeed");
        let mut shards = optional_shards(&encoded);
        shards[1] = None;
        shards[4] = None;

        erasure
            .decode_data_and_parity(&mut shards)
            .expect("empty decode should rebuild missing shards without SIMD");

        for (index, shard) in shards.iter().enumerate() {
            assert_eq!(
                shard.as_deref(),
                Some(encoded[index].as_ref()),
                "empty shard {index} should match encoded source"
            );
        }
    }

    #[test]
    fn test_shard_file_size_cases2() {
        let erasure = Erasure::new(12, 4, 1024 * 1024);
        assert_eq!(erasure.shard_file_size(1572864), 131073);
    }

    proptest! {
        #[test]
        fn decode_data_and_parity_round_trips_bounded_recoverability(
            (data_shards, parity_shards, block_size, uses_legacy, data, missing_indices) in
                erasure_recoverability_case_strategy(),
        ) {
            let erasure = Erasure::new_with_options(data_shards, parity_shards, block_size, uses_legacy);
            let encoded = erasure.encode_data(&data)
                .expect("encode_data should succeed for bounded recoverability property cases");
            let mut shards = optional_shards(&encoded);

            for index in &missing_indices {
                shards[*index] = None;
            }

            erasure.decode_data_and_parity(&mut shards)
                .expect("decode_data_and_parity should recover when missing shard count does not exceed parity");

            let recovered = recover_data(&shards, data_shards, data.len());
            prop_assert_eq!(recovered, data);

            for (index, shard) in shards.iter().enumerate() {
                prop_assert_eq!(
                    shard.as_deref(),
                    Some(encoded[index].as_ref()),
                    "reconstructed shard {} should match the original encoded shard",
                    index
                );
            }
        }
    }

    #[test]
    fn test_shard_file_size_cases() {
        let erasure = Erasure::new(4, 2, 8);

        // Case 1: total_length == 0
        assert_eq!(erasure.shard_file_size(0), 0);

        // Case 2: total_length < block_size
        assert_eq!(erasure.shard_file_size(5), 2); // 5 div_ceil 4 = 2

        // Case 3: total_length == block_size
        assert_eq!(erasure.shard_file_size(8), 2);

        // Case 4: total_length > block_size, not aligned
        assert_eq!(erasure.shard_file_size(13), 4); // 8/8=1, last=5, 5 div_ceil 4=2, 1*2+2=4

        // Case 5: total_length > block_size, aligned
        assert_eq!(erasure.shard_file_size(16), 4); // 16/8=2, last=0, 2*2+0=4

        // MinIO-compatible: 1248739/8=156092, last=3, ceil(3/4)=1, 156092*2+1=312185
        assert_eq!(erasure.shard_file_size(1248739), 312185);

        // MinIO-compatible: 43/8=5, last=3, ceil(3/4)=1, 5*2+1=11
        assert_eq!(erasure.shard_file_size(43), 11);

        // 1572864 with block_size=8: 196608 full blocks, last=0, 196608*2+0=393216
        assert_eq!(erasure.shard_file_size(1572864), 393216);
    }

    #[test]
    fn test_encode_decode_roundtrip() {
        let data_shards = 4;
        let parity_shards = 2;
        let block_size = 1024; // SIMD mode
        let erasure = Erasure::new(data_shards, parity_shards, block_size);

        // Use sufficient test data for SIMD optimization
        let test_data = b"SIMD mode test data for encoding and decoding roundtrip verification with sufficient length to ensure shard size requirements are met for proper SIMD optimization.".repeat(20); // ~3KB for SIMD

        let data = &test_data;
        let encoded_shards = erasure.encode_data(data).expect("operation should succeed");
        assert_eq!(encoded_shards.len(), data_shards + parity_shards);

        // Create decode input with some shards missing, convert to the format expected by decode_data
        let mut decode_input: Vec<Option<Vec<u8>>> = vec![None; data_shards + parity_shards];
        for i in 0..data_shards {
            decode_input[i] = Some(encoded_shards[i].to_vec());
        }

        erasure.decode_data(&mut decode_input).expect("operation should succeed");

        // Recover original data
        let mut recovered = Vec::new();
        for shard in decode_input.iter().take(data_shards) {
            recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
        }
        recovered.truncate(data.len());
        assert_eq!(&recovered, data);
    }

    #[test]
    fn test_encode_decode_large_1m() {
        let data_shards = 4;
        let parity_shards = 2;
        let block_size = 512 * 3; // SIMD mode
        let erasure = Erasure::new(data_shards, parity_shards, block_size);

        // Generate 1MB test data
        let data: Vec<u8> = (0..1048576).map(|i| (i % 256) as u8).collect();

        let encoded_shards = erasure.encode_data(&data).expect("operation should succeed");
        assert_eq!(encoded_shards.len(), data_shards + parity_shards);

        // Create decode input with some shards missing, convert to the format expected by decode_data
        let mut decode_input: Vec<Option<Vec<u8>>> = vec![None; data_shards + parity_shards];
        for i in 0..data_shards {
            decode_input[i] = Some(encoded_shards[i].to_vec());
        }

        erasure.decode_data(&mut decode_input).expect("operation should succeed");

        // Recover original data
        let mut recovered = Vec::new();
        for shard in decode_input.iter().take(data_shards) {
            recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
        }
        recovered.truncate(data.len());
        assert_eq!(recovered, data);
    }

    #[test]
    fn test_encode_all_zero_data() {
        let data_shards = 3;
        let parity_shards = 2;
        let block_size = 6;
        let erasure = Erasure::new(data_shards, parity_shards, block_size);
        let data = vec![0u8; block_size];
        let shards = erasure.encode_data(&data).expect("operation should succeed");
        assert_eq!(shards.len(), data_shards + parity_shards);
        let total_len: usize = shards.iter().map(|b| b.len()).sum();
        assert_eq!(total_len, erasure.shard_size() * (data_shards + parity_shards));
    }

    #[test]
    fn test_shard_size_and_file_size() {
        let erasure = Erasure::new(4, 2, 8);
        assert_eq!(erasure.shard_file_size(33), 9);
        assert_eq!(erasure.shard_file_size(0), 0);
    }

    #[test]
    fn test_legacy_shard_size_and_file_size() {
        let erasure = Erasure::new_with_options(4, 2, 8, true);
        assert_eq!(erasure.shard_size(), 2);
        assert_eq!(calc_shard_size_legacy(8, 4), 2);
        assert_eq!(calc_shard_size_legacy(1, 4), 2);
        assert_eq!(erasure.shard_file_size(33), 10);
        assert_eq!(erasure.shard_file_size(0), 0);
    }

    #[test]
    fn test_legacy_encode_decode_roundtrip() {
        let data_shards = 4;
        let parity_shards = 2;
        let block_size = 1024;
        let erasure = Erasure::new_with_options(data_shards, parity_shards, block_size, true);

        let data = b"Legacy encode/decode roundtrip test data with sufficient length.".repeat(20);
        let encoded_shards = erasure.encode_data(&data).expect("operation should succeed");
        assert_eq!(encoded_shards.len(), data_shards + parity_shards);

        let mut decode_input: Vec<Option<Vec<u8>>> = vec![None; data_shards + parity_shards];
        for i in 0..data_shards {
            decode_input[i] = Some(encoded_shards[i].to_vec());
        }

        erasure.decode_data(&mut decode_input).expect("operation should succeed");

        let mut recovered = Vec::new();
        for shard in decode_input.iter().take(data_shards) {
            recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
        }
        recovered.truncate(data.len());
        assert_eq!(&recovered, &data);
    }

    #[test]
    fn test_legacy_decode_with_missing_shards() {
        let data_shards = 4;
        let parity_shards = 2;
        let block_size = 256;
        let erasure = Erasure::new_with_options(data_shards, parity_shards, block_size, true);

        let data = b"Legacy decode with missing shards test.".repeat(10);
        let encoded_shards = erasure.encode_data(&data).expect("operation should succeed");

        let mut shards_opt: Vec<Option<Vec<u8>>> = encoded_shards.iter().map(|s| Some(s.to_vec())).collect();
        shards_opt[1] = None;
        shards_opt[5] = None;

        erasure.decode_data(&mut shards_opt).expect("operation should succeed");

        let mut recovered = Vec::new();
        for shard in shards_opt.iter().take(data_shards) {
            recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
        }
        recovered.truncate(data.len());
        assert_eq!(&recovered, &data);
    }

    #[test]
    fn test_shard_file_offset() {
        const BLOCK: usize = 256 * 1024;
        const TOTAL: usize = 3 * BLOCK + 19;
        for legacy in [false, true] {
            let erasure = Erasure::try_new_with_options(3, 3, BLOCK, legacy).expect("supported erasure layout");
            let shard_size = erasure.shard_size();
            let tail = if legacy { 8 } else { 7 };
            assert_eq!(erasure.shard_file_offset(0, 0, TOTAL), 0);
            assert_eq!(erasure.shard_file_offset(BLOCK + 1, 0, TOTAL), shard_size);
            assert_eq!(erasure.shard_file_offset(BLOCK + 7, BLOCK - 7, TOTAL), 2 * shard_size);
            assert_eq!(erasure.shard_file_offset(BLOCK + 7, BLOCK - 6, TOTAL), 3 * shard_size);
            assert_eq!(erasure.shard_file_offset(3 * BLOCK, 1, TOTAL), 3 * shard_size + tail);
            assert_eq!(erasure.shard_file_offset(0, TOTAL, TOTAL), 3 * shard_size + tail);
        }
    }

    #[tokio::test]
    async fn test_encode_stream_callback_async_error_propagation() {
        use std::io::Cursor;
        use std::sync::Arc;
        use tokio::sync::mpsc;

        let data_shards = 4;
        let parity_shards = 2;
        let block_size = 1024; // SIMD mode
        let erasure = Arc::new(Erasure::new(data_shards, parity_shards, block_size));

        // Use test data suitable for SIMD mode
        let data =
            b"Async error test data with sufficient length to meet requirements for proper testing and validation.".repeat(20); // ~2KB

        let mut reader = Cursor::new(data);
        let (tx, mut rx) = mpsc::channel::<Vec<Bytes>>(8);
        let erasure_clone = erasure.clone();
        let handle = tokio::spawn(async move {
            erasure_clone
                .encode_stream_callback_async::<_, _, (), _>(&mut reader, move |res| {
                    let tx = tx.clone();
                    async move {
                        let shards = res.expect("operation should succeed");
                        tx.send(shards).await.expect("operation should succeed");
                        Ok(())
                    }
                })
                .await
                .expect("operation should succeed");
        });
        let result = handle.await;
        assert!(result.is_ok());
        let collected_shards = rx.recv().await.expect("operation should succeed");
        assert_eq!(collected_shards.len(), data_shards + parity_shards);
    }

    #[tokio::test]
    async fn test_encode_stream_callback_async_channel_decode() {
        use std::io::Cursor;
        use std::sync::Arc;
        use tokio::sync::mpsc;

        let data_shards = 4;
        let parity_shards = 2;
        let block_size = 1024; // SIMD mode
        let erasure = Arc::new(Erasure::new(data_shards, parity_shards, block_size));

        // Use test data that fits in exactly one block to avoid multi-block complexity
        let data =
            b"Channel async callback test data with sufficient length to ensure proper operation and validation requirements."
                .repeat(8); // ~1KB

        let data_clone = data.clone(); // Clone for later comparison
        let mut reader = Cursor::new(data);
        let (tx, mut rx) = mpsc::channel::<Vec<Bytes>>(8);
        let erasure_clone = erasure.clone();
        let handle = tokio::spawn(async move {
            erasure_clone
                .encode_stream_callback_async::<_, _, (), _>(&mut reader, move |res| {
                    let tx = tx.clone();
                    async move {
                        let shards = res.expect("operation should succeed");
                        tx.send(shards).await.expect("operation should succeed");
                        Ok(())
                    }
                })
                .await
                .expect("operation should succeed");
        });
        let result = handle.await;
        assert!(result.is_ok());
        let shards = rx.recv().await.expect("operation should succeed");
        assert_eq!(shards.len(), data_shards + parity_shards);

        // Test decode using the old API that operates in-place
        let mut decode_input: Vec<Option<Vec<u8>>> = vec![None; data_shards + parity_shards];
        for i in 0..data_shards {
            decode_input[i] = Some(shards[i].to_vec());
        }
        erasure.decode_data(&mut decode_input).expect("operation should succeed");

        // Recover original data
        let mut recovered = Vec::new();
        for shard in decode_input.iter().take(data_shards) {
            recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
        }
        recovered.truncate(data_clone.len());
        assert_eq!(&recovered, &data_clone);
    }

    #[tokio::test]
    async fn test_encode_stream_callback_async_reports_zero_block_size() {
        use std::io::Cursor;
        use std::sync::{Arc, Mutex};

        let erasure = Arc::new(erasure_with_invalid_dimensions(1, 0, 0));
        let mut reader = Cursor::new(b"payload".to_vec());
        let observed = Arc::new(Mutex::new(None));
        let observed_clone = observed.clone();

        let total = erasure
            .encode_stream_callback_async::<_, _, (), _>(&mut reader, move |res| {
                let observed = observed_clone.clone();
                async move {
                    let err = res.expect_err("zero block size should report an error");
                    *observed.lock().expect("operation should succeed") = Some((err.kind(), err.to_string()));
                    Ok(())
                }
            })
            .await
            .expect("callback should handle the zero block size error");

        assert_eq!(total, 0);
        let observed = observed.lock().expect("operation should succeed");
        let (kind, message) = observed.as_ref().expect("callback should be invoked once");
        assert_eq!(*kind, io::ErrorKind::InvalidInput);
        assert!(message.contains("block_size"));
    }

    // SIMD mode specific tests
    mod simd_tests {
        use super::*;

        #[test]
        fn test_simd_encode_decode_roundtrip() {
            let data_shards = 4;
            let parity_shards = 2;
            let block_size = 1024; // Use larger block size for SIMD mode
            let erasure = Erasure::new(data_shards, parity_shards, block_size);

            // Use data that will create shards >= 512 bytes for SIMD optimization
            let test_data = b"SIMD mode test data for encoding and decoding roundtrip verification with sufficient length to ensure shard size requirements are met for proper SIMD optimization and validation.";
            let data = test_data.repeat(25); // Create much larger data: ~5KB total, ~1.25KB per shard

            let encoded_shards = erasure.encode_data(&data).expect("operation should succeed");
            assert_eq!(encoded_shards.len(), data_shards + parity_shards);

            // Create decode input with some shards missing
            let mut shards_opt: Vec<Option<Vec<u8>>> = encoded_shards.iter().map(|shard| Some(shard.to_vec())).collect();

            // Lose one data shard and one parity shard (should still be recoverable)
            shards_opt[1] = None; // Lose second data shard
            shards_opt[5] = None; // Lose second parity shard

            erasure.decode_data(&mut shards_opt).expect("operation should succeed");

            // Verify recovered data
            let mut recovered = Vec::new();
            for shard in shards_opt.iter().take(data_shards) {
                recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
            }
            recovered.truncate(data.len());
            assert_eq!(&recovered, &data);
        }

        #[test]
        fn test_simd_all_zero_data() {
            let data_shards = 4;
            let parity_shards = 2;
            let block_size = 1024; // Use larger block size for SIMD mode
            let erasure = Erasure::new(data_shards, parity_shards, block_size);

            // Create all-zero data that ensures adequate shard size for SIMD optimization
            let data = vec![0u8; 1024]; // 1KB of zeros, each shard will be 256 bytes

            let encoded_shards = erasure.encode_data(&data).expect("operation should succeed");
            assert_eq!(encoded_shards.len(), data_shards + parity_shards);

            // Verify that all data shards are zeros
            for (i, shard) in encoded_shards.iter().enumerate().take(data_shards) {
                assert!(shard.iter().all(|&x| x == 0), "Data shard {i} should be all zeros");
            }

            // Test recovery with some shards missing
            let mut shards_opt: Vec<Option<Vec<u8>>> = encoded_shards.iter().map(|shard| Some(shard.to_vec())).collect();

            // Lose maximum recoverable shards (equal to parity_shards)
            shards_opt[0] = None; // Lose first data shard
            shards_opt[4] = None; // Lose first parity shard

            erasure.decode_data(&mut shards_opt).expect("operation should succeed");

            // Verify recovered data is still all zeros
            let mut recovered = Vec::new();
            for shard in shards_opt.iter().take(data_shards) {
                recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
            }
            recovered.truncate(data.len());
            assert!(recovered.iter().all(|&x| x == 0), "Recovered data should be all zeros");
        }

        #[test]
        fn test_simd_large_data_1kb() {
            let data_shards = 8;
            let parity_shards = 4;
            let block_size = 1024; // 1KB block size optimal for SIMD
            let erasure = Erasure::new(data_shards, parity_shards, block_size);

            // Create 1KB of test data
            let mut data = Vec::with_capacity(1024);
            for i in 0..1024 {
                data.push((i % 256) as u8);
            }

            let shards = erasure.encode_data(&data).expect("operation should succeed");
            assert_eq!(shards.len(), data_shards + parity_shards);

            // Simulate the loss of multiple shards
            let mut shards_opt: Vec<Option<Vec<u8>>> = shards.iter().map(|b| Some(b.to_vec())).collect();
            shards_opt[0] = None;
            shards_opt[3] = None;
            shards_opt[9] = None; // Parity shard
            shards_opt[11] = None; // Parity shard

            // Decode
            erasure.decode_data(&mut shards_opt).expect("operation should succeed");

            // Recover original data
            let mut recovered = Vec::new();
            for shard in shards_opt.iter().take(data_shards) {
                recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
            }
            recovered.truncate(data.len());
            assert_eq!(&recovered, &data);
        }

        #[test]
        fn test_simd_minimum_shard_size() {
            let data_shards = 4;
            let parity_shards = 2;
            let block_size = 256; // Use 256 bytes to ensure sufficient shard size
            let erasure = Erasure::new(data_shards, parity_shards, block_size);

            // Create data that will result in 64+ byte shards
            let data = vec![0x42u8; 200]; // 200 bytes, should create ~50 byte shards per data shard

            let shards = erasure.encode_data(&data).expect("minimum shard size data should encode");
            println!("SIMD encoding succeeded with shard size: {}", shards[0].len());

            // Test decoding
            let mut shards_opt: Vec<Option<Vec<u8>>> = shards.iter().map(|b| Some(b.to_vec())).collect();
            shards_opt[1] = None;

            erasure
                .decode_data(&mut shards_opt)
                .expect("minimum shard size data should decode");
            let mut recovered = Vec::new();
            for shard in shards_opt.iter().take(data_shards) {
                recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
            }
            recovered.truncate(data.len());
            assert_eq!(&recovered, &data);
        }

        #[test]
        fn test_simd_maximum_erasures() {
            let data_shards = 5;
            let parity_shards = 3;
            let block_size = 512;
            let erasure = Erasure::new(data_shards, parity_shards, block_size);

            let data =
                b"Testing maximum erasure capacity with SIMD Reed-Solomon implementation for robustness verification!".repeat(3);

            let shards = erasure.encode_data(&data).expect("operation should succeed");

            // Lose exactly the maximum number of shards (equal to parity_shards)
            let mut shards_opt: Vec<Option<Vec<u8>>> = shards.iter().map(|b| Some(b.to_vec())).collect();
            shards_opt[0] = None; // Data shard
            shards_opt[2] = None; // Data shard  
            shards_opt[6] = None; // Parity shard

            // Should succeed with maximum erasures
            erasure.decode_data(&mut shards_opt).expect("operation should succeed");

            let mut recovered = Vec::new();
            for shard in shards_opt.iter().take(data_shards) {
                recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
            }
            recovered.truncate(data.len());
            assert_eq!(&recovered, &data);
        }

        /// Generates 7557 bytes identical to MinIO generateCompatTestData.
        fn generate_compat_test_data(size: usize) -> Vec<u8> {
            (0..size).map(|i| ((i * 7 + 13) % 256) as u8).collect()
        }

        /// Verifies reed-solomon-simd produces same shards.
        /// Data shards (0-3) must match for MinIO to read RustFS part files.
        /// Parity shards (4-5) differ: reed-solomon-simd vs klauspost use different RS encoding.
        /// Run: cargo test -p rustfs-ecstore test_reed_solomon_compat
        #[test]
        fn test_reed_solomon_compat() {
            let data = generate_compat_test_data(7557);
            let erasure = Erasure::new(4, 2, 7557);
            let shards = erasure.encode_data(&data).expect("operation should succeed");
            assert_eq!(shards.len(), 6, "expected 6 shards (4 data + 2 parity)");

            // Per-shard HighwayHash
            let expected_hashes: [&str; 6] = [
                "fb3db9338e610cec541504ddae4b0bfd54445bcbd45318cf21f35f024240914d", // data 0
                "a545269a3196e18e77ef9f5ec6e735a4f4ebe82d342db666b11a5256eb305720", // data 1
                "2adbf0058f36c4cbcb5c9c16c38a6530c54198dfe504179a6f92d2349f245318", // data 2
                "898e6d060b0cb4f0e830add7e1f936bc8b78442bf582283ee244a3a058602db8", // data 3
                "4a20460bca044b3a777b26f2b0bcd371e3eab2f156f84778be3ccd8edd521ef2", // parity 4
                "eb8ba4c0db15ca910d58d031f74e4601ba2fed62ad03ec29cadde3367ab0d415", // parity 5
            ];

            let mut data_shards_match = true;
            let mut parity_shards_match = true;
            for (i, shard) in shards.iter().enumerate() {
                let hash = rustfs_utils::HashAlgorithm::HighwayHash256S.hash_encode(shard);
                let got = hex_simd::encode_to_string(hash.as_ref(), hex_simd::AsciiCase::Lower);
                let matches = got == expected_hashes[i];
                if i < 4 {
                    data_shards_match &= matches;
                } else {
                    parity_shards_match &= matches;
                }
                if !matches {
                    eprintln!(
                        "Shard {} ({}): got {} want {}",
                        i,
                        if i < 4 { "data" } else { "parity" },
                        got,
                        expected_hashes[i]
                    );
                }
            }
            assert!(data_shards_match, "Data shards (0-3) must match");
            assert!(parity_shards_match, "Parity shards (4-5): reed-solomon-simd differs");
        }

        #[test]
        fn test_simd_small_data_handling() {
            let data_shards = 4;
            let parity_shards = 2;
            let block_size = 32; // Small block size for testing edge cases
            let erasure = Erasure::new(data_shards, parity_shards, block_size);

            // Use small data to test SIMD handling of small shards
            let small_data = b"tiny!123".to_vec(); // 8 bytes data

            // Test encoding with small data
            let shards = erasure.encode_data(&small_data).expect("small data should encode");
            println!("SIMD encoding succeeded: {} bytes into {} shards", small_data.len(), shards.len());
            assert_eq!(shards.len(), data_shards + parity_shards);

            // Test decoding
            let mut shards_opt: Vec<Option<Vec<u8>>> = shards.iter().map(|shard| Some(shard.to_vec())).collect();

            // Lose some shards to test recovery
            shards_opt[1] = None; // Lose one data shard
            shards_opt[4] = None; // Lose one parity shard

            erasure.decode_data(&mut shards_opt).expect("small data should decode");
            let mut recovered = Vec::new();
            for shard in shards_opt.iter().take(data_shards) {
                recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
            }
            recovered.truncate(small_data.len());
            println!("recovered: {recovered:?}");
            println!("small_data: {small_data:?}");
            assert_eq!(&recovered, &small_data);
        }

        #[test]
        fn test_simd_large_block_1mb() {
            let data_shards = 6;
            let parity_shards = 3;
            let block_size = 1024 * 1024; // 1MB block size
            let erasure = Erasure::new(data_shards, parity_shards, block_size);

            // Build 2 MB of test data so multiple 1 MB chunks are exercised
            let mut data = Vec::with_capacity(2 * 1024 * 1024);
            for i in 0..(2 * 1024 * 1024) {
                data.push((i % 256) as u8);
            }

            println!("🚀 Testing SIMD with 1MB block size and 2MB data");
            println!(
                "📊 Data shards: {}, Parity shards: {}, Total data: {}KB",
                data_shards,
                parity_shards,
                data.len() / 1024
            );

            // Encode the data
            let start = std::time::Instant::now();
            let shards = erasure.encode_data(&data).expect("operation should succeed");
            let encode_duration = start.elapsed();

            println!("⏱️  Encoding completed in: {encode_duration:?}");
            println!("📦 Generated {} shards, each shard size: {}KB", shards.len(), shards[0].len() / 1024);

            assert_eq!(shards.len(), data_shards + parity_shards);

            // Verify that each shard is large enough for SIMD optimization
            for (i, shard) in shards.iter().enumerate() {
                println!("🔍 Shard {}: {} bytes ({}KB)", i, shard.len(), shard.len() / 1024);
                assert!(shard.len() >= 512, "Shard {} is too small for SIMD: {} bytes", i, shard.len());
            }

            // Simulate data loss - lose maximum recoverable number of shards
            let mut shards_opt: Vec<Option<Vec<u8>>> = shards.iter().map(|b| Some(b.to_vec())).collect();
            shards_opt[0] = None; // Lose 1st data shard
            shards_opt[2] = None; // Lose 3rd data shard  
            shards_opt[8] = None; // Lose 3rd parity shard (index 6+3-1=8)

            println!("💥 Simulated loss of 3 shards (max recoverable with 3 parity shards)");

            // Decode and recover data
            let start = std::time::Instant::now();
            erasure.decode_data(&mut shards_opt).expect("operation should succeed");
            let decode_duration = start.elapsed();

            println!("⏱️  Decoding completed in: {decode_duration:?}");

            // Verify recovered data integrity
            let mut recovered = Vec::new();
            for shard in shards_opt.iter().take(data_shards) {
                recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
            }
            recovered.truncate(data.len());

            assert_eq!(recovered.len(), data.len());
            assert_eq!(&recovered, &data, "Data mismatch after recovery!");

            println!("✅ Successfully verified data integrity after recovery");
            println!("📈 Performance summary:");
            println!(
                "   - Encode: {:?} ({:.2} MB/s)",
                encode_duration,
                (data.len() as f64 / (1024.0 * 1024.0)) / encode_duration.as_secs_f64()
            );
            println!(
                "   - Decode: {:?} ({:.2} MB/s)",
                decode_duration,
                (data.len() as f64 / (1024.0 * 1024.0)) / decode_duration.as_secs_f64()
            );
        }

        #[tokio::test]
        async fn test_simd_stream_callback() {
            use std::io::Cursor;
            use std::sync::Arc;
            use tokio::sync::mpsc;

            let data_shards = 4;
            let parity_shards = 2;
            let block_size = 256; // Larger block for SIMD
            let erasure = Arc::new(Erasure::new(data_shards, parity_shards, block_size));

            let test_data = b"SIMD stream processing test with sufficient data length for multiple blocks and proper SIMD optimization verification!";
            let data = test_data.repeat(5); // Create owned Vec<u8>
            let data_clone = data.clone(); // Clone for later comparison
            let mut reader = Cursor::new(data);

            let (tx, mut rx) = mpsc::channel::<Vec<Bytes>>(16);
            let erasure_clone = erasure.clone();

            let handle = tokio::spawn(async move {
                erasure_clone
                    .encode_stream_callback_async::<_, _, (), _>(&mut reader, move |res| {
                        let tx = tx.clone();
                        async move {
                            let shards = res.expect("operation should succeed");
                            tx.send(shards).await.expect("operation should succeed");
                            Ok(())
                        }
                    })
                    .await
                    .expect("operation should succeed");
            });

            let mut all_blocks = Vec::new();
            while let Some(block) = rx.recv().await {
                all_blocks.push(block);
            }
            handle.await.expect("operation should succeed");

            // Verify we got multiple blocks
            assert!(all_blocks.len() > 1, "Should have multiple blocks for stream test");

            // Test recovery for each block
            let mut recovered = Vec::new();
            for block in &all_blocks {
                let mut shards_opt: Vec<Option<Vec<u8>>> = block.iter().map(|b| Some(b.to_vec())).collect();
                // Lose one data shard and one parity shard
                shards_opt[1] = None;
                shards_opt[5] = None;

                erasure.decode_data(&mut shards_opt).expect("operation should succeed");

                for shard in shards_opt.iter().take(data_shards) {
                    recovered.extend_from_slice(shard.as_ref().expect("operation should succeed"));
                }
            }

            recovered.truncate(data_clone.len());
            assert_eq!(&recovered, &data_clone);
        }

        fn make_seeded_payload(seed: u64, len: usize) -> Vec<u8> {
            (0..len)
                .scan(seed ^ 0x9e37_79b9_7f4a_7c15, |state, _| {
                    *state ^= *state << 13;
                    *state ^= *state >> 7;
                    *state ^= *state << 17;
                    Some((*state & 0xff) as u8)
                })
                .collect()
        }

        #[test]
        fn verify_and_localize_single_swapped_data_shard_on_12_plus_4() {
            for uses_legacy in [false, true] {
                let erasure = Erasure::new_with_options(12, 4, 1024 * 1024, uses_legacy);
                let target_data = make_seeded_payload(7001, 638_976);
                let donor_data = make_seeded_payload(7002, 638_976);
                let target_shards = erasure.encode_data(&target_data).expect("encode target");
                let donor_shards = erasure.encode_data(&donor_data).expect("encode donor");
                let shard_len = target_shards[0].len();

                for swapped_idx in 0..erasure.data_shards {
                    let mut shards: Vec<Option<Bytes>> = target_shards.iter().cloned().map(Some).collect();
                    shards[swapped_idx] = Some(donor_shards[swapped_idx].clone());
                    let bad = erasure
                        .verify_and_localize_corrupt_shards(&mut shards, shard_len)
                        .expect("single swapped data shard must be localized");
                    assert_eq!(bad, vec![swapped_idx]);
                    for (idx, expected) in target_shards.iter().enumerate() {
                        assert_eq!(shards[idx].as_ref(), Some(expected), "reconstructed shard {idx}");
                    }
                }
            }
        }

        #[test]
        fn verify_and_localize_single_swapped_parity_shard_on_12_plus_4() {
            for uses_legacy in [false, true] {
                let erasure = Erasure::new_with_options(12, 4, 1024 * 1024, uses_legacy);
                let target_data = make_seeded_payload(7011, 200_000);
                let donor_data = make_seeded_payload(7012, 200_000);
                let target_shards = erasure.encode_data(&target_data).expect("encode target");
                let donor_shards = erasure.encode_data(&donor_data).expect("encode donor");
                let shard_len = target_shards[0].len();

                for swapped_idx in erasure.data_shards..erasure.total_shard_count() {
                    let mut shards: Vec<Option<Bytes>> = target_shards.iter().cloned().map(Some).collect();
                    shards[swapped_idx] = Some(donor_shards[swapped_idx].clone());
                    let bad = erasure
                        .verify_and_localize_corrupt_shards(&mut shards, shard_len)
                        .expect("single swapped parity shard must be localized");
                    assert_eq!(bad, vec![swapped_idx]);
                    for (idx, expected) in target_shards.iter().enumerate() {
                        assert_eq!(shards[idx].as_ref(), Some(expected), "reconstructed parity shard {idx}");
                    }
                }
            }
        }

        #[test]
        fn verify_and_localize_two_swapped_shards_on_12_plus_4() {
            for uses_legacy in [false, true] {
                let erasure = Erasure::new_with_options(12, 4, 1024 * 1024, uses_legacy);
                let target_data = make_seeded_payload(7021, 150_000);
                let donor_data = make_seeded_payload(7022, 150_000);
                let target_shards = erasure.encode_data(&target_data).expect("encode target");
                let donor_shards = erasure.encode_data(&donor_data).expect("encode donor");
                let shard_len = target_shards[0].len();

                let mut shards: Vec<Option<Bytes>> = target_shards.iter().cloned().map(Some).collect();
                shards[2] = Some(donor_shards[2].clone());
                shards[14] = Some(donor_shards[14].clone());

                let bad = erasure
                    .verify_and_localize_corrupt_shards(&mut shards, shard_len)
                    .expect("two swapped shards with all 16 present must be localized");
                assert_eq!(bad, vec![2, 14]);
                for (idx, expected) in target_shards.iter().enumerate() {
                    assert_eq!(shards[idx].as_ref(), Some(expected), "reconstructed shard {idx}");
                }
            }
        }

        #[test]
        fn verify_and_localize_fails_closed_when_ambiguous_or_over_three_swapped() {
            for uses_legacy in [false, true] {
                let erasure = Erasure::new_with_options(12, 4, 1024 * 1024, uses_legacy);
                let target_data = make_seeded_payload(7031, 150_000);
                let donor_data = make_seeded_payload(7032, 150_000);
                let target_shards = erasure.encode_data(&target_data).expect("encode target");
                let donor_shards = erasure.encode_data(&donor_data).expect("encode donor");
                let shard_len = target_shards[0].len();

                // 4 swapped shards leaves only 12 == k authentic shards (no >= k+1 quorum).
                let mut four_swapped: Vec<Option<Bytes>> = target_shards.iter().cloned().map(Some).collect();
                for idx in [0, 3, 7, 13] {
                    four_swapped[idx] = Some(donor_shards[idx].clone());
                }
                let err = erasure
                    .verify_and_localize_corrupt_shards(&mut four_swapped, shard_len)
                    .expect_err("four swapped shards on 12+4 must fail closed");
                assert_eq!(err.kind(), io::ErrorKind::InvalidData);

                // Ambiguous s - t == k (13 present shards = 3 offline + 1 swapped).
                let mut ambiguous: Vec<Option<Bytes>> = target_shards.iter().cloned().map(Some).collect();
                ambiguous[13] = None;
                ambiguous[14] = None;
                ambiguous[15] = None;
                ambiguous[0] = Some(donor_shards[0].clone());
                let err = erasure
                    .verify_and_localize_corrupt_shards(&mut ambiguous, shard_len)
                    .expect_err("ambiguous s - t == k must fail closed");
                assert_eq!(err.kind(), io::ErrorKind::InvalidData);
            }
        }

        #[test]
        fn verify_and_localize_bounds_work_on_12_plus_4_with_matching_64_byte_prefix() {
            for uses_legacy in [false, true] {
                let erasure = Erasure::new_with_options(12, 4, 1024 * 1024, uses_legacy);
                let target_data = make_seeded_payload(7041, 150_000);
                let target_shards = erasure.encode_data(&target_data).expect("encode target");
                let shard_len = target_shards[0].len();
                assert!(shard_len > 256);
                let mut donor_data = target_data;
                // Keep the first 256 bytes (including the first 64-byte chunk) of EVERY
                // data and parity shard identical while diverging after offset 256.
                for (shard_idx, chunk) in donor_data.chunks_mut(shard_len).enumerate() {
                    let seed = 0x37_u8.wrapping_add((shard_idx as u8).wrapping_mul(29));
                    for (offset, byte) in chunk.iter_mut().enumerate().skip(256) {
                        *byte ^= seed.wrapping_add((offset & 0xff) as u8);
                    }
                }
                let donor_shards = erasure.encode_data(&donor_data).expect("encode donor");
                for (t_shard, d_shard) in target_shards.iter().zip(&donor_shards) {
                    assert_eq!(&t_shard[..64], &d_shard[..64], "first 64 bytes of every shard must match");
                }

                // 1. Pathological 4-swapped 12+4 stripe: must fail closed within strict
                // candidate and full-stripe-check budgets on both foreground and heal paths.
                let mut four_swapped: Vec<Option<Bytes>> = target_shards.iter().cloned().map(Some).collect();
                for idx in [0, 3, 7, 13] {
                    four_swapped[idx] = Some(donor_shards[idx].clone());
                }
                let refs: Vec<Option<&[u8]>> = four_swapped.iter().map(Option::as_deref).collect();

                let mut fg_stats = LocalizationStats::default();
                let fg_err = erasure
                    .find_corrupt_shards_and_reconstruct_with_budget(
                        &refs,
                        shard_len,
                        MAX_LOCALIZE_CANDIDATES_FOREGROUND,
                        &mut fg_stats,
                    )
                    .expect_err("four swapped shards must fail closed on foreground budget");
                assert_eq!(fg_err.kind(), io::ErrorKind::InvalidData);
                assert_eq!(fg_stats.candidates_evaluated, 16, "foreground 12+4 must cap at tier 1");
                assert!(fg_stats.candidates_evaluated <= MAX_LOCALIZE_CANDIDATES_FOREGROUND);
                assert_eq!(
                    fg_stats.full_stripe_checks, 1,
                    "targeted mismatch-chunk probe must reject all wrong candidates without extra full-stripe checks"
                );

                let mut heal_stats = LocalizationStats::default();
                let heal_err = erasure
                    .find_corrupt_shards_and_reconstruct_with_budget(
                        &refs,
                        shard_len,
                        MAX_LOCALIZE_CANDIDATES_HEAL,
                        &mut heal_stats,
                    )
                    .expect_err("four swapped shards must fail closed on heal budget");
                assert_eq!(heal_err.kind(), io::ErrorKind::InvalidData);
                assert_eq!(
                    heal_stats.candidates_evaluated,
                    16 + 120,
                    "heal 12+4 must cap at tier 1+2 and never run the 560-subset tier 3"
                );
                assert!(heal_stats.candidates_evaluated <= MAX_LOCALIZE_CANDIDATES_HEAL);
                assert_eq!(
                    heal_stats.full_stripe_checks, 1,
                    "targeted mismatch-chunk probe must avoid full-stripe checks across all 136 rejected candidates"
                );

                // 2. Single swapped shard with matching 64-byte prefix: foreground localizes
                // in 16 candidates with only 2 full-stripe checks (initial + confirming match).
                let mut one_swapped: Vec<Option<Bytes>> = target_shards.iter().cloned().map(Some).collect();
                one_swapped[5] = Some(donor_shards[5].clone());
                let one_refs: Vec<Option<&[u8]>> = one_swapped.iter().map(Option::as_deref).collect();
                let mut one_stats = LocalizationStats::default();
                let (bad, _) = erasure
                    .find_corrupt_shards_and_reconstruct_with_budget(
                        &one_refs,
                        shard_len,
                        MAX_LOCALIZE_CANDIDATES_FOREGROUND,
                        &mut one_stats,
                    )
                    .expect("single swapped shard with matching 64-byte prefix must localize")
                    .expect("localization must identify swapped shard");
                assert_eq!(bad, vec![5]);
                assert_eq!(one_stats.candidates_evaluated, 16);
                assert_eq!(one_stats.full_stripe_checks, 2);

                // 3. Two swapped shards with matching 64-byte prefix: heal localizes cleanly,
                // while foreground stays strictly within its tighter budget.
                let mut two_swapped: Vec<Option<Bytes>> = target_shards.iter().cloned().map(Some).collect();
                two_swapped[2] = Some(donor_shards[2].clone());
                two_swapped[14] = Some(donor_shards[14].clone());
                let two_refs: Vec<Option<&[u8]>> = two_swapped.iter().map(Option::as_deref).collect();
                let mut two_heal_stats = LocalizationStats::default();
                let (bad, _) = erasure
                    .find_corrupt_shards_and_reconstruct_with_budget(
                        &two_refs,
                        shard_len,
                        MAX_LOCALIZE_CANDIDATES_HEAL,
                        &mut two_heal_stats,
                    )
                    .expect("two swapped shards with matching 64-byte prefix must localize on heal budget")
                    .expect("localization must identify both swapped shards");
                assert_eq!(bad, vec![2, 14]);
                assert_eq!(two_heal_stats.candidates_evaluated, 16 + 120);
                assert_eq!(two_heal_stats.full_stripe_checks, 2);

                let mut two_fg_stats = LocalizationStats::default();
                let two_fg_err = erasure
                    .find_corrupt_shards_and_reconstruct_with_budget(
                        &two_refs,
                        shard_len,
                        MAX_LOCALIZE_CANDIDATES_FOREGROUND,
                        &mut two_fg_stats,
                    )
                    .expect_err("two swapped shards on 12+4 must fail closed within foreground budget");
                assert_eq!(two_fg_err.kind(), io::ErrorKind::InvalidData);
                assert_eq!(two_fg_stats.candidates_evaluated, 16);
            }
        }
    }

    #[test]
    fn erasure_shard_size_and_range_offset_invariants_hold_on_boundaries() {
        for uses_legacy in [false, true] {
            for (data_shards, parity_shards, block_size) in [
                (1, 0, 1),
                (2, 2, 8),
                (4, 2, 1024 * 1024),
                (8, 8, 10 * 1024 * 1024),
                (12, 4, 10 * 1024 * 1024),
            ] {
                for total_length in [0, 1, block_size - 1, block_size, block_size + 1, block_size * 3 + 7] {
                    for (start_offset, len1, len2) in [
                        (0, 0, 0),
                        (0, 0, 1),
                        (0, 1, total_length),
                        (total_length, 0, 1),
                        (usize::MAX, 0, usize::MAX),
                    ] {
                        super::erasure_arithmetic_verification::assert_erasure_shard_range_invariants(
                            data_shards,
                            parity_shards,
                            block_size,
                            uses_legacy,
                            total_length,
                            start_offset,
                            len1,
                            len2,
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod erasure_arithmetic_verification {
    use super::*;

    #[allow(clippy::too_many_arguments)]
    pub(super) fn assert_erasure_shard_range_invariants(
        data_shards: usize,
        parity_shards: usize,
        block_size: usize,
        uses_legacy: bool,
        total_length: usize,
        start_offset: usize,
        length1: usize,
        length2: usize,
    ) {
        let erasure = Erasure {
            data_shards,
            parity_shards,
            encoder: None,
            legacy_encoder: None,
            block_size,
            uses_legacy,
            _id: Uuid::nil(),
        };

        assert!(erasure.has_valid_dimensions());
        assert_eq!(erasure.total_shard_count(), data_shards + parity_shards);

        let shard_size = erasure.shard_size();
        assert!(shard_size > 0);
        if uses_legacy {
            assert_eq!(shard_size % 2, 0);
        }
        assert!(shard_size.saturating_mul(data_shards) >= block_size);

        let layout = erasure.shard_layout();
        let full_shard_len = layout.shard_file_size_bytes(total_length);
        assert!(full_shard_len.saturating_mul(data_shards) >= total_length);
        assert_eq!(erasure.shard_file_size(total_length as i64), full_shard_len as i64);
        assert_eq!(erasure.shard_file_size(0), 0);
        assert_eq!(erasure.shard_file_size(-1), -1);

        let off1 = erasure.shard_file_offset(start_offset, length1, total_length);
        let off2 = erasure.shard_file_offset(start_offset, length2, total_length);
        assert!(off1 <= full_shard_len);
        assert!(off2 <= full_shard_len);
        if length1 <= length2 {
            assert!(off1 <= off2);
        }
        assert_eq!(erasure.shard_file_offset(0, 0, total_length), 0);
        if total_length > 0 && length1 > 0 && start_offset.saturating_add(length1) >= total_length {
            assert_eq!(off1, full_shard_len);
        }
    }
}

#[cfg(kani)]
mod kani_proofs {
    use super::{Erasure, ShardLayout, Uuid};

    fn arbitrary_layout() -> (ShardLayout, usize) {
        let data_shards: usize = kani::any();
        let block_size: usize = kani::any();
        let total: usize = kani::any();
        kani::assume(data_shards >= 1 && data_shards <= 16);
        kani::assume(block_size >= 1 && block_size <= 64 << 20);
        kani::assume(total <= 1usize << 40);
        (
            ShardLayout {
                data_shards,
                block_size,
                uses_legacy: kani::any(),
            },
            total,
        )
    }

    #[kani::proof]
    #[kani::solver(cvc5)]
    fn verify_shard_alignment_and_capacity() {
        let (layout, _) = arbitrary_layout();
        let shard = layout.shard_size();
        assert!(shard > 0);
        if layout.uses_legacy {
            assert!(shard % 2 == 0);
        }
        assert!(shard.saturating_mul(layout.data_shards) >= layout.block_size);
    }

    #[kani::proof]
    #[kani::solver(cvc5)]
    fn verify_shard_file_size_conversion() {
        let (layout, total) = arbitrary_layout();
        let full = layout.shard_file_size_bytes(total);
        assert!(layout.shard_file_size(total as i64) == full as i64);
        assert!(layout.shard_file_size(0) == 0);
        assert!(layout.shard_file_size(-1) == -1);
    }

    #[kani::proof]
    #[kani::solver(cvc5)]
    fn verify_erasure_shard_file_offset_and_size_bounds() {
        let (layout, total) = arbitrary_layout();
        let start = kani::any::<usize>();
        let len = kani::any::<usize>();
        let full = layout.shard_file_size_bytes(total);
        let offset = layout.shard_file_offset(start, len, total);
        assert!(offset <= full);
    }

    #[kani::proof]
    #[kani::solver(cvc5)]
    fn verify_shard_file_offset_at_boundaries() {
        let (layout, total) = arbitrary_layout();
        let start = kani::any::<usize>();
        let len = kani::any::<usize>();
        let full = layout.shard_file_size_bytes(total);
        let offset = layout.shard_file_offset(start, len, total);
        assert!(layout.shard_file_offset(0, 0, total) == 0);
        if total > 0 && len > 0 && start.saturating_add(len) >= total {
            assert!(offset == full);
        }
    }

    #[kani::proof]
    #[kani::solver(cvc5)]
    fn verify_shard_file_offset_monotonicity() {
        let (layout, total) = arbitrary_layout();
        let start = kani::any::<usize>();
        let l1 = kani::any::<usize>();
        let l2 = kani::any::<usize>();
        kani::assume(l1 <= l2);
        assert!(layout.shard_file_offset(start, l1, total) <= layout.shard_file_offset(start, l2, total));
    }

    #[kani::proof]
    #[kani::solver(cvc5)]
    fn verify_shard_file_covers_every_block() {
        let (mut layout, total) = arbitrary_layout();
        layout.uses_legacy = false;
        let data = layout.data_shards as u128;
        let whole = (total / layout.block_size) as u128;
        let last = layout.shard_size_for(total % layout.block_size);
        // Factor by stripe to prove coverage without relying on saturating arithmetic.
        let covered = whole * (layout.shard_size() as u128 * data) + last as u128 * data;
        assert!(covered >= total as u128);
        assert!(layout.shard_file_size_bytes(total) as u128 * data == covered);
    }

    #[kani::proof]
    #[kani::solver(cvc5)]
    fn verify_legacy_shard_padding_does_not_reduce_capacity() {
        let (mut layout, total) = arbitrary_layout();
        layout.uses_legacy = true;
        let full = layout.shard_file_size_bytes(total);
        layout.uses_legacy = false;
        assert!(full >= layout.shard_file_size_bytes(total));
    }

    // The real encoder contains recursive types. Prove which values reach the
    // arithmetic here, then verify the layout independently of the codec.
    #[kani::proof]
    fn verify_erasure_layout() {
        let (layout, _) = arbitrary_layout();
        let data_shards = layout.data_shards;
        let parity_shards: usize = kani::any();
        kani::assume(parity_shards <= data_shards && data_shards + parity_shards <= 16);
        let erasure = Erasure {
            data_shards,
            parity_shards,
            encoder: None,
            legacy_encoder: None,
            block_size: layout.block_size,
            uses_legacy: layout.uses_legacy,
            _id: Uuid::nil(),
        };
        assert!(erasure.has_valid_dimensions());
        assert_eq!(erasure.total_shard_count(), data_shards + parity_shards);
        let actual = erasure.shard_layout();
        assert_eq!(actual.data_shards, layout.data_shards);
        assert_eq!(actual.block_size, layout.block_size);
        assert_eq!(actual.uses_legacy, layout.uses_legacy);
    }
}
