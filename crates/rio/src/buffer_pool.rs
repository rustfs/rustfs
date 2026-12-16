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

//! Sharded, bounded buffer pools shared across foreground and internode IO paths.
//!
//! Allocations above `mimalloc`'s large-object threshold (`>= 512 KiB`, such as
//! `1 MiB` stream/HTTP buffers and `1.33 MiB` EC-expanded encode buffers) and
//! page-sized shard buffers (`4 KiB..=2 MiB`) otherwise churn OS segment slices
//! and incur `MADV_DONTNEED` minor page faults across requests.
//!
//! Process-wide static instances keep strict per-shard entry and byte caps:
//! - `EC_VEC_POOL` (`rustfs-ecstore`): 16 shards × 4 MiB = 64 MiB max
//! - `EC_BYTES_MUT_POOL` (`rustfs-ecstore`): 16 shards × ~4 MiB (`4 MiB + 4 KiB`) = ~64.06 MiB max
//! - `HTTP_WRITER_BUFFER_POOL` (`rustfs-rio`): 16 shards × 2 MiB = 32 MiB max
//! - `PUT_FILE_STAGING_BUFFER_POOL` (`rustfs`): 16 shards × 2 MiB = 32 MiB max
//! - `GET_STREAM_BUFFER_POOL` (`rustfs`): 16 shards × 2 MiB = 32 MiB max
//!
//! Aggregate worst-case idle retention across all five pools is ~224.06 MiB, and
//! [`ShardedBufferPool::retained_bytes`] / [`ShardedBufferPool::retained_entries`]
//! report exact live retention for diagnostics and tests.

use bytes::{Bytes, BytesMut};
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

pub const SHARDED_POOL_SHARDS: usize = 16;
const PAGE_ALIGN_MASK: usize = 4096 - 1;
const SMALL_REUSE_CEILING_BYTES: usize = 64 * 1024;

#[inline]
fn round_up_page_capacity(min_capacity: usize, min_pooled_capacity: usize) -> usize {
    if min_capacity < min_pooled_capacity {
        return min_capacity;
    }
    min_capacity
        .checked_add(PAGE_ALIGN_MASK)
        .map_or(min_capacity, |rounded| rounded & !PAGE_ALIGN_MASK)
}

/// Bounds oversized pool handouts so a small checkout (for example a 4 KiB
/// read) never pins a multi-megabyte buffer or cannibalizes large-stripe slabs.
#[inline]
pub fn max_reusable_capacity(min_capacity: usize, max_capacity: usize) -> usize {
    min_capacity
        .saturating_mul(2)
        .max(SMALL_REUSE_CEILING_BYTES)
        .min(max_capacity)
        .max(min_capacity)
}

#[inline]
fn current_thread_shard() -> usize {
    static NEXT_THREAD_SHARD: AtomicUsize = AtomicUsize::new(0);
    thread_local! {
        static THREAD_SHARD: usize = NEXT_THREAD_SHARD.fetch_add(1, Ordering::Relaxed) & (SHARDED_POOL_SHARDS - 1);
    }
    THREAD_SHARD.try_with(|&idx| idx).unwrap_or(0)
}

/// Trait implemented by contiguous owned byte buffers managed by [`ShardedBufferPool`].
pub trait PooledBuffer: AsRef<[u8]> + Send + 'static {
    fn alloc_with_capacity(capacity: usize) -> Self;
    fn buf_capacity(&self) -> usize;
    fn is_buf_empty(&self) -> bool;
    fn clear_buf(&mut self);
    fn into_unpooled_bytes(self) -> Bytes;
}

impl PooledBuffer for Vec<u8> {
    #[inline]
    fn alloc_with_capacity(capacity: usize) -> Self {
        Vec::with_capacity(capacity)
    }

    #[inline]
    fn buf_capacity(&self) -> usize {
        self.capacity()
    }

    #[inline]
    fn is_buf_empty(&self) -> bool {
        self.is_empty()
    }

    #[inline]
    fn clear_buf(&mut self) {
        self.clear();
    }

    #[inline]
    fn into_unpooled_bytes(self) -> Bytes {
        Bytes::from(self)
    }
}

impl PooledBuffer for BytesMut {
    #[inline]
    fn alloc_with_capacity(capacity: usize) -> Self {
        BytesMut::with_capacity(capacity)
    }

    #[inline]
    fn buf_capacity(&self) -> usize {
        self.capacity()
    }

    #[inline]
    fn is_buf_empty(&self) -> bool {
        self.is_empty()
    }

    #[inline]
    fn clear_buf(&mut self) {
        self.clear();
    }

    #[inline]
    fn into_unpooled_bytes(self) -> Bytes {
        self.freeze()
    }
}

struct ShardState<T> {
    entries: Vec<T>,
    total_bytes: usize,
}

#[repr(align(64))]
struct PoolShard<T> {
    count: AtomicUsize,
    bytes: AtomicUsize,
    state: Mutex<ShardState<T>>,
}

impl<T> PoolShard<T> {
    fn new(max_entries: usize) -> Self {
        Self {
            count: AtomicUsize::new(0),
            bytes: AtomicUsize::new(0),
            state: Mutex::new(ShardState {
                entries: Vec::with_capacity(max_entries),
                total_bytes: 0,
            }),
        }
    }
}

/// Cache-line-sharded bounded pool of reusable buffers.
pub struct ShardedBufferPool<T> {
    shards: [PoolShard<T>; SHARDED_POOL_SHARDS],
    min_capacity: usize,
    max_capacity: usize,
    max_per_shard: usize,
    max_bytes_per_shard: usize,
}

impl<T: PooledBuffer> ShardedBufferPool<T> {
    pub fn new(min_capacity: usize, max_capacity: usize, max_per_shard: usize, max_bytes_per_shard: usize) -> Self {
        Self {
            shards: std::array::from_fn(|_| PoolShard::new(max_per_shard)),
            min_capacity,
            max_capacity,
            max_per_shard,
            max_bytes_per_shard,
        }
    }

    #[inline]
    pub fn min_capacity(&self) -> usize {
        self.min_capacity
    }

    #[inline]
    pub fn max_capacity(&self) -> usize {
        self.max_capacity
    }

    /// Approximate total bytes currently parked across all shards.
    pub fn retained_bytes(&self) -> usize {
        self.shards
            .iter()
            .fold(0usize, |acc, shard| acc.saturating_add(shard.bytes.load(Ordering::Acquire)))
    }

    /// Approximate total buffers currently parked across all shards.
    pub fn retained_entries(&self) -> usize {
        self.shards
            .iter()
            .fold(0usize, |acc, shard| acc.saturating_add(shard.count.load(Ordering::Acquire)))
    }

    fn try_take_from_shard(&self, shard_idx: usize, min_capacity: usize, max_reusable: usize) -> Option<T> {
        let shard = &self.shards[shard_idx];
        if shard.count.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let mut state = shard.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let best_idx = state
            .entries
            .iter()
            .enumerate()
            .filter(|(_, buf)| {
                let cap = buf.buf_capacity();
                cap >= min_capacity && cap <= max_reusable
            })
            .min_by_key(|(_, buf)| buf.buf_capacity())
            .map(|(idx, _)| idx)?;
        let buf = state.entries.swap_remove(best_idx);
        state.total_bytes = state.total_bytes.saturating_sub(buf.buf_capacity());
        shard.bytes.store(state.total_bytes, Ordering::Release);
        shard.count.store(state.entries.len(), Ordering::Release);
        Some(buf)
    }

    pub fn checkout(&self, min_capacity: usize) -> T {
        if min_capacity < self.min_capacity || min_capacity > self.max_capacity {
            return T::alloc_with_capacity(min_capacity);
        }
        let max_reusable = max_reusable_capacity(min_capacity, self.max_capacity);
        let home = current_thread_shard();
        if let Some(buf) = self.try_take_from_shard(home, min_capacity, max_reusable) {
            return buf;
        }
        for offset in 1..SHARDED_POOL_SHARDS {
            let idx = (home + offset) & (SHARDED_POOL_SHARDS - 1);
            if let Some(buf) = self.try_take_from_shard(idx, min_capacity, max_reusable) {
                return buf;
            }
        }
        let alloc_cap = round_up_page_capacity(min_capacity, self.min_capacity)
            .min(self.max_capacity)
            .max(min_capacity);
        T::alloc_with_capacity(alloc_cap)
    }

    pub fn try_insert_into_shard(&self, shard_idx: usize, buf: T, allow_evict: bool) -> Result<(), T> {
        let cap = buf.buf_capacity();
        if cap < self.min_capacity || cap > self.max_capacity || cap > self.max_bytes_per_shard || self.max_per_shard == 0 {
            return Err(buf);
        }
        let shard = &self.shards[shard_idx & (SHARDED_POOL_SHARDS - 1)];
        let mut state = shard.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.entries.len() < self.max_per_shard && state.total_bytes.saturating_add(cap) <= self.max_bytes_per_shard {
            state.total_bytes += cap;
            state.entries.push(buf);
            shard.bytes.store(state.total_bytes, Ordering::Release);
            shard.count.store(state.entries.len(), Ordering::Release);
            return Ok(());
        }
        if !allow_evict {
            return Err(buf);
        }
        // Pre-verify that evicting strictly-smaller buffers can fit `buf` before
        // removing any entry so failed inserts never discard useful cached slabs
        // or leave `shard.count` stale.
        let mut kept_len = 0usize;
        let mut kept_bytes = 0usize;
        for entry in &state.entries {
            let entry_cap = entry.buf_capacity();
            if entry_cap >= cap {
                kept_len += 1;
                kept_bytes = kept_bytes.saturating_add(entry_cap);
            }
        }
        if kept_len >= self.max_per_shard || kept_bytes.saturating_add(cap) > self.max_bytes_per_shard {
            return Err(buf);
        }
        while (state.entries.len() >= self.max_per_shard || state.total_bytes.saturating_add(cap) > self.max_bytes_per_shard)
            && let Some(smallest_idx) = state
                .entries
                .iter()
                .enumerate()
                .filter(|(_, entry)| entry.buf_capacity() < cap)
                .min_by_key(|(_, entry)| entry.buf_capacity())
                .map(|(idx, _)| idx)
        {
            let evicted = state.entries.swap_remove(smallest_idx);
            state.total_bytes = state.total_bytes.saturating_sub(evicted.buf_capacity());
        }
        state.total_bytes += cap;
        state.entries.push(buf);
        shard.bytes.store(state.total_bytes, Ordering::Release);
        shard.count.store(state.entries.len(), Ordering::Release);
        Ok(())
    }

    pub fn checkin(&self, mut buf: T) {
        let cap = buf.buf_capacity();
        if cap < self.min_capacity || cap > self.max_capacity {
            return;
        }
        buf.clear_buf();
        if buf.buf_capacity() < self.min_capacity {
            return;
        }
        let home = current_thread_shard();
        let Err(buf) = self.try_insert_into_shard(home, buf, false) else {
            return;
        };
        let neighbor = (home + 1) & (SHARDED_POOL_SHARDS - 1);
        let Err(buf) = self.try_insert_into_shard(neighbor, buf, false) else {
            return;
        };
        let _ = self.try_insert_into_shard(home, buf, true);
    }

    /// Converts an unsplit (`offset == 0`) filled buffer into `Bytes`, returning
    /// its full backing allocation to `self` once the last `Bytes` slice drops.
    #[inline]
    pub fn into_pooled_bytes(&'static self, buf: T) -> Bytes {
        if buf.is_buf_empty() {
            self.checkin(buf);
            return Bytes::new();
        }
        let cap = buf.buf_capacity();
        if cap < self.min_capacity || cap > self.max_capacity {
            return buf.into_unpooled_bytes();
        }
        Bytes::from_owner(PooledBufferOwner {
            pool: self,
            buf: Some(buf),
        })
    }
}

struct PooledBufferOwner<'a, T: PooledBuffer> {
    pool: &'a ShardedBufferPool<T>,
    buf: Option<T>,
}

impl<T: PooledBuffer> AsRef<[u8]> for PooledBufferOwner<'_, T> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.buf.as_ref().map_or(&[], AsRef::as_ref)
    }
}

impl<T: PooledBuffer> Drop for PooledBufferOwner<'_, T> {
    fn drop(&mut self) {
        if let Some(buf) = self.buf.take() {
            self.pool.checkin(buf);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::LazyLock;

    #[test]
    fn checkout_steals_across_shards_and_tracks_retained_bytes() {
        let pool: ShardedBufferPool<Vec<u8>> = ShardedBufferPool::new(4096, 2 * 1024 * 1024, 4, 4 * 1024 * 1024);
        let mut buf = pool.checkout(87_382);
        assert!(buf.capacity() >= 87_382);
        buf.extend_from_slice(&[0x5Au8; 128]);
        let ptr = buf.as_ptr();
        let cap = buf.capacity();

        let other_shard = (current_thread_shard() + 7) & (SHARDED_POOL_SHARDS - 1);
        buf.clear();
        assert!(pool.try_insert_into_shard(other_shard, buf, false).is_ok());
        assert_eq!(pool.retained_entries(), 1);
        assert_eq!(pool.retained_bytes(), cap);

        let reused = pool.checkout(87_382);
        assert_eq!(reused.len(), 0);
        assert_eq!(reused.capacity(), cap);
        assert_eq!(reused.as_ptr(), ptr);
        assert_eq!(pool.retained_entries(), 0);
        assert_eq!(pool.retained_bytes(), 0);
    }

    #[test]
    fn checkout_does_not_hand_oversized_megabyte_slab_to_small_request() {
        let pool: ShardedBufferPool<Vec<u8>> = ShardedBufferPool::new(4096, 2 * 1024 * 1024, 4, 4 * 1024 * 1024);
        let large = Vec::with_capacity(1024 * 1024);
        let large_ptr = large.as_ptr();
        pool.checkin(large);
        assert_eq!(pool.retained_bytes(), 1024 * 1024);

        // A 4 KiB request must allocate a page-sized buffer rather than pinning
        // the 1 MiB slab (512x larger than requested).
        let small = pool.checkout(4096);
        assert_ne!(small.as_ptr(), large_ptr);
        assert!(small.capacity() <= SMALL_REUSE_CEILING_BYTES);
        assert_eq!(pool.retained_bytes(), 1024 * 1024);

        // A 768 KiB request is within 2x of 1 MiB and must reuse the exact slab.
        let matched = pool.checkout(768 * 1024);
        assert_eq!(matched.as_ptr(), large_ptr);
        assert_eq!(pool.retained_bytes(), 0);
    }

    #[test]
    fn eviction_is_non_destructive_when_strictly_smaller_entries_cannot_fit_insert() {
        // Shard holds 1 MiB + 3 MiB under a 4 MiB byte cap. Inserting 2 MiB cannot
        // succeed without evicting the 3 MiB buffer (>= 2 MiB), so the 1 MiB buffer
        // and shard entry count must remain intact.
        let pool: ShardedBufferPool<BytesMut> = ShardedBufferPool::new(4096, 4 * 1024 * 1024, 4, 4 * 1024 * 1024);
        let b1 = BytesMut::with_capacity(1024 * 1024);
        let b1_ptr = b1.as_ptr();
        let b3 = BytesMut::with_capacity(3 * 1024 * 1024);
        let b3_ptr = b3.as_ptr();
        assert!(pool.try_insert_into_shard(0, b1, false).is_ok());
        assert!(pool.try_insert_into_shard(0, b3, false).is_ok());
        assert_eq!(pool.retained_entries(), 2);
        assert_eq!(pool.retained_bytes(), 4 * 1024 * 1024);

        let b2 = BytesMut::with_capacity(2 * 1024 * 1024);
        assert!(pool.try_insert_into_shard(0, b2, true).is_err());
        assert_eq!(pool.retained_entries(), 2);
        assert_eq!(pool.retained_bytes(), 4 * 1024 * 1024);

        // Inserting a 3.5 MiB buffer CAN succeed by evicting only smaller entries (1 MiB + 3 MiB).
        let b3_5 = BytesMut::with_capacity(3_584 * 1024);
        let b3_5_ptr = b3_5.as_ptr();
        let _ = (b1_ptr, b3_ptr);
        assert!(pool.try_insert_into_shard(0, b3_5, true).is_ok());
        assert_eq!(pool.retained_entries(), 1);
        assert_eq!(pool.retained_bytes(), 3_584 * 1024);
        let out = pool.checkout(3_584 * 1024);
        assert_eq!(out.as_ptr(), b3_5_ptr);
    }

    #[test]
    fn into_pooled_bytes_returns_exact_allocation_only_after_last_slice_drops() {
        static TEST_POOL: LazyLock<ShardedBufferPool<BytesMut>> =
            LazyLock::new(|| ShardedBufferPool::new(4096, 1024 * 1024, 2, 2 * 1024 * 1024));

        let mut buf = BytesMut::with_capacity(131_072);
        let original_cap = buf.capacity();
        let original_ptr = buf.as_ptr();
        buf.extend_from_slice(&[0xA5u8; 65_536]);

        let shared = TEST_POOL.into_pooled_bytes(buf);
        assert_eq!(TEST_POOL.retained_bytes(), 0);
        let s1 = shared.slice(0..32_768);
        let s2 = shared.slice(32_768..65_536);
        drop(shared);
        drop(s1);
        assert_eq!(TEST_POOL.retained_bytes(), 0, "backing slab must stay live while s2 survives");
        drop(s2);
        assert_eq!(TEST_POOL.retained_bytes(), original_cap);
        assert_eq!(TEST_POOL.retained_entries(), 1);

        let reclaimed = TEST_POOL.checkout(131_072);
        assert_eq!(reclaimed.len(), 0);
        assert_eq!(reclaimed.capacity(), original_cap);
        assert_eq!(reclaimed.as_ptr(), original_ptr);
        assert_eq!(TEST_POOL.retained_bytes(), 0);
    }
}
