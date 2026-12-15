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

use crate::erasure::codec::buffer_pool::ec_vec_pool;
use crate::erasure::codec::shard_buf::ShardBuf;
use rustfs_rio::buffer_pool::ShardedBufferPool;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RustfsCodecDecodeWorkspace {
    shard_len: usize,
}

impl RustfsCodecDecodeWorkspace {
    #[inline]
    pub(crate) fn new(shard_len: usize) -> Self {
        Self { shard_len }
    }

    #[inline]
    #[allow(dead_code, reason = "workspace width asserted by decode_reader tests (backlog#1823)")]
    pub(crate) fn shard_len(&self) -> usize {
        self.shard_len
    }
}

/// Buffers kept per shard slot. Depth-1 stripe prefetch reads stripe N+1 while
/// stripe N is still being emitted, so a slot needs two generations in flight;
/// with one, every prefetched read allocated (and page-faulted) a fresh shard
/// buffer and the previous one was dropped on `put`, which at 4 MiB shards
/// cost more than the overlap saved.
const BUFFERS_PER_SLOT: usize = 2;

pub(crate) struct ShardBufferPool {
    buffers: Vec<Vec<ShardBuf>>,
    pool: &'static ShardedBufferPool<Vec<u8>>,
}

impl std::fmt::Debug for ShardBufferPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardBufferPool")
            .field("buffers", &self.buffers)
            .finish_non_exhaustive()
    }
}

impl Default for ShardBufferPool {
    fn default() -> Self {
        Self::new(0)
    }
}

impl ShardBufferPool {
    #[inline]
    pub(crate) fn new(slot_count: usize) -> Self {
        Self::with_pool(slot_count, ec_vec_pool())
    }

    #[inline]
    pub(crate) fn with_pool(slot_count: usize, pool: &'static ShardedBufferPool<Vec<u8>>) -> Self {
        let mut buffers = Vec::with_capacity(slot_count);
        buffers.resize_with(slot_count, Vec::new);
        Self { buffers, pool }
    }

    #[inline]
    pub(crate) fn ensure_slots(&mut self, slot_count: usize) {
        if self.buffers.len() < slot_count {
            self.buffers.resize_with(slot_count, Vec::new);
        }
    }

    /// An **empty** buffer with room for at least `len` bytes. The caller fills it
    /// by appending (see `BitrotReader::read_appending`), so the pool never has to
    /// initialize the bytes it hands out.
    ///
    /// Zeroing here was pure waste: `read_appending` overwrites every byte it
    /// returns, and a short read is an error rather than a partial buffer, so no
    /// caller ever observes a byte the reader did not write. At 1 MiB shards the
    /// `resize(len, 0)` was ~4.8% of GET CPU (rustfs/backlog#1159) — a buffer pool
    /// exists to reuse an allocation, and memsetting it gives that saving straight
    /// back.
    #[inline]
    pub(crate) fn take(&mut self, index: usize, len: usize) -> ShardBuf {
        self.ensure_slots(index + 1);
        let pool = self.pool;
        let mut buf = self.buffers[index]
            .pop()
            .unwrap_or_else(|| ShardBuf::with_capacity_in_pool(len, pool));
        buf.clear();
        if buf.capacity() < len {
            buf.reserve_exact(len - buf.len());
        }
        buf
    }

    #[inline]
    /// Returns `buf` to the slot; beyond `BUFFERS_PER_SLOT` the smallest
    /// buffer is recycled to the cross-request shard pool so a slot never
    /// holds more than two generations.
    pub(crate) fn put(&mut self, index: usize, mut buf: ShardBuf) {
        // Recycle the allocation without pinning a frame and its read budget.
        buf.clear();
        self.ensure_slots(index + 1);
        let pool = self.pool;
        let slot = &mut self.buffers[index];
        slot.push(buf);
        if slot.len() > BUFFERS_PER_SLOT {
            let smallest = slot
                .iter()
                .enumerate()
                .min_by_key(|(_, buf)| buf.capacity())
                .map(|(i, _)| i)
                .unwrap_or(0);
            if let Some(vec) = slot.swap_remove(smallest).into_recyclable_heap_vec() {
                pool.checkin(vec);
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn stored_allocation(&self, index: usize) -> Option<(*const u8, usize)> {
        self.buffers
            .get(index)
            .and_then(|slot| slot.last().map(|buf| (buf.as_ptr(), buf.capacity())))
    }

    #[cfg(test)]
    fn stored_capacity(&self, index: usize) -> Option<usize> {
        self.buffers.get(index).and_then(|slot| slot.last().map(ShardBuf::capacity))
    }
}

impl Drop for ShardBufferPool {
    fn drop(&mut self) {
        for mut slot in self.buffers.drain(..) {
            for buf in slot.drain(..) {
                if let Some(vec) = buf.into_recyclable_heap_vec() {
                    self.pool.checkin(vec);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slot_keeps_two_generations_for_prefetch() {
        let mut pool = ShardBufferPool::new(1);
        let first = pool.take(0, 16);
        let second = pool.take(0, 16); // prefetch takes before the first is returned
        let (first_ptr, second_ptr) = (first.as_ptr(), second.as_ptr());
        pool.put(0, first);
        pool.put(0, second);
        let a = pool.take(0, 16);
        let b = pool.take(0, 16);
        let got = [a.as_ptr(), b.as_ptr()];
        assert!(got.contains(&first_ptr) && got.contains(&second_ptr), "both generations are reused");
        pool.put(0, a);
        pool.put(0, b);
        pool.put(0, ShardBuf::with_heap_capacity(64));
        assert_eq!(pool.buffers[0].len(), BUFFERS_PER_SLOT, "a third buffer evicts one");
        assert!(pool.buffers[0].iter().any(|buf| buf.capacity() >= 64), "the larger buffer is kept");
    }

    /// `take` hands out capacity, never length: the caller appends every byte it
    /// will read back. Reusing a slot must keep the allocation and must not memset
    /// it (rustfs/backlog#1159).
    #[test]
    fn shard_buffer_pool_reuses_the_allocation_and_never_zeroes_it() {
        let mut pool = ShardBufferPool::new(2);
        let mut buf = pool.take(1, 16);
        assert_eq!(buf.len(), 0, "take yields an empty buffer; the caller appends");
        assert!(buf.capacity() >= 16);
        buf.extend_from_slice(&[42u8; 16]);
        let capacity = buf.capacity();
        let ptr = buf.as_ptr();

        pool.put(1, buf);
        assert_eq!(pool.stored_capacity(1), Some(capacity));

        let reused = pool.take(1, 8);
        assert_eq!(reused.len(), 0);
        assert!(reused.capacity() >= capacity, "the allocation must be reused, not reallocated");
        assert_eq!(reused.as_ptr(), ptr, "same allocation");
    }

    #[test]
    fn recycling_releases_the_shared_frame_but_keeps_the_buffer() {
        let frame = bytes::Bytes::from(vec![42; 64]);
        let mut pool = ShardBufferPool::new(1);
        let mut buf = ShardBuf::with_heap_capacity(frame.len());
        let scratch = buf.as_ptr();
        buf.append_verified(frame.clone());
        assert!(!frame.is_unique());
        pool.put(0, buf);
        assert!(frame.is_unique(), "the pool retained the underlying file read");
        let recycled = pool.take(0, frame.len());
        assert!(recycled.is_empty());
        assert_eq!(recycled.as_ptr(), scratch);
    }

    #[test]
    fn shard_buffer_pool_grows_for_sparse_slot_indexes() {
        let mut pool = ShardBufferPool::new(0);
        let buf = pool.take(3, 4);

        assert_eq!(buf.len(), 0);
        assert!(buf.capacity() >= 4);
        assert_eq!(pool.buffers.len(), 4);
    }

    #[test]
    fn workspace_reports_shard_len_and_pool_reserves_when_reused_slot_is_too_small() {
        let workspace = RustfsCodecDecodeWorkspace::new(37);
        assert_eq!(workspace.shard_len(), 37);

        let mut pool = ShardBufferPool::new(1);
        pool.put(0, ShardBuf::with_heap_capacity(2));
        let grown = pool.take(0, 8);

        assert_eq!(grown.len(), 0);
        assert!(grown.capacity() >= 8, "a too-small reused slot must grow to the requested capacity");
    }

    #[test]
    fn dropping_shard_buffer_pool_recycles_page_sized_heap_buffers_across_requests() {
        use std::sync::LazyLock;

        static TEST_POOL: LazyLock<ShardedBufferPool<Vec<u8>>> =
            LazyLock::new(|| ShardedBufferPool::new(4096, 1024 * 1024, 4, 2 * 1024 * 1024));

        let mut first_pool = ShardBufferPool::with_pool(1, &TEST_POOL);
        let mut buf = first_pool.take(0, 65_536);
        buf.extend_from_slice(&[0x7Cu8; 16_384]);
        let original_cap = buf.capacity();
        let original_ptr = buf.as_slice().as_ptr();
        first_pool.put(0, buf);
        assert_eq!(TEST_POOL.retained_bytes(), 0);
        drop(first_pool);
        assert_eq!(
            TEST_POOL.retained_bytes(),
            original_cap,
            "dropping ShardBufferPool must return heap slabs to its backing ShardedBufferPool"
        );

        let mut second_pool = ShardBufferPool::with_pool(1, &TEST_POOL);
        let recycled = second_pool.take(0, 65_536);
        assert_eq!(recycled.len(), 0);
        assert_eq!(recycled.capacity(), original_cap);
        assert_eq!(
            recycled.as_slice().as_ptr(),
            original_ptr,
            "second ShardBufferPool must reuse the exact slab returned on drop"
        );
        assert_eq!(TEST_POOL.retained_bytes(), 0);
        let frame = bytes::Bytes::from(vec![0x5Au8; 1024]);
        let mut recycled = recycled;
        recycled.append_verified(frame.clone());
        assert!(!frame.is_unique());
        let raw_vec = recycled
            .into_recyclable_heap_vec()
            .expect("heap shard must yield its recyclable scratch Vec");
        assert!(
            frame.is_unique(),
            "into_recyclable_heap_vec must drop attached verified frames without copying"
        );
        assert!(raw_vec.is_empty());
        assert_eq!(raw_vec.as_ptr(), original_ptr);
        TEST_POOL.checkin(raw_vec);
    }
}
