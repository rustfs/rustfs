//! Sharded, bounded buffer pools for erasure encode, decode, and shard reads.
//!
//! Backed by [`rustfs_rio::buffer_pool::ShardedBufferPool`] so foreground encode,
//! decode, and unbudgeted local shard reads reuse already-faulted pages across
//! requests with zero wire-format or on-disk changes.

use bytes::{BufMut, Bytes, BytesMut};
#[cfg(test)]
use parking_lot::Mutex;
use rustfs_rio::buffer_pool::ShardedBufferPool;

/// Buffers smaller than one 4 KiB page already stay in `mimalloc`'s thread-local
/// small bins without OS page-purge churn.
pub(crate) const MIN_POOLED_CAPACITY: usize = 4 * 1024;

/// Maximum capacity of a single pooled `Vec<u8>` (~2 MiB + 1 page slack).
pub(crate) const MAX_POOLED_VEC_CAPACITY: usize = 2 * 1024 * 1024 + 4096;
const MAX_VEC_BUFFERS_PER_SHARD: usize = 8;
const MAX_VEC_BYTES_PER_SHARD: usize = 4 * 1024 * 1024;

/// Maximum capacity of a single pooled `BytesMut` (~4 MiB + 1 page slack).
pub(crate) const MAX_POOLED_BYTES_MUT_CAPACITY: usize = 4 * 1024 * 1024 + 4096;
const MAX_BYTES_MUT_BUFFERS_PER_SHARD: usize = 4;
const MAX_BYTES_MUT_BYTES_PER_SHARD: usize = MAX_POOLED_BYTES_MUT_CAPACITY;

/// A thread-safe pool of reusable `Vec<u8>` buffers retained for unit tests.
#[cfg(test)]
pub(crate) struct BufferPool {
    buckets: Mutex<Vec<Vec<Vec<u8>>>>,
    max_per_bucket: usize,
}

#[cfg(test)]
impl BufferPool {
    pub(crate) fn with_limits(max_per_bucket: usize) -> Self {
        let buckets = (0..32).map(|_| Vec::new()).collect();
        Self {
            buckets: Mutex::new(buckets),
            max_per_bucket,
        }
    }

    pub(crate) fn get(&self, min_capacity: usize) -> Vec<u8> {
        let bucket = self.bucket_for_capacity(min_capacity);
        let mut buckets = self.buckets.lock();
        if let Some(buf) = buckets[bucket].pop() {
            return buf;
        }
        drop(buckets);
        Vec::with_capacity(min_capacity.next_power_of_two().max(min_capacity))
    }

    pub(crate) fn put(&self, mut buf: Vec<u8>) {
        if buf.capacity() == 0 {
            return;
        }
        let bucket = self.bucket_for_capacity(buf.capacity());
        buf.clear();
        let mut buckets = self.buckets.lock();
        if buckets[bucket].len() < self.max_per_bucket {
            buckets[bucket].push(buf);
        }
    }

    fn bucket_for_capacity(&self, capacity: usize) -> usize {
        if capacity == 0 {
            return 0;
        }
        let rounded = capacity.next_power_of_two();
        (usize::BITS - rounded.leading_zeros() - 1) as usize
    }
}

static EC_VEC_POOL: std::sync::LazyLock<ShardedBufferPool<Vec<u8>>> = std::sync::LazyLock::new(|| {
    ShardedBufferPool::new(
        MIN_POOLED_CAPACITY,
        MAX_POOLED_VEC_CAPACITY,
        MAX_VEC_BUFFERS_PER_SHARD,
        MAX_VEC_BYTES_PER_SHARD,
    )
});

static EC_BYTES_MUT_POOL: std::sync::LazyLock<ShardedBufferPool<BytesMut>> = std::sync::LazyLock::new(|| {
    ShardedBufferPool::new(
        MIN_POOLED_CAPACITY,
        MAX_POOLED_BYTES_MUT_CAPACITY,
        MAX_BYTES_MUT_BUFFERS_PER_SHARD,
        MAX_BYTES_MUT_BYTES_PER_SHARD,
    )
});

#[inline]
pub(crate) fn ec_vec_pool() -> &'static ShardedBufferPool<Vec<u8>> {
    &EC_VEC_POOL
}

#[inline]
pub(crate) fn checkout_ec_vec(min_capacity: usize) -> Vec<u8> {
    EC_VEC_POOL.checkout(min_capacity)
}

#[inline]
pub(crate) fn return_ec_vec(buf: Vec<u8>) {
    EC_VEC_POOL.checkin(buf);
}

#[inline]
pub(crate) fn get_ec_buffer(min_capacity: usize) -> Vec<u8> {
    checkout_ec_vec(min_capacity)
}

#[inline]
pub(crate) fn return_ec_buffer(buf: Vec<u8>) {
    return_ec_vec(buf);
}

/// Unsplit (`offset == 0`) `BytesMut` checked out from `EC_BYTES_MUT_POOL`.
///
/// Wrapping the buffer prevents `.split()` / `.split_to()` / `.split_off()` and
/// guarantees that [`freeze_pooled_encode_bytes_mut`] only recycles allocations
/// whose `capacity()` equals their full backing slab, never caller-supplied split
/// tails passed to `Erasure::encode_data_bytes_mut`.
pub(crate) struct PooledEncodeBytesMut(BytesMut);

impl PooledEncodeBytesMut {
    #[inline]
    pub(crate) fn empty() -> Self {
        Self(BytesMut::new())
    }

    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    #[inline]
    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.0
    }

    #[inline]
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.0
    }

    #[inline]
    pub(crate) fn as_buf_mut(&mut self) -> impl BufMut + '_ {
        &mut self.0
    }

    #[inline]
    pub(crate) fn extend_from_slice(&mut self, src: &[u8]) {
        self.0.extend_from_slice(src);
    }

    #[inline]
    pub(crate) fn truncate(&mut self, len: usize) {
        self.0.truncate(len);
    }

    #[inline]
    pub(crate) fn resize(&mut self, new_len: usize, value: u8) {
        self.0.resize(new_len, value);
    }
}

#[inline]
pub(crate) fn checkout_encode_bytes_mut(min_capacity: usize) -> PooledEncodeBytesMut {
    PooledEncodeBytesMut(EC_BYTES_MUT_POOL.checkout(min_capacity))
}

#[inline]
pub(crate) fn return_encode_bytes_mut(buf: PooledEncodeBytesMut) {
    EC_BYTES_MUT_POOL.checkin(buf.0);
}

/// Converts a filled `Vec<u8>` into `Bytes`, returning its backing allocation to
/// `EC_VEC_POOL` once the last `Bytes` slice is dropped.
#[cfg(any(unix, test))]
#[inline]
pub(crate) fn into_bytes_from_pooled_vec(vec: Vec<u8>) -> Bytes {
    EC_VEC_POOL.into_pooled_bytes(vec)
}

/// Freezes a provenance-verified [`PooledEncodeBytesMut`] whose prefix
/// `[0..buf.len()]` holds encoded shard data, returning the full contiguous
/// allocation to `EC_BYTES_MUT_POOL` once all derived `Bytes` slices drop.
#[inline]
pub(crate) fn freeze_pooled_encode_bytes_mut(buf: PooledEncodeBytesMut) -> Bytes {
    EC_BYTES_MUT_POOL.into_pooled_bytes(buf.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::LazyLock;

    #[test]
    fn test_buffer_pool_basic() {
        let pool = BufferPool::with_limits(16);
        let buf = pool.get(1024);
        assert!(buf.capacity() >= 1024);
        pool.put(buf);
        let buf2 = pool.get(1024);
        assert!(buf2.capacity() >= 1024);
    }

    #[test]
    fn test_buffer_pool_different_sizes() {
        let pool = BufferPool::with_limits(16);
        let buf1 = pool.get(100);
        let buf2 = pool.get(1000);
        let buf3 = pool.get(10000);
        pool.put(buf1);
        pool.put(buf2);
        pool.put(buf3);
        let _ = pool.get(100);
        let _ = pool.get(1000);
        let _ = pool.get(10000);
    }

    #[test]
    fn pooled_vec_and_encode_bytes_mut_return_exact_pointer_to_isolated_pools() {
        static VEC_POOL: LazyLock<ShardedBufferPool<Vec<u8>>> =
            LazyLock::new(|| ShardedBufferPool::new(MIN_POOLED_CAPACITY, MAX_POOLED_VEC_CAPACITY, 2, 2 * 1024 * 1024));
        static BM_POOL: LazyLock<ShardedBufferPool<BytesMut>> =
            LazyLock::new(|| ShardedBufferPool::new(MIN_POOLED_CAPACITY, MAX_POOLED_BYTES_MUT_CAPACITY, 2, 2 * 1024 * 1024));

        let mut vec_buf = VEC_POOL.checkout(98_304);
        let vec_ptr = vec_buf.as_ptr();
        let vec_cap = vec_buf.capacity();
        vec_buf.extend_from_slice(&[0x3Cu8; 65_536]);
        let vec_bytes = VEC_POOL.into_pooled_bytes(vec_buf);
        let v1 = vec_bytes.slice(0..16_384);
        drop(vec_bytes);
        assert_eq!(VEC_POOL.retained_bytes(), 0);
        drop(v1);
        assert_eq!(VEC_POOL.retained_bytes(), vec_cap);
        let vec_reclaimed = VEC_POOL.checkout(98_304);
        assert_eq!(vec_reclaimed.as_ptr(), vec_ptr);

        let mut bm_buf = BM_POOL.checkout(131_072);
        let bm_ptr = bm_buf.as_ptr();
        let bm_cap = bm_buf.capacity();
        bm_buf.extend_from_slice(&[0xA5u8; 65_536]);
        let shared = BM_POOL.into_pooled_bytes(bm_buf);
        let s1 = shared.slice(0..32_768);
        let s2 = shared.slice(32_768..65_536);
        drop(shared);
        drop(s1);
        assert_eq!(BM_POOL.retained_bytes(), 0);
        drop(s2);
        assert_eq!(BM_POOL.retained_bytes(), bm_cap);
        let bm_reclaimed = BM_POOL.checkout(131_072);
        assert_eq!(bm_reclaimed.as_ptr(), bm_ptr);
    }
}
