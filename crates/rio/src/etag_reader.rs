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

use crate::compress_index::{Index, TryGetIndex};
use crate::{BadDigest, EtagResolvable, HashReaderDetector, HashReaderMut};
use bytes::Bytes;
use hmac::{Hmac, KeyInit, Mac};
use pin_project_lite::pin_project;
use rustfs_utils::FastMd5;
use sha2::Sha256;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::PollSender;
use tracing::error;

/// Chunks queued for the offloaded MD5 before the reader waits for it.
const MD5_OFFLOAD_QUEUE: usize = 4;

/// The reader sends chunks to the blocking pool and collects the digest at EOF.
enum Md5Offload {
    /// Requested; the hasher starts with the first non-empty read.
    Pending,
    Running {
        chunks: PollSender<Bytes>,
        digest: oneshot::Receiver<[u8; 16]>,
    },
    /// The body ended; waiting for the hasher to finish the queued chunks.
    Draining { digest: oneshot::Receiver<[u8; 16]> },
}

impl Md5Offload {
    /// Starts the hasher, or `None` outside a Tokio runtime (hash inline then).
    fn start(first: &[u8]) -> Option<Self> {
        let handle = tokio::runtime::Handle::try_current().ok()?;
        let (chunks, queue) = mpsc::channel(MD5_OFFLOAD_QUEUE);
        let (done, digest) = oneshot::channel();
        let first = Bytes::copy_from_slice(first);
        let mut worker = handle.spawn_blocking(move || Self::hash_batch(FastMd5::new(), first, queue));
        handle.spawn(async move {
            while let Ok((md5, mut queue)) = worker.await {
                // Wait for more input without tying up a thread needed for disk I/O.
                let Some(chunk) = queue.recv().await else {
                    let _ = done.send(md5.finalize());
                    return;
                };
                worker = tokio::task::spawn_blocking(move || Self::hash_batch(md5, chunk, queue));
            }
        });
        Some(Self::Running {
            chunks: PollSender::new(chunks),
            digest,
        })
    }

    fn hash_batch(mut md5: FastMd5, first: Bytes, mut queue: mpsc::Receiver<Bytes>) -> (FastMd5, mpsc::Receiver<Bytes>) {
        md5.update(&first);
        drop(first);
        while let Ok(chunk) = queue.try_recv() {
            md5.update(&chunk);
        }
        (md5, queue)
    }
}

fn md5_offload_failed() -> std::io::Error {
    std::io::Error::other("offloaded ETag MD5 stopped before the body ended")
}

pin_project! {
    pub struct  EtagReader<R> {
        #[pin]
        pub inner: R,
        pub md5: FastMd5,
        pub finished: bool,
        pub checksum: Option<String>,
        resolved_etag: Option<String>,
        encrypted_etag_mac: Option<Hmac<Sha256>>,
        delegate_inner_etag: bool,
        md5_offload: Option<Md5Offload>,
        xxh3: Option<Box<xxhash_rust::xxh3::Xxh3>>,
    }
}

impl<R> EtagReader<R> {
    pub fn new(inner: R, checksum: Option<String>) -> Self {
        Self {
            inner,
            md5: FastMd5::new(),
            finished: false,
            checksum,
            resolved_etag: None,
            encrypted_etag_mac: None,
            delegate_inner_etag: false,
            md5_offload: None,
            xxh3: None,
        }
    }

    /// Derive the ETag from XXH3-128 instead of MD5, in the same 32-hex-digit
    /// form. Only for a plain ETag the client does not check: with an
    /// expected Content-MD5, an encrypted or a delegated ETag the reader
    /// keeps MD5.
    pub fn with_xxh3_etag(mut self, enable: bool) -> Self {
        if enable && self.checksum.is_none() && self.encrypted_etag_mac.is_none() && !self.delegate_inner_etag {
            self.xxh3 = Some(Box::new(xxhash_rust::xxh3::Xxh3::new()));
            self.md5_offload = None;
        }
        self
    }

    /// Compute the MD5 on a blocking-pool thread while the body streams, so
    /// it overlaps the consumer's work instead of running inline on every
    /// read. Each returned chunk is copied once for the hasher; EOF
    /// is reported only after the digest is in, so a Content-MD5 mismatch
    /// still fails the read. Plain ETags only: encrypted or delegated ETags
    /// keep hashing inline.
    pub fn with_md5_offload(mut self, offload: bool) -> Self {
        self.md5_offload =
            (offload && self.encrypted_etag_mac.is_none() && !self.delegate_inner_etag).then_some(Md5Offload::Pending);
        self
    }

    /// Protect the content fingerprint with the object's encryption material.
    /// Plaintext checksum verification remains the inner reader's responsibility.
    pub fn new_encrypted(inner: R, key: [u8; 32], nonce: [u8; 12]) -> std::io::Result<Self> {
        let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&key).map_err(std::io::Error::other)?;
        mac.update(b"RustFS:encrypted-ETag:v1\0");
        mac.update(&nonce);
        let mut reader = Self::new(inner, None);
        reader.encrypted_etag_mac = Some(mac);
        Ok(reader)
    }

    /// Reuse the inner reader's plaintext ETag when deriving an encrypted ETag,
    /// avoiding a redundant second MD5 pass over the same plaintext stream.
    pub fn with_inner_etag_delegation(mut self, delegate: bool) -> Self
    where
        R: EtagResolvable,
    {
        self.delegate_inner_etag =
            delegate && self.encrypted_etag_mac.is_some() && self.checksum.is_none() && self.inner.is_etag_reader();
        self
    }

    /// Get the final md5 value (etag) as a hex string, only compute once.
    /// Can be called multiple times, always returns the same result after finished.
    pub fn get_etag(&mut self) -> String {
        if let Some(etag) = &self.resolved_etag {
            return etag.clone();
        }

        let etag = match &self.xxh3 {
            Some(xxh3) => hex_simd::encode_to_string(xxh3.digest128().to_be_bytes(), hex_simd::AsciiCase::Lower),
            None => hex_simd::encode_to_string(self.md5.finalize_bytes(), hex_simd::AsciiCase::Lower),
        };
        self.resolved_etag = Some(etag.clone());
        etag
    }
}

impl<R> AsyncRead for EtagReader<R>
where
    R: AsyncRead,
{
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let mut this = self.project();
        if *this.finished || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let digest = match this.md5_offload {
            Some(Md5Offload::Running { chunks, .. }) => {
                // Reserve the queue slot first, so a filled chunk always has room.
                ready!(chunks.poll_reserve(cx)).map_err(|_| md5_offload_failed())?;
                let orig_filled = buf.filled().len();
                ready!(this.inner.as_mut().poll_read(cx, buf))?;
                let filled = &buf.filled()[orig_filled..];
                if !filled.is_empty() {
                    chunks
                        .send_item(Bytes::copy_from_slice(filled))
                        .map_err(|_| md5_offload_failed())?;
                    return Poll::Ready(Ok(()));
                }
                // EOF: close the queue and wait for the hasher.
                let Some(Md5Offload::Running { digest, .. }) = this.md5_offload.take() else {
                    unreachable!("matched the running offload above");
                };
                *this.md5_offload = Some(Md5Offload::Draining { digest });
                let Some(Md5Offload::Draining { digest }) = this.md5_offload else {
                    unreachable!("just set");
                };
                ready!(Pin::new(digest).poll(cx)).map_err(|_| md5_offload_failed())?
            }
            Some(Md5Offload::Draining { digest }) => ready!(Pin::new(digest).poll(cx)).map_err(|_| md5_offload_failed())?,
            _ => {
                let orig_filled = buf.filled().len();
                let poll = this.inner.as_mut().poll_read(cx, buf);
                if let Poll::Ready(Ok(())) = &poll {
                    let filled = &buf.filled()[orig_filled..];
                    if !filled.is_empty() {
                        if matches!(this.md5_offload, Some(Md5Offload::Pending)) {
                            *this.md5_offload = Md5Offload::start(filled);
                            if this.md5_offload.is_some() {
                                return poll;
                            }
                        }
                        if let Some(xxh3) = this.xxh3.as_mut() {
                            xxh3.update(filled);
                        } else if !*this.delegate_inner_etag {
                            this.md5.update(filled);
                        }
                        return poll;
                    }
                    // EOF
                    *this.finished = true;
                    if let Some(checksum) = this.checksum {
                        let etag = if let Some(etag) = this.resolved_etag.as_ref() {
                            etag.clone()
                        } else {
                            let digest = this.md5.finalize_bytes();
                            let etag = hex_simd::encode_to_string(digest, hex_simd::AsciiCase::Lower);
                            *this.resolved_etag = Some(etag.clone());
                            etag
                        };
                        if let Err(err) = check_digest(checksum, etag) {
                            return Poll::Ready(Err(err));
                        }
                    }
                }
                return poll;
            }
        };

        // The offloaded digest is in: the body ended.
        *this.md5_offload = None;
        *this.finished = true;
        let etag = hex_simd::encode_to_string(digest, hex_simd::AsciiCase::Lower);
        *this.resolved_etag = Some(etag.clone());
        if let Some(checksum) = this.checksum {
            check_digest(checksum, etag)?;
        }
        Poll::Ready(Ok(()))
    }
}

/// Fails with `BadDigest` when the body's MD5 is not the client's Content-MD5.
fn check_digest(expected: &str, etag: String) -> std::io::Result<()> {
    if expected == etag {
        return Ok(());
    }
    error!("Checksum mismatch, expected={:?}, actual={:?}", expected, etag);
    Err(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        BadDigest {
            expected_md5: expected.to_owned(),
            calculated_md5: etag,
        },
    ))
}

impl<R> EtagResolvable for EtagReader<R>
where
    R: EtagResolvable,
{
    fn is_etag_reader(&self) -> bool {
        !self.delegate_inner_etag || self.inner.is_etag_reader()
    }
    fn is_content_md5_reader(&self) -> bool {
        self.xxh3.is_none() && self.encrypted_etag_mac.is_none()
    }
    fn try_resolve_etag(&mut self) -> Option<String> {
        if let Some(mut mac) = self.encrypted_etag_mac.clone() {
            if !self.finished {
                return None;
            }
            let plaintext_etag = if self.delegate_inner_etag {
                self.inner.try_resolve_etag()?
            } else {
                self.get_etag()
            };
            mac.update(plaintext_etag.as_bytes());
            let protected = mac.finalize().into_bytes();
            return Some(hex_simd::encode_to_string(&protected[..16], hex_simd::AsciiCase::Lower));
        }
        // EtagReader provides its own etag, not delegating to inner
        if let Some(checksum) = &self.checksum {
            Some(checksum.clone())
        } else if self.finished {
            Some(self.get_etag())
        } else {
            None
        }
    }
}

impl<R> HashReaderDetector for EtagReader<R>
where
    R: HashReaderDetector,
{
    fn is_hash_reader(&self) -> bool {
        self.inner.is_hash_reader()
    }

    fn as_hash_reader_mut(&mut self) -> Option<&mut dyn HashReaderMut> {
        self.inner.as_hash_reader_mut()
    }
}

impl<R> TryGetIndex for EtagReader<R>
where
    R: TryGetIndex,
{
    fn try_get_index(&self) -> Option<&Index> {
        self.inner.try_get_index()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use md5::{Digest, Md5};
    use rand::RngExt;
    use std::io::Cursor;
    use tokio::io::{AsyncReadExt, BufReader};

    #[tokio::test]
    async fn zero_capacity_read_keeps_the_etag_stream_open() {
        let data = b"split body";
        let expected = hex_simd::encode_to_string(Md5::digest(data), hex_simd::AsciiCase::Lower);
        for offload in [false, true] {
            let mut reader = EtagReader::new(Cursor::new(&data[..]), None).with_md5_offload(offload);
            let mut prefix = [0; 3];
            reader.read_exact(&mut prefix).await.expect("read prefix");
            assert_eq!(reader.read(&mut []).await.expect("empty read"), 0);
            let mut rest = Vec::new();
            reader.read_to_end(&mut rest).await.expect("read suffix");
            assert_eq!(rest, &data[prefix.len()..], "offload={offload}");
            assert_eq!(reader.get_etag(), expected);
        }
    }

    #[test]
    fn offloaded_md5_releases_the_blocking_thread_between_reads() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .expect("single blocking thread runtime");
        runtime.block_on(async {
            let body = b"part one and part two";
            let mut reader = EtagReader::new(Cursor::new(&body[..]), None).with_md5_offload(true);
            // Force the hasher to consume a chunk before pausing the body.
            for &byte in &body[..=MD5_OFFLOAD_QUEUE] {
                assert_eq!(reader.read_u8().await.expect("prefix"), byte);
            }
            // A disk operation must be able to complete before we read again.
            tokio::time::timeout(std::time::Duration::from_secs(5), tokio::task::spawn_blocking(|| ()))
                .await
                .expect("an idle body must not occupy the only blocking thread")
                .expect("blocking task");
            let mut rest = Vec::new();
            reader.read_to_end(&mut rest).await.expect("suffix");
            assert_eq!(rest, &body[MD5_OFFLOAD_QUEUE + 1..]);
            assert_eq!(
                reader.get_etag(),
                hex_simd::encode_to_string(Md5::digest(body), hex_simd::AsciiCase::Lower)
            );
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offloaded_md5_matches_inline_md5_across_many_reads() {
        let mut data = vec![0u8; 3 * 1024 * 1024 + 517];
        rand::rng().fill(&mut data[..]);
        let expected = hex_simd::encode_to_string(Md5::digest(&data), hex_simd::AsciiCase::Lower);

        // Small BufReader reads give the hasher many chunks to keep in order.
        let reader = BufReader::with_capacity(4096, Cursor::new(data.clone()));
        let mut etag_reader = EtagReader::new(reader, None).with_md5_offload(true);
        let mut out = Vec::new();
        etag_reader
            .read_to_end(&mut out)
            .await
            .expect("offloaded read should succeed");

        assert_eq!(out, data);
        assert_eq!(etag_reader.try_resolve_etag(), Some(expected.clone()));
        assert_eq!(etag_reader.get_etag(), expected);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn offloaded_md5_still_rejects_a_wrong_content_md5_at_eof() {
        let data = vec![7u8; 256 * 1024];
        let wrong = hex_simd::encode_to_string(Md5::digest(b"something else"), hex_simd::AsciiCase::Lower);
        let reader = BufReader::with_capacity(8192, Cursor::new(data));
        let mut etag_reader = EtagReader::new(reader, Some(wrong)).with_md5_offload(true);
        let mut out = Vec::new();
        let err = etag_reader
            .read_to_end(&mut out)
            .await
            .expect_err("a wrong Content-MD5 must fail the read");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            err.get_ref().and_then(|source| source.downcast_ref::<BadDigest>()).is_some(),
            "the mismatch should surface as BadDigest"
        );
    }

    #[tokio::test]
    async fn xxh3_etag_is_the_xxh3_128_of_the_body() {
        let mut data = vec![0u8; 1024 * 1024 + 33];
        rand::rng().fill(&mut data[..]);
        let expected = hex_simd::encode_to_string(xxhash_rust::xxh3::xxh3_128(&data).to_be_bytes(), hex_simd::AsciiCase::Lower);
        let md5 = hex_simd::encode_to_string(Md5::digest(&data), hex_simd::AsciiCase::Lower);

        let reader = BufReader::with_capacity(4096, Cursor::new(data.clone()));
        let mut etag_reader = EtagReader::new(reader, None).with_xxh3_etag(true);
        let mut out = Vec::new();
        etag_reader.read_to_end(&mut out).await.expect("xxh3 read should succeed");

        assert_eq!(out, data);
        let etag = etag_reader.try_resolve_etag().expect("finished reader resolves its ETag");
        assert_eq!(etag, expected);
        assert_eq!(etag.len(), 32, "same width as an MD5 ETag");
        assert_ne!(etag, md5);
    }

    #[tokio::test]
    async fn xxh3_etag_keeps_md5_when_the_client_sent_content_md5() {
        let data = b"payload with a Content-MD5".to_vec();
        let md5 = hex_simd::encode_to_string(Md5::digest(&data), hex_simd::AsciiCase::Lower);
        let mut etag_reader = EtagReader::new(Cursor::new(data), Some(md5.clone())).with_xxh3_etag(true);
        assert!(etag_reader.xxh3.is_none());
        let mut out = Vec::new();
        etag_reader
            .read_to_end(&mut out)
            .await
            .expect("matching Content-MD5 should pass");
        assert_eq!(etag_reader.try_resolve_etag(), Some(md5));

        let wrong = hex_simd::encode_to_string(Md5::digest(b"other"), hex_simd::AsciiCase::Lower);
        let mut etag_reader = EtagReader::new(Cursor::new(b"payload".to_vec()), Some(wrong)).with_xxh3_etag(true);
        let mut out = Vec::new();
        assert!(etag_reader.read_to_end(&mut out).await.is_err(), "a wrong Content-MD5 must still fail");
    }

    #[tokio::test]
    async fn md5_offload_is_ignored_for_encrypted_etags() {
        let reader = Cursor::new(b"payload".to_vec());
        let etag_reader = EtagReader::new_encrypted(reader, [1u8; 32], [2u8; 12])
            .expect("encrypted reader")
            .with_md5_offload(true);
        assert!(etag_reader.md5_offload.is_none());
    }

    #[tokio::test]
    async fn encrypted_etags_hide_plaintext_fingerprints_including_empty_objects() {
        for data in [b"".as_slice(), b"Salary 2026: 85000 EUR".as_slice()] {
            let md5 = hex_simd::encode_to_string(Md5::digest(data), hex_simd::AsciiCase::Lower);
            let mut tags = Vec::new();
            for (key, nonce) in [([1; 32], [1; 12]), ([2; 32], [1; 12]), ([1; 32], [2; 12])] {
                let mut reader = EtagReader::new_encrypted(Cursor::new(data), key, nonce).expect("create protected ETag reader");
                assert!(reader.try_resolve_etag().is_none());
                let mut output = Vec::new();
                reader.read_to_end(&mut output).await.expect("read unchanged plaintext");
                assert_eq!(output, data);
                let tag = reader.try_resolve_etag().expect("resolve protected ETag after EOF");
                assert_eq!(tag.len(), 32);
                assert_ne!(tag, md5);
                assert_eq!(reader.try_resolve_etag().as_ref(), Some(&tag));
                tags.push(tag);
            }
            assert_ne!(tags[0], tags[1], "different keys must not link identical content");
            assert_ne!(tags[0], tags[2], "different objects under a legacy key must not link identical content");
        }
    }

    #[tokio::test]
    async fn encrypted_etag_reader_preserves_plaintext_digest_rejection() {
        let plaintext = crate::HashReader::from_stream(
            Cursor::new(b"actual plaintext"),
            16,
            16,
            Some("00000000000000000000000000000000".to_owned()),
            None,
            false,
        )
        .expect("create checked plaintext reader");
        let mut reader = EtagReader::new_encrypted(plaintext, [1; 32], [2; 12]).expect("create protected ETag reader");
        let err = reader
            .read_to_end(&mut Vec::new())
            .await
            .expect_err("wrong plaintext MD5 must still be rejected");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    }

    #[tokio::test]
    async fn test_etag_reader_basic() {
        let data = b"hello world";
        let mut hasher = Md5::new();
        hasher.update(data);
        let hex = faster_hex::hex_string(hasher.finalize().as_slice());
        let expected = hex.to_string();
        let reader = BufReader::new(&data[..]);
        let mut etag_reader = EtagReader::new(reader, None);

        let mut buf = Vec::new();
        let n = etag_reader.read_to_end(&mut buf).await.unwrap();
        assert_eq!(n, data.len());
        assert_eq!(&buf, data);

        let etag = etag_reader.try_resolve_etag();
        assert_eq!(etag, Some(expected));
    }

    #[tokio::test]
    async fn test_etag_reader_empty() {
        let data = b"";
        let mut hasher = Md5::new();
        hasher.update(data);
        let hex = faster_hex::hex_string(hasher.finalize().as_slice());
        let expected = hex.to_string();
        let reader = BufReader::new(&data[..]);
        let mut etag_reader = EtagReader::new(reader, None);

        let mut buf = Vec::new();
        let n = etag_reader.read_to_end(&mut buf).await.unwrap();
        assert_eq!(n, 0);
        assert!(buf.is_empty());

        let etag = etag_reader.try_resolve_etag();
        assert_eq!(etag, Some(expected));
    }

    #[tokio::test]
    async fn test_etag_reader_multiple_get() {
        let data = b"abc123";
        let mut hasher = Md5::new();
        hasher.update(data);
        let hex = faster_hex::hex_string(hasher.finalize().as_slice());
        let expected = hex.to_string();
        let reader = BufReader::new(&data[..]);
        let mut etag_reader = EtagReader::new(reader, None);

        let mut buf = Vec::new();
        let _ = etag_reader.read_to_end(&mut buf).await.unwrap();

        // Call etag multiple times, should always return the same result
        let etag1 = { etag_reader.try_resolve_etag() };
        let etag2 = { etag_reader.try_resolve_etag() };
        assert_eq!(etag1, Some(expected.clone()));
        assert_eq!(etag2, Some(expected.clone()));
    }

    #[tokio::test]
    async fn test_etag_reader_not_finished() {
        let data = b"abc123";
        let reader = BufReader::new(&data[..]);
        let mut etag_reader = EtagReader::new(reader, None);

        // Do not read to end, etag should be None
        let mut buf = [0u8; 2];
        let _ = etag_reader.read(&mut buf).await.unwrap();
        assert_eq!(etag_reader.try_resolve_etag(), None);
    }

    #[tokio::test]
    async fn test_etag_reader_large_data() {
        // Generate 3MB random data
        let size = 3 * 1024 * 1024;
        let mut data = vec![0u8; size];
        rand::rng().fill(&mut data[..]);
        let mut hasher = Md5::new();
        hasher.update(&data);
        let cloned_data = data.clone();
        let hex = faster_hex::hex_string(hasher.finalize().as_slice());
        let expected = hex.to_string();
        let reader = Cursor::new(data.clone());
        let mut etag_reader = EtagReader::new(reader, None);
        let mut buf = Vec::new();
        let n = etag_reader.read_to_end(&mut buf).await.unwrap();
        assert_eq!(n, size);
        assert_eq!(&buf, &cloned_data);

        let etag = etag_reader.try_resolve_etag();
        assert_eq!(etag, Some(expected));
    }

    #[tokio::test]
    async fn test_etag_reader_checksum_match() {
        let data = b"checksum test data";
        let mut hasher = Md5::new();
        hasher.update(data);
        let expected = hex_simd::encode_to_string(hasher.finalize(), hex_simd::AsciiCase::Lower);
        let reader = BufReader::new(&data[..]);
        let mut etag_reader = EtagReader::new(reader, Some(expected.clone()));

        let mut buf = Vec::new();
        let n = etag_reader.read_to_end(&mut buf).await.unwrap();
        assert_eq!(n, data.len());
        assert_eq!(&buf, data);
        // Verification passed, etag should equal expected
        assert_eq!(etag_reader.try_resolve_etag(), Some(expected));
    }

    #[tokio::test]
    async fn test_etag_reader_checksum_mismatch() {
        let data = b"checksum test data";
        let wrong_checksum = "deadbeefdeadbeefdeadbeefdeadbeef".to_string();
        let calculated_md5 = hex_simd::encode_to_string(Md5::digest(data), hex_simd::AsciiCase::Lower);
        let reader = BufReader::new(&data[..]);
        let mut etag_reader = EtagReader::new(reader, Some(wrong_checksum.clone()));

        let mut buf = Vec::new();
        // Verification failed, should return InvalidData error
        let err = etag_reader.read_to_end(&mut buf).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        let digest = err
            .get_ref()
            .and_then(|source| source.downcast_ref::<BadDigest>())
            .expect("checksum mismatch should preserve the BadDigest type");
        assert_eq!(digest.expected_md5, wrong_checksum);
        assert_eq!(digest.calculated_md5, calculated_md5);
    }

    #[tokio::test]
    async fn encrypted_etag_reader_with_inner_delegation_matches_standalone() {
        let data = b"delegated encrypted etag payload across multiple 64-byte MD5 blocks for verification";
        let key = [0x42; 32];
        let nonce = [0x24; 12];

        let mut standalone =
            EtagReader::new_encrypted(Cursor::new(data.as_slice()), key, nonce).expect("standalone encrypted EtagReader");
        let mut out_standalone = Vec::new();
        standalone.read_to_end(&mut out_standalone).await.expect("read standalone");
        let expected_tag = standalone.try_resolve_etag().expect("standalone etag");

        let inner =
            crate::HashReader::from_stream(Cursor::new(data.as_slice()), data.len() as i64, data.len() as i64, None, None, false)
                .expect("inner HashReader");
        assert!(inner.is_etag_reader(), "HashReader with diskable_md5=false must report is_etag_reader");
        let mut delegated = EtagReader::new_encrypted(inner, key, nonce)
            .expect("delegated encrypted EtagReader")
            .with_inner_etag_delegation(true);
        let mut out_delegated = Vec::new();
        delegated.read_to_end(&mut out_delegated).await.expect("read delegated");
        assert_eq!(out_delegated, data);
        assert_eq!(
            delegated.try_resolve_etag().as_deref(),
            Some(expected_tag.as_str()),
            "delegated encrypted EtagReader must produce identical HMAC ETag without re-hashing plaintext"
        );

        let truncated = crate::LimitReader::new(
            crate::HashReader::from_stream(Cursor::new(data.as_slice()), data.len() as i64, data.len() as i64, None, None, false)
                .expect("inner HashReader for limit"),
            16,
        );
        assert!(
            !truncated.is_etag_reader(),
            "truncating LimitReader must not advertise inner ETag delegation"
        );

        let mut non_etag_inner = EtagReader::new_encrypted(Cursor::new(data.as_slice()), key, nonce)
            .expect("encrypted EtagReader over Cursor")
            .with_inner_etag_delegation(true);
        let mut out_cursor = Vec::new();
        non_etag_inner.read_to_end(&mut out_cursor).await.expect("read cursor");
        assert_eq!(
            non_etag_inner.try_resolve_etag().as_deref(),
            Some(expected_tag.as_str()),
            "delegation request on non-EtagResolvable inner must keep outer MD5 hashing active"
        );
    }
}
