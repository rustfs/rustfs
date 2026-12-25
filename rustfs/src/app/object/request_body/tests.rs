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

use super::*;
use crate::app::object::BodyChunks;
use crate::error::ApiError;
use futures::{StreamExt, poll};
use http_body_util::StreamBody;
use rustfs_gateway_stream::{Body, PayloadCaps, PayloadRead, PayloadStream, StreamError, TrailingHeaders};
use rustfs_s3_types::{S3Error, S3ErrorCode};
use std::io;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_util::io::StreamReader;

mod protocol;

type FrameSender = mpsc::UnboundedSender<Result<Frame<Bytes>, io::Error>>;

impl BodyReadControl {
    pub(crate) async fn wait_until_pending_for_test(&self) {
        tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                if self.0.budget.lock().waiting_since.is_some() {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("body must reach a pending network read");
    }

    /// Elapse this body's active wait without advancing storage timers.
    /// The fixture must wake the raw body afterward so it polls the deadline.
    pub(crate) fn advance_wait_for_test(&self, elapsed: Duration) {
        let mut state = self.0.budget.lock();
        assert!(
            state.demand && state.waiting_since.is_some(),
            "body must already be waiting for raw input"
        );
        state.waited = state.waited.saturating_add(elapsed);
        state.progress_waited = state.progress_waited.saturating_add(elapsed);
    }
}

struct ObservedPayload<B> {
    body: B,
    ended: bool,
}

impl<B> PayloadStream for ObservedPayload<B>
where
    B: http_body::Body<Data = Bytes> + Unpin,
    B::Error: std::error::Error + Send + Sync + 'static,
{
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>> {
        if self.ended {
            return Poll::Ready(Err(StreamError::polled_after_eof()));
        }
        for _ in 0..32 {
            match Pin::new(&mut self.body).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(frame))) => match frame.into_data() {
                    Ok(bytes) if bytes.is_empty() => continue,
                    Ok(bytes) => return Poll::Ready(Ok(PayloadRead::Chunk(bytes))),
                    Err(frame) => {
                        self.ended = true;
                        let trailers = frame
                            .into_trailers()
                            .map(TrailingHeaders::from_header_map)
                            .unwrap_or_else(|_| TrailingHeaders::empty());
                        return Poll::Ready(Ok(PayloadRead::Eof { trailers }));
                    }
                },
                Poll::Ready(Some(Err(error))) => {
                    self.ended = true;
                    return Poll::Ready(Err(StreamError::upstream(Box::new(error))));
                }
                Poll::Ready(None) => {
                    self.ended = true;
                    return Poll::Ready(Ok(PayloadRead::Eof {
                        trailers: TrailingHeaders::empty(),
                    }));
                }
            }
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    }

    fn caps(&self) -> PayloadCaps {
        let mut caps = PayloadCaps::PUSH;
        caps.set(PayloadCaps::KNOWN_LENGTH, self.len_hint().is_some());
        caps
    }

    fn len_hint(&self) -> Option<u64> {
        self.body.size_hint().exact()
    }
}

fn raw_reader(timeout: Duration) -> (FrameSender, DynReader, BodyReadControl) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let control = BodyReadControl::default();
    control.activate(timeout, "bucket", "object", "request", 65536);
    let body = ObservedBody::new(StreamBody::new(UnboundedReceiverStream::new(receiver)), control.clone());
    let stream = Body::from_stream(ObservedPayload { body, ended: false }).expect("observed body caps");
    let (chunks, _) = BodyChunks::with_trailers(stream, None);
    let reader = rustfs_rio::wrap_reader(StreamReader::new(chunks.map(|item| item.map_err(io::Error::other))));
    (sender, reader, control)
}

#[tokio::test(start_paused = true)]
async fn body_stall_survives_s3s_and_io_wrapping() {
    let (_sender, inner, control) = raw_reader(Duration::from_secs(300));
    let mut reader = DemandReader::new(inner, control);
    let mut output = Vec::new();
    let mut read = Box::pin(reader.read_to_end(&mut output));
    assert!(poll!(read.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(299)).await;
    assert!(poll!(read.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    let error = read.await.expect_err("a body that remains open must time out");
    let api = ApiError::from(error);
    assert_eq!(api.code, S3ErrorCode::RequestTimeout);
    let s3_error = S3Error::from(api);
    assert_eq!(s3_error.status_code(), Some(http::StatusCode::BAD_REQUEST));
}

#[tokio::test(start_paused = true)]
async fn positive_raw_progress_can_outlast_the_inactivity_timeout() {
    let (sender, inner, control) = raw_reader(Duration::from_secs(300));
    let mut reader = DemandReader::new(inner, control);
    let mut output = Vec::new();
    let mut read = Box::pin(reader.read_to_end(&mut output));
    assert!(poll!(read.as_mut()).is_pending());
    let start = Instant::now();
    for _ in 0..8 {
        tokio::time::advance(Duration::from_secs(60)).await;
        sender
            .send(Ok(Frame::data(Bytes::from(vec![7; 8192]))))
            .expect("body receiver");
        assert!(poll!(read.as_mut()).is_pending());
    }
    drop(sender);
    assert_eq!(read.await.expect("progressing upload"), 65536);
    assert_eq!(start.elapsed(), Duration::from_secs(480));
    assert_eq!(output, vec![7; 65536]);
}

#[tokio::test(start_paused = true)]
async fn empty_frames_do_not_extend_the_inactivity_budget() {
    let (sender, inner, control) = raw_reader(Duration::from_secs(300));
    let mut reader = DemandReader::new(inner, control);
    let mut output = Vec::new();
    let mut read = Box::pin(reader.read_to_end(&mut output));
    assert!(poll!(read.as_mut()).is_pending());
    for _ in 0..4 {
        tokio::time::advance(Duration::from_secs(60)).await;
        sender.send(Ok(Frame::data(Bytes::new()))).expect("body receiver");
        assert!(poll!(read.as_mut()).is_pending());
    }
    tokio::time::advance(Duration::from_secs(60)).await;
    sender.send(Ok(Frame::data(Bytes::new()))).expect("body receiver");
    assert_eq!(
        ApiError::from(read.await.expect_err("empty frames are not progress")).code,
        S3ErrorCode::RequestTimeout
    );
}

#[tokio::test(start_paused = true)]
async fn disabled_or_not_yet_read_body_has_no_inactivity_deadline() {
    for timeout in [Duration::ZERO, Duration::from_secs(300)] {
        let (sender, inner, control) = raw_reader(timeout);
        // Covers both foreground admission and staging admission, before the
        // owner ever asks its final reader for input.
        tokio::time::advance(Duration::from_secs(1000)).await;
        let mut reader = DemandReader::new(inner, control);
        let mut output = Vec::new();
        let mut read = Box::pin(reader.read_to_end(&mut output));
        assert!(poll!(read.as_mut()).is_pending());
        if timeout.is_zero() {
            tokio::time::advance(Duration::from_secs(1000)).await;
            assert!(poll!(read.as_mut()).is_pending());
        }
        sender
            .send(Ok(Frame::data(Bytes::from_static(b"ok"))))
            .expect("body receiver");
        drop(sender);
        assert_eq!(read.await.expect("queued or disabled body"), 2);
        assert_eq!(output, b"ok");
    }
}

#[tokio::test(start_paused = true)]
async fn compressed_output_pauses_raw_wait_during_storage_backpressure() {
    use rustfs_utils::compress::CompressionAlgorithm;

    let (sender, inner, control) = raw_reader(Duration::from_secs(300));
    let compressed = rustfs_rio::CompressReader::with_block_size(inner, 8192, CompressionAlgorithm::default());
    let mut reader = DemandReader::new(rustfs_rio::boxed_reader(compressed), control);
    sender
        .send(Ok(Frame::data(Bytes::from(vec![3; 1024]))))
        .expect("body receiver");
    let mut buffer = vec![0; 16384];
    // CompressReader sees the partial input and then Pending, yet can return
    // a complete compressed block to the storage writer.
    let first = reader.read(&mut buffer).await.expect("buffered compressed block");
    assert!(first > 0);
    let mut compressed_bytes = buffer[..first].to_vec();
    tokio::time::advance(Duration::from_secs(600)).await;

    let mut read = Box::pin(reader.read(&mut buffer));
    assert!(poll!(read.as_mut()).is_pending(), "storage backpressure is not a client stall");
    tokio::time::advance(Duration::from_secs(299)).await;
    assert!(poll!(read.as_mut()).is_pending());
    sender
        .send(Ok(Frame::data(Bytes::from(vec![4; 1024]))))
        .expect("body receiver");
    drop(sender);
    let next = read.await.expect("input after storage backpressure");
    compressed_bytes.extend_from_slice(&buffer[..next]);
    reader
        .read_to_end(&mut compressed_bytes)
        .await
        .expect("remaining compressed data");

    let mut restored = Vec::new();
    rustfs_rio::DecompressReader::new(std::io::Cursor::new(compressed_bytes), CompressionAlgorithm::default())
        .read_to_end(&mut restored)
        .await
        .expect("roundtrip after backpressure");
    assert_eq!(restored, [vec![3; 1024], vec![4; 1024]].concat());
}

#[tokio::test(start_paused = true)]
async fn read_owner_cancellation_releases_the_raw_body() {
    let (sender, inner, control) = raw_reader(Duration::from_secs(300));
    let mut reader = DemandReader::new(inner, control);
    let owner = tokio::spawn(async move { reader.read_to_end(&mut Vec::new()).await });
    tokio::task::yield_now().await;
    owner.abort();
    assert!(owner.await.expect_err("read owner was canceled").is_cancelled());
    assert!(sender.is_closed(), "the canceled producer must release the body receiver");
}

#[tokio::test(start_paused = true)]
async fn buffered_output_pauses_but_does_not_reset_elapsed_inactivity() {
    struct BufferedOutput {
        inner: DynReader,
        ready: Arc<AtomicBool>,
    }
    impl AsyncRead for BufferedOutput {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            if self.ready.swap(false, Ordering::AcqRel) {
                buf.put_slice(b"x");
                return Poll::Ready(Ok(()));
            }
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }
    let (_sender, inner, control) = raw_reader(Duration::from_secs(300));
    let ready = Arc::new(AtomicBool::new(false));
    let transform = BufferedOutput {
        inner,
        ready: Arc::clone(&ready),
    };
    let mut reader = DemandReader::new(rustfs_rio::wrap_reader(transform), control);
    let mut buffer = [0; 1];
    let mut read = Box::pin(reader.read(&mut buffer));
    assert!(poll!(read.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(200)).await;
    assert!(poll!(read.as_mut()).is_pending());
    ready.store(true, Ordering::Release);
    assert_eq!(read.await.expect("transform releases buffered output"), 1);
    tokio::time::advance(Duration::from_secs(600)).await;
    let mut read = std::pin::pin!(reader.read(&mut buffer));
    assert!(poll!(read.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(99)).await;
    assert!(poll!(read.as_mut()).is_pending());
    tokio::time::advance(Duration::from_secs(1)).await;
    let result = poll!(read.as_mut());
    let Poll::Ready(Err(error)) = result else {
        panic!("remaining inactivity budget must expire immediately at 100 seconds");
    };
    assert_eq!(ApiError::from(error).code, S3ErrorCode::RequestTimeout);
}

#[tokio::test(start_paused = true)]
async fn final_write_reader_preserves_checksums_through_compression_and_sse() {
    use crate::app::storage_api::multipart_usecase::io::{HashReader, WriteEncryption, WritePlan};
    use rustfs_rio::{Checksum, ChecksumType};
    use rustfs_utils::CompressionAlgorithm;

    let payload = vec![7; 65536];
    for plan in [
        WritePlan::new().with_compression(CompressionAlgorithm::default()),
        WritePlan::new().with_encryption(WriteEncryption::multipart([5; 32], [9; 12], 1)),
        WritePlan::new()
            .with_compression(CompressionAlgorithm::default())
            .with_encryption(WriteEncryption::multipart([5; 32], [9; 12], 1)),
    ] {
        let (sender, inner, control) = raw_reader(Duration::from_secs(300));
        let checksum = Checksum::new_from_data(ChecksumType::CRC32, &payload).expect("plaintext checksum");
        let mut plaintext = HashReader::from_reader(inner, 65536, 65536, None, None, false).expect("plaintext reader");
        plaintext
            .add_non_trailing_checksum(Some(checksum.clone()), false)
            .expect("attach checksum");
        let mut reader = plan.apply(plaintext, 65536).expect("write plan");
        let inner = reader.take_inner();
        reader.inner = rustfs_rio::boxed_reader(DemandReader::new(inner, control));
        let mut output = Vec::new();
        let mut read = Box::pin(reader.read_to_end(&mut output));
        assert!(poll!(read.as_mut()).is_pending());
        for chunk in payload.chunks(8192) {
            tokio::time::advance(Duration::from_secs(60)).await;
            sender
                .send(Ok(Frame::data(Bytes::copy_from_slice(chunk))))
                .expect("raw body progress");
            assert!(poll!(read.as_mut()).is_pending());
        }
        drop(sender);
        read.await.expect("transformed reader completes beyond one inactivity period");
        assert!(!output.is_empty());
        assert_eq!(reader.content_crc_type(), Some(ChecksumType::CRC32));
        assert_eq!(reader.content_crc().get("CRC32"), Some(&checksum.encoded));
    }
}

#[tokio::test(start_paused = true)]
async fn native_body_errors_preserve_their_original_source() {
    let (sender, inner, control) = raw_reader(Duration::from_secs(300));
    let mut reader = DemandReader::new(inner, control);
    sender
        .send(Err(io::Error::new(io::ErrorKind::TimedOut, "disk timeout")))
        .expect("body receiver");
    let error = reader.read_to_end(&mut Vec::new()).await.expect_err("native error");
    assert_eq!(ApiError::from(error).code, S3ErrorCode::InternalError);
}

/// `UploadChunks` is `Sync`, but `mpsc::UnboundedReceiver` is not.
struct SyncByteChunks {
    receiver: std::sync::Mutex<mpsc::UnboundedReceiver<Result<Bytes, io::Error>>>,
}

impl futures::Stream for SyncByteChunks {
    type Item = Result<Bytes, StdError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut receiver = self.receiver.lock().expect("progress chunk channel");
        receiver
            .poll_recv(cx)
            .map(|ready| ready.map(|item| item.map_err(|error| Box::new(error) as StdError)))
    }
}

fn guarded_progress_chunks(
    timeout: Duration,
    expected: u64,
) -> (mpsc::UnboundedSender<Result<Bytes, io::Error>>, UploadChunks, BodyReadControl) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let chunks: UploadChunks = Box::new(SyncByteChunks {
        receiver: std::sync::Mutex::new(receiver),
    });
    let (chunks, control) = guard_native_upload_progress(chunks, timeout, "bucket", "object", "request", expected);
    (sender, chunks, control)
}

fn progress_reader() -> (mpsc::UnboundedSender<Result<Bytes, io::Error>>, impl AsyncRead + Unpin) {
    let (sender, stream, control) = guarded_progress_chunks(Duration::ZERO, 1024 * 1024);
    let inner = StreamReader::new(stream.map(|item| item.map_err(io::Error::other)));
    (sender, DemandReader::new(inner, control))
}

#[tokio::test(start_paused = true)]
async fn upload_progress_rejects_trickle_empty_frames_and_late_revival() {
    for empty in [false, true] {
        let (sender, mut reader) = progress_reader();
        let mut output = Vec::new();
        let mut read = Box::pin(reader.read_to_end(&mut output));
        assert!(poll!(read.as_mut()).is_pending());
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(10)).await;
            sender
                .send(Ok(if empty { Bytes::new() } else { Bytes::from_static(b"x") }))
                .unwrap();
            assert!(poll!(read.as_mut()).is_pending());
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        // Even a full qualifying chunk arriving at the deadline is too late.
        sender.send(Ok(Bytes::from(vec![0; UPLOAD_PROGRESS_BYTES as usize]))).unwrap();
        let error = read.await.expect_err("small or empty frames must not renew the window");
        assert_eq!(ApiError::from(error).code, S3ErrorCode::RequestTimeout);
        let mut byte = [0];
        assert_eq!(reader.read(&mut byte).await.unwrap(), 0, "expired reader cannot resume");
    }
}

#[tokio::test(start_paused = true)]
async fn upload_progress_allows_long_uploads_without_banking_burst_credit() {
    let (sender, mut reader) = progress_reader();
    let mut output = Vec::new();
    let mut read = Box::pin(reader.read_to_end(&mut output));
    assert!(poll!(read.as_mut()).is_pending());
    for _ in 0..80 {
        tokio::time::advance(Duration::from_secs(59)).await;
        sender.send(Ok(Bytes::from(vec![7; UPLOAD_PROGRESS_BYTES as usize]))).unwrap();
        assert!(poll!(read.as_mut()).is_pending());
    }
    drop(sender);
    assert_eq!(
        read.await.unwrap(),
        usize::try_from(80 * UPLOAD_PROGRESS_BYTES).expect("bounded upload fixture size")
    );

    let (sender, mut reader) = progress_reader();
    let mut output = Vec::new();
    let mut read = Box::pin(reader.read_to_end(&mut output));
    sender
        .send(Ok(Bytes::from(vec![7; 4 * UPLOAD_PROGRESS_BYTES as usize])))
        .unwrap();
    assert!(poll!(read.as_mut()).is_pending());
    tokio::time::advance(UPLOAD_PROGRESS_WINDOW).await;
    assert_eq!(ApiError::from(read.await.unwrap_err()).code, S3ErrorCode::RequestTimeout);
}

#[tokio::test(start_paused = true)]
async fn upload_progress_excludes_storage_and_buffered_transform_backpressure() {
    // A transform may return buffered output after polling its input Pending.
    struct BufferedOutput<R> {
        inner: R,
        first: bool,
    }
    impl<R: AsyncRead + Unpin> AsyncRead for BufferedOutput<R> {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            let result = Pin::new(&mut self.inner).poll_read(cx, buf);
            if result.is_pending() && self.first {
                self.first = false;
                buf.put_slice(b"buffered");
                return Poll::Ready(Ok(()));
            }
            result
        }
    }
    let (sender, stream, control) = guarded_progress_chunks(Duration::from_secs(300), 8);
    let inner = StreamReader::new(stream.map(|item| item.map_err(io::Error::other)));
    let mut reader = DemandReader::new(BufferedOutput { inner, first: true }, control);
    let mut buffer = [0; 8];
    assert_eq!(reader.read(&mut buffer).await.unwrap(), 8);
    tokio::time::advance(Duration::from_secs(3600)).await;
    sender.send(Ok(Bytes::from_static(b"uploaded"))).unwrap();
    assert_eq!(reader.read(&mut buffer).await.unwrap(), 8);
    assert_eq!(&buffer, b"uploaded");
    drop(sender);
    assert_eq!(reader.read(&mut buffer).await.unwrap(), 0);
}

#[tokio::test(start_paused = true)]
async fn upload_progress_reclaims_foreground_and_multipart_admission_after_trickle() {
    use crate::app::storage_api::object_usecase::concurrency::{ConcurrencyManager, ForegroundWriteAdmission};
    let manager = ConcurrencyManager::with_put_admission_for_test(true, 1, Duration::ZERO);
    for multipart in [false, true] {
        let admission = if multipart {
            manager.admit_multipart_part(65536).await.unwrap()
        } else {
            manager.admit_put_object(65536).await.unwrap()
        };
        let permit = match admission {
            ForegroundWriteAdmission::Admitted(permit) => permit,
            _ => panic!("initial admission"),
        };
        let (sender, mut reader) = progress_reader();
        let mut owner = Box::pin(async move {
            let _permit = permit;
            let mut output = Vec::new();
            reader.read_to_end(&mut output).await
        });
        assert!(poll!(owner.as_mut()).is_pending());
        assert!(matches!(
            manager.admit_put_object(65536).await.unwrap(),
            ForegroundWriteAdmission::Rejected(_)
        ));
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(10)).await;
            sender.send(Ok(Bytes::from_static(b"x"))).unwrap();
            assert!(poll!(owner.as_mut()).is_pending());
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        assert!(owner.await.is_err());
        assert!(matches!(
            manager.admit_multipart_part(65536).await.unwrap(),
            ForegroundWriteAdmission::Admitted(_)
        ));
    }
}

#[tokio::test(start_paused = true)]
async fn upload_progress_does_not_release_an_owned_commit_during_storage_io_or_cancellation() {
    use crate::app::storage_api::object_usecase::concurrency::{ConcurrencyManager, ForegroundWriteAdmission};
    let manager = ConcurrencyManager::with_put_admission_for_test(true, 1, Duration::ZERO);
    let permit = match manager.admit_put_object(65536).await.unwrap() {
        ForegroundWriteAdmission::Admitted(permit) => permit,
        _ => panic!("initial admission"),
    };
    let (sender, mut reader) = progress_reader();
    sender.send(Ok(Bytes::from_static(b"x"))).unwrap();
    let (entered, at_io) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let owner = tokio::spawn(async move {
        let _permit = permit;
        let mut byte = [0];
        reader.read_exact(&mut byte).await.unwrap();
        entered.send(()).unwrap();
        released.await.unwrap();
        reader.read_exact(&mut byte).await
    });
    at_io.await.unwrap();
    // Dropping the request's join handle must leave the commit owner intact.
    drop(owner);
    tokio::time::advance(Duration::from_secs(3600)).await;
    assert!(matches!(
        manager.admit_put_object(65536).await.unwrap(),
        ForegroundWriteAdmission::Rejected(_)
    ));
    sender.send(Ok(Bytes::from_static(b"y"))).unwrap();
    release.send(()).unwrap();
    tokio::task::yield_now().await;
    assert!(matches!(
        manager.admit_put_object(65536).await.unwrap(),
        ForegroundWriteAdmission::Admitted(_)
    ));
}
