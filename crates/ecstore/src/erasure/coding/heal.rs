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

use crate::disk::background_memory::{Reservation, is_memory_pressure};
use crate::disk::disk_store::get_object_disk_read_timeout;
use crate::disk::error::{Error, Result};
use crate::disk::{BackgroundMemoryBudget, current_resource_unit};
use crate::erasure::coding::BitrotReader;
use crate::erasure::coding::BitrotWriterWrapper;
use crate::erasure::coding::encode::MultiWriter;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use std::io;
use std::io::ErrorKind;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncRead;
use tracing::{trace, warn};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_ERASURE: &str = "erasure";
const EVENT_ERASURE_HEAL_STARTED: &str = "erasure_heal_started";

struct HealShards {
    // Drop payloads before refunding their reservations on every error path.
    shards: Vec<Option<Vec<u8>>>,
    memory: Vec<Option<Reservation>>,
    budget: Option<Arc<BackgroundMemoryBudget>>,
}

impl HealShards {
    fn reserve_missing(&mut self, shard_size: usize) -> io::Result<()> {
        if let Some(budget) = &self.budget {
            for (shard, memory) in self.shards.iter().zip(&mut self.memory) {
                if shard.is_none() {
                    *memory = Some(budget.reserve(shard_size)?);
                }
            }
        }
        Ok(())
    }

    fn into_bytes(self) -> Vec<Bytes> {
        self.shards
            .into_iter()
            .zip(self.memory)
            .map(|(shard, memory)| Reservation::wrap(Bytes::from(shard.unwrap_or_default()), memory))
            .collect()
    }
}

async fn read_heal_shards<R>(
    readers: &mut [Option<BitrotReader<R>>],
    shard_size: usize,
    read_timeout: Duration,
) -> Result<(HealShards, Vec<Option<Error>>)>
where
    R: AsyncRead + Unpin + Send + Sync,
{
    let num_readers = readers.len();
    let mut shards = HealShards {
        shards: vec![None; num_readers],
        memory: std::iter::repeat_with(|| None).take(num_readers).collect(),
        budget: current_resource_unit().and_then(|resources| resources.memory_budget()),
    };
    let mut errs = vec![None; num_readers];
    let mut retire_readers = Vec::new();

    if shard_size == 0 {
        return Ok((shards, errs));
    }

    {
        let mut futures = FuturesUnordered::new();
        for (index, reader) in readers.iter_mut().enumerate() {
            let Some(reader) = reader else {
                errs[index] = Some(Error::FileNotFound);
                continue;
            };

            let budget = shards.budget.clone();
            futures.push(Box::pin(async move {
                let memory = match budget.as_ref().map(|budget| budget.reserve(shard_size)).transpose() {
                    Ok(memory) => memory,
                    Err(error) => return (index, Err(Error::from(error)), false),
                };
                let mut buf = Vec::new();
                if buf.try_reserve_exact(shard_size).is_err() {
                    return (index, Err(Error::from(io::Error::from(ErrorKind::OutOfMemory))), false);
                }
                buf.resize(shard_size, 0);
                let read_result = if read_timeout.is_zero() {
                    reader.read(&mut buf).await
                } else {
                    match tokio::time::timeout(read_timeout, reader.read(&mut buf)).await {
                        Ok(result) => result,
                        Err(_) => {
                            return (
                                index,
                                Err(Error::from(io::Error::new(ErrorKind::TimedOut, "heal shard read timed out"))),
                                true,
                            );
                        }
                    }
                };

                match read_result {
                    Ok(n) => {
                        buf.truncate(n);
                        (index, Ok((buf, memory)), false)
                    }
                    Err(err) => {
                        let should_retire = err.kind() == ErrorKind::TimedOut;
                        (index, Err(Error::from(err)), should_retire)
                    }
                }
            }));
        }

        while let Some((index, result, should_retire)) = futures.next().await {
            match result {
                Ok((shard, memory)) => {
                    shards.shards[index] = Some(shard);
                    shards.memory[index] = memory;
                }
                Err(err) => {
                    if matches!(&err, Error::Io(error) if is_memory_pressure(error)) {
                        return Err(err);
                    }
                    errs[index] = Some(err);
                    if should_retire {
                        retire_readers.push(index);
                    }
                }
            }
        }
    }

    for index in retire_readers {
        readers[index] = None;
        warn!(shard_index = index, "retiring timed-out heal shard reader");
    }

    Ok((shards, errs))
}

fn heal_writer_failure(writers: &mut MultiWriter<'_>, error: io::Error) -> Error {
    writers
        .take_retryable_internode_write_failure()
        .map(|error| Error::RemoteClientUnavailable(error.to_string()))
        .unwrap_or_else(|| error.into())
}

impl super::Erasure {
    pub async fn heal<R>(
        &self,
        writers: &mut [Option<BitrotWriterWrapper>],
        readers: Vec<Option<BitrotReader<R>>>,
        total_length: usize,
        _prefer: &[bool],
    ) -> Result<()>
    where
        R: AsyncRead + Unpin + Send + Sync,
    {
        self.heal_part(writers, readers, total_length, None).await
    }

    pub(crate) async fn heal_part<R>(
        &self,
        writers: &mut [Option<BitrotWriterWrapper>],
        readers: Vec<Option<BitrotReader<R>>>,
        total_length: usize,
        expected_digest: Option<[u8; 16]>,
    ) -> Result<()>
    where
        R: AsyncRead + Unpin + Send + Sync,
    {
        trace!(
            event = EVENT_ERASURE_HEAL_STARTED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_ERASURE,
            writer_count = writers.len(),
            reader_count = readers.len(),
            total_length,
            "Erasure heal started"
        );
        if writers.len() != self.parity_shards + self.data_shards {
            return Err(Error::other("invalid argument"));
        }
        let mut readers = readers;

        let start_block = 0;
        let mut end_block = total_length / self.block_size;
        if !total_length.is_multiple_of(self.block_size) {
            end_block += 1;
        }

        // A write quorum of one lets healthy replacement disks finish even if another
        // target fails, matching MinIO's heal behavior. MultiWriter marks failed writers
        // as None so the caller can commit the surviving shards. Reconstruction still
        // requires read quorum and the parity cross-checks below.
        let write_quorum = 1;
        let mut writers = MultiWriter::new(writers, super::encode::ShardWritePolicy::object(write_quorum));
        let read_timeout = get_object_disk_read_timeout();
        let shard_file_size = self.shard_file_size(total_length as i64) as usize;
        let mut digest = expected_digest.map(|expected| (expected, super::erasure::LegacyPartDigest::default()));
        let mut exact_quorum = false;

        for block_index in start_block..end_block {
            let shard_offset = block_index * self.shard_size();
            let shard_size = self.shard_size().min(shard_file_size.saturating_sub(shard_offset));
            let (mut owned_shards, errs) = read_heal_shards(&mut readers, shard_size, read_timeout).await?;

            // Every source shard is already bitrot-verified by its reader, so any
            // data_shards survivors are sufficient to reconstruct — requiring more
            // would make objects unhealable after losing exactly parity_shards disks,
            // the failure EC is sized to tolerate. The parity cross-checks below stay
            // opportunistic: they run whenever surplus source shards exist.
            let available_shards = errs.iter().filter(|e| e.is_none()).count();
            if available_shards < self.data_shards {
                warn!(
                    required_data_shards = self.data_shards,
                    available_shards,
                    total_shards = errs.len(),
                    errors = ?errs,
                    "Erasure heal read quorum unavailable"
                );
                return Err(Error::ErasureReadQuorum);
            }

            owned_shards.reserve_missing(shard_size)?;
            let source_parity_bytes =
                owned_shards
                    .shards
                    .iter()
                    .skip(self.data_shards)
                    .flatten()
                    .try_fold(0usize, |total, shard| {
                        total
                            .checked_add(shard.len())
                            .ok_or_else(|| io::Error::from(ErrorKind::OutOfMemory))
                    })?;
            let _source_memory = owned_shards
                .budget
                .as_ref()
                .map(|budget| budget.reserve(source_parity_bytes))
                .transpose()?;
            let shards = &mut owned_shards.shards;
            if self.parity_shards > 0 {
                if available_shards > self.data_shards {
                    match self.verify_and_localize_corrupt_shard_buffers(shards, shard_size) {
                        Ok(bad_indices) => {
                            if bad_indices.is_empty() {
                                self.decode_data_and_parity(shards)?;
                            } else {
                                for idx in bad_indices {
                                    if idx < readers.len() {
                                        readers[idx] = None;
                                    }
                                    warn!(
                                        shard_index = idx,
                                        block_index, "Erasure heal localized and excluded inconsistent source shard"
                                    );
                                }
                            }
                        }
                        Err(err) if matches!(err.kind(), ErrorKind::WouldBlock | ErrorKind::OutOfMemory) => {
                            return Err(Error::Io(err));
                        }
                        Err(_) => {
                            return Err(Error::other("can not reconstruct data: inconsistent heal source shards"));
                        }
                    }
                } else {
                    self.decode_data_and_parity(shards)?;
                }
            }

            // With only k sources even stale data can generate consistent new
            // parity. Verify logical bytes (without padding) before publication.
            if let Some((expected, hasher)) = &mut digest {
                exact_quorum |= available_shards == self.data_shards;
                let mut left = (total_length - block_index * self.block_size).min(self.block_size);
                for shard in &shards[..self.data_shards] {
                    let bytes = shard.as_ref().ok_or(Error::FileCorrupt)?;
                    let take = left.min(bytes.len());
                    hasher.update(&bytes[..take]);
                    left -= take;
                }
                if left != 0 || (block_index + 1 == end_block && exact_quorum && !hasher.matches(*expected)) {
                    return Err(Error::FileCorrupt);
                }
            }
            drop(_source_memory);
            let shards = owned_shards.into_bytes();

            if let Err(error) = writers.write(shards).await {
                return Err(heal_writer_failure(&mut writers, error));
            }
        }

        if let Err(error) = writers.shutdown().await {
            return Err(heal_writer_failure(&mut writers, error));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::erasure::coding::{CustomWriter, Erasure};
    use rustfs_utils::HashAlgorithm;
    use std::io::{self, Cursor};
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncWrite, ReadBuf};

    /// An `AsyncWrite` that accepts writes until `fail_at` bytes have been
    /// written, then fails every subsequent write. Used to simulate a
    /// replacement disk that starts failing on a mid-object block.
    struct FailAfterBytes {
        written: usize,
        fail_at: usize,
    }

    impl AsyncWrite for FailAfterBytes {
        fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            if self.written >= self.fail_at {
                return Poll::Ready(Err(io::Error::other("injected heal write failure")));
            }
            self.written += buf.len();
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct InternodeFailureWriter {
        fail_on_write: bool,
        status: http::StatusCode,
    }

    impl InternodeFailureWriter {
        fn error(&self) -> io::Error {
            rustfs_rio::new_test_internode_http_io_error(rustfs_rio::InternodeHttpErrorKind::HttpStatus(self.status))
        }
    }

    impl AsyncWrite for InternodeFailureWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            Poll::Ready(if self.fail_on_write {
                Err(self.error())
            } else {
                Ok(buf.len())
            })
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(self.error()))
        }
    }

    struct PendingReader;

    impl AsyncRead for PendingReader {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    struct FailingReader;

    impl AsyncRead for FailingReader {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::other("synthetic heal read failure")))
        }
    }

    fn inline_writer(shard_size: usize) -> BitrotWriterWrapper {
        BitrotWriterWrapper::new(CustomWriter::new_inline_buffer(), shard_size, HashAlgorithm::None)
    }

    #[tokio::test]
    async fn heal_shards_retain_memory_through_missing_outputs_and_last_slice() {
        use crate::disk::{test_resource_units, with_optional_resource_unit};

        let memory = BackgroundMemoryBudget::new();
        memory.set_sampled_limit(24, Duration::from_secs(30));
        let mut readers = vec![
            Some(BitrotReader::new(Cursor::new(vec![7; 8]), 8, HashAlgorithm::None, false)),
            None,
            Some(BitrotReader::new(Cursor::new(vec![9; 8]), 8, HashAlgorithm::None, false)),
        ];
        let (resources, _) = test_resource_units(1);
        let (mut shards, _) = with_optional_resource_unit(
            Some(resources.with_memory_budget(memory.clone())),
            read_heal_shards(&mut readers, 8, Duration::ZERO),
        )
        .await
        .expect("read two accounted shards");
        assert_eq!(memory.snapshot().used, 16);
        shards
            .reserve_missing(8)
            .expect("reserve the reconstructed output before allocation");
        shards.shards[1] = Some(vec![11; 8]);
        assert_eq!(memory.snapshot().used, 24);
        let bytes = shards.into_bytes();
        let slice = bytes[1].slice(1..3);
        memory.set_sampled_limit(0, Duration::ZERO);
        drop(bytes);
        assert_eq!(slice.as_ref(), &[11; 2]);
        assert_eq!(memory.snapshot().used, 8);
        drop(slice);
        assert_eq!(memory.snapshot().used, 0);
    }

    #[tokio::test]
    async fn heal_memory_denial_is_not_replaced_with_read_quorum() {
        use crate::disk::{test_resource_units, with_optional_resource_unit};

        let erasure = Erasure::new(2, 1, 16);
        let encoded = erasure.encode_data(&[37; 16]).expect("valid source shards");
        for limit in [0, 23, 31, 39] {
            let memory = BackgroundMemoryBudget::new();
            memory.set_sampled_limit(limit, Duration::from_secs(30));
            let readers = encoded
                .iter()
                .map(|shard| Some(BitrotReader::new(Cursor::new(shard.clone()), 8, HashAlgorithm::None, false)))
                .collect();
            let mut writers = vec![Some(inline_writer(8)), None, None];
            let (resources, _) = test_resource_units(1);
            let result = with_optional_resource_unit(
                Some(resources.with_memory_budget(memory.clone())),
                erasure.heal(&mut writers, readers, 16, &[]),
            )
            .await;
            assert!(
                matches!(result, Err(Error::Io(error)) if error.kind() == ErrorKind::WouldBlock),
                "limit={limit}"
            );
            assert_eq!(memory.snapshot().used, 0);
        }
    }

    #[tokio::test]
    async fn heal_succeeds_at_exact_verification_memory_budget() {
        use crate::disk::{test_resource_units, with_optional_resource_unit};

        let erasure = Erasure::new(2, 1, 16);
        let encoded = erasure.encode_data(&[37; 16]).expect("valid source shards");
        // 3 shards * 8 (read_heal_shards) + 8 (_source_memory) + 8 (parity scratch) = 40 bytes.
        let memory = BackgroundMemoryBudget::new();
        memory.set_sampled_limit(40, Duration::from_secs(30));
        let readers = encoded
            .iter()
            .map(|shard| Some(BitrotReader::new(Cursor::new(shard.clone()), 8, HashAlgorithm::None, false)))
            .collect();
        let mut writers = vec![Some(inline_writer(8)), None, None];
        let (resources, _) = test_resource_units(1);
        with_optional_resource_unit(
            Some(resources.with_memory_budget(memory.clone())),
            erasure.heal(&mut writers, readers, 16, &[]),
        )
        .await
        .expect("exact 40-byte budget must cover heal read, source parity, and verification scratch");
        let healed = writers[0]
            .take()
            .expect("target writer should remain")
            .into_inline_data()
            .expect("inline target data");
        assert_eq!(healed, encoded[0].to_vec());
        assert_eq!(memory.snapshot().used, 0);
    }

    #[tokio::test]
    async fn cancelled_heal_shard_reads_release_allocated_payloads() {
        use crate::disk::{test_resource_units, with_optional_resource_unit};

        let memory = BackgroundMemoryBudget::new();
        memory.set_sampled_limit(16, Duration::from_secs(30));
        let mut readers = vec![
            Some(BitrotReader::new(PendingReader, 8, HashAlgorithm::None, false)),
            Some(BitrotReader::new(PendingReader, 8, HashAlgorithm::None, false)),
        ];
        let (resources, _) = test_resource_units(1);
        let mut read = Box::pin(with_optional_resource_unit(
            Some(resources.with_memory_budget(memory.clone())),
            read_heal_shards(&mut readers, 8, Duration::ZERO),
        ));
        assert!(futures::poll!(&mut read).is_pending());
        assert_eq!(memory.snapshot().used, 16);
        memory.set_sampled_limit(0, Duration::ZERO);
        drop(read);
        assert_eq!(memory.snapshot().used, 0);
    }

    #[tokio::test]
    async fn read_heal_shards_returns_empty_slots_for_zero_sized_shards() {
        let mut readers = vec![
            Some(BitrotReader::new(Cursor::new(vec![1, 2, 3]), 0, HashAlgorithm::None, false)),
            None,
        ];

        let (shards, errs) = read_heal_shards(&mut readers, 0, Duration::ZERO)
            .await
            .expect("empty read succeeds");

        assert_eq!(shards.shards, vec![None, None]);
        assert_eq!(errs, vec![None, None]);
    }

    #[tokio::test]
    async fn read_heal_shards_records_reader_errors_and_retiring_timeouts() {
        let mut readers = vec![Some(BitrotReader::new(FailingReader, 4, HashAlgorithm::None, false))];

        let (shards, errs) = read_heal_shards(&mut readers, 4, Duration::ZERO)
            .await
            .expect("ordinary failures remain per-shard");

        assert!(shards.shards[0].is_none());
        assert!(
            errs[0]
                .as_ref()
                .is_some_and(|err| err.to_string().contains("synthetic heal read failure"))
        );
        assert!(readers[0].is_some(), "ordinary read errors must not retire readers");

        let mut timeout_readers = vec![Some(BitrotReader::new(PendingReader, 4, HashAlgorithm::None, false))];
        let (shards, errs) = read_heal_shards(&mut timeout_readers, 4, Duration::from_millis(1))
            .await
            .expect("timeouts remain per-shard");

        assert_eq!(shards.shards, vec![None]);
        assert!(errs[0].as_ref().is_some_and(|err| err.to_string().contains("timed out")));
        assert!(timeout_readers[0].is_none(), "timed-out readers are retired");
    }

    #[tokio::test]
    async fn heal_rejects_invalid_writer_shape_before_reading() {
        let erasure = Erasure::new(2, 1, 64);
        let mut writers = vec![Some(inline_writer(erasure.shard_size()))];
        let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = Vec::new();

        let err = erasure
            .heal(&mut writers, readers, 0, &[])
            .await
            .expect_err("invalid writer count must fail");

        assert!(err.to_string().contains("invalid argument"));
    }

    #[tokio::test]
    async fn heal_empty_object_only_shuts_down_available_writers() {
        let erasure = Erasure::new(2, 1, 64);
        let mut writers = (0..erasure.total_shard_count())
            .map(|_| Some(inline_writer(erasure.shard_size())))
            .collect::<Vec<_>>();
        let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = Vec::new();

        erasure
            .heal(&mut writers, readers, 0, &[])
            .await
            .expect("empty object heal should only close writers");

        assert!(writers.iter().all(Option::is_some));
    }

    #[tokio::test]
    async fn heal_maps_put_file_epoch_conflict_to_retryable_remote_unavailable() {
        for status in [http::StatusCode::CONFLICT, http::StatusCode::BAD_REQUEST] {
            for (fail_on_write, data) in [
                (false, b"".as_slice()),
                (false, b"payload".as_slice()),
                (true, b"payload".as_slice()),
            ] {
                let erasure = Erasure::new(2, 1, 64);
                let encoded = erasure.encode_data(data).expect("source shards should encode");
                let readers = encoded
                    .iter()
                    .enumerate()
                    .map(|(index, shard)| {
                        (index < erasure.data_shards).then(|| {
                            BitrotReader::new(Cursor::new(shard.to_vec()), erasure.shard_size(), HashAlgorithm::None, false)
                        })
                    })
                    .collect::<Vec<_>>();
                let mut writers = (0..erasure.total_shard_count())
                    .map(|index| {
                        (index == erasure.data_shards).then(|| {
                            BitrotWriterWrapper::new(
                                CustomWriter::new_tokio_writer(InternodeFailureWriter { fail_on_write, status }),
                                erasure.shard_size(),
                                HashAlgorithm::None,
                            )
                        })
                    })
                    .collect::<Vec<_>>();
                let error = erasure
                    .heal(&mut writers, readers, data.len(), &[])
                    .await
                    .expect_err("failed sole target must not satisfy heal write quorum");
                assert_eq!(
                    matches!(error, Error::RemoteClientUnavailable(_)),
                    status == http::StatusCode::CONFLICT,
                    "status={status}, fail_on_write={fail_on_write}, len={}, error={error:?}",
                    data.len()
                );
                assert!(writers.iter().all(Option::is_none), "failed target must not be committed");
            }
        }
    }

    #[tokio::test]
    async fn heal_epoch_conflict_does_not_abort_healthy_target() {
        for fail_on_write in [false, true] {
            let erasure = Erasure::new(2, 2, 64);
            let data = b"healthy target must retain exact reconstructed bytes";
            let encoded = erasure.encode_data(data).expect("source shards should encode");
            let readers = encoded
                .iter()
                .enumerate()
                .map(|(index, shard)| {
                    (index < erasure.data_shards)
                        .then(|| BitrotReader::new(Cursor::new(shard.to_vec()), erasure.shard_size(), HashAlgorithm::None, false))
                })
                .collect::<Vec<_>>();
            let mut writers = vec![
                None,
                None,
                Some(BitrotWriterWrapper::new(
                    CustomWriter::new_tokio_writer(InternodeFailureWriter {
                        fail_on_write,
                        status: http::StatusCode::CONFLICT,
                    }),
                    erasure.shard_size(),
                    HashAlgorithm::None,
                )),
                Some(inline_writer(erasure.shard_size())),
            ];
            erasure
                .heal(&mut writers, readers, data.len(), &[])
                .await
                .expect("one healthy target must still satisfy the existing heal quorum");
            assert!(writers[2].is_none(), "conflicting target must be dropped");
            assert_eq!(
                writers[3]
                    .take()
                    .expect("healthy target remains")
                    .into_inline_data()
                    .expect("inline target data"),
                encoded[3].to_vec()
            );
        }
    }

    #[tokio::test]
    async fn heal_reconstructs_missing_parity_shard() {
        let erasure = Erasure::new(2, 2, 64);
        let data = b"heal should write a rebuilt parity shard";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let missing_parity = erasure.data_shards;

        let readers = encoded
            .iter()
            .enumerate()
            .map(|(index, shard)| {
                if index == missing_parity {
                    None
                } else {
                    Some(BitrotReader::new(
                        Cursor::new(shard.to_vec()),
                        erasure.shard_size(),
                        HashAlgorithm::None,
                        false,
                    ))
                }
            })
            .collect::<Vec<_>>();

        let mut writers = (0..erasure.total_shard_count())
            .map(|index| {
                if index == missing_parity {
                    Some(inline_writer(erasure.shard_size()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        erasure
            .heal(&mut writers, readers, data.len(), &[])
            .await
            .expect("heal should rebuild parity");

        let healed = writers[missing_parity]
            .take()
            .expect("parity writer should remain")
            .into_inline_data()
            .expect("inline writer should retain data");
        assert_eq!(healed, encoded[missing_parity].to_vec());
    }

    #[tokio::test]
    async fn heal_reconstructs_missing_data_shard_across_multiple_blocks() {
        let erasure = Erasure::new(3, 2, 96);
        let data = (0..erasure.block_size * 2 + 17)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let encoded = erasure.encode_data(&data).expect("encode should succeed");
        let missing_data = 1;

        let readers = encoded
            .iter()
            .enumerate()
            .map(|(index, shard)| {
                if index == missing_data {
                    None
                } else {
                    Some(BitrotReader::new(
                        Cursor::new(shard.to_vec()),
                        erasure.shard_size(),
                        HashAlgorithm::None,
                        false,
                    ))
                }
            })
            .collect::<Vec<_>>();

        let mut writers = (0..erasure.total_shard_count())
            .map(|index| {
                if index == missing_data {
                    Some(inline_writer(erasure.shard_size()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        erasure
            .heal(&mut writers, readers, data.len(), &[])
            .await
            .expect("heal should rebuild data");

        let healed = writers[missing_data]
            .take()
            .expect("data writer should remain")
            .into_inline_data()
            .expect("inline writer should retain data");
        assert_eq!(healed, encoded[missing_data].to_vec());
    }

    #[tokio::test]
    async fn heal_returns_read_quorum_when_available_shards_are_insufficient() {
        let erasure = Erasure::new(3, 2, 64);
        let data = b"heal should fail before decode when too few shards are readable";
        let encoded = erasure.encode_data(data).expect("encode should succeed");

        let readers = encoded
            .iter()
            .enumerate()
            .map(|(index, shard)| {
                if index < 2 {
                    Some(BitrotReader::new(
                        Cursor::new(shard.to_vec()),
                        erasure.shard_size(),
                        HashAlgorithm::None,
                        false,
                    ))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();
        let mut writers = (0..erasure.total_shard_count()).map(|_| None).collect::<Vec<_>>();

        let err = erasure
            .heal(&mut writers, readers, data.len(), &[])
            .await
            .expect_err("heal should fail when available shards are below data shards");

        assert!(matches!(err, Error::ErasureReadQuorum));
    }

    #[tokio::test]
    async fn heal_rejects_inconsistent_sources_before_writing_data_shard() {
        let erasure = Erasure::new(2, 2, 64);
        let data = b"heal must not rebuild data from a stale parity shard";
        let encoded = erasure.encode_data(data).expect("encode should succeed");
        let missing_data = 1;
        let corrupt_parity = erasure.data_shards;

        let readers = encoded
            .iter()
            .enumerate()
            .map(|(index, shard)| {
                if index == missing_data {
                    return None;
                }

                let mut shard = shard.to_vec();
                if index == corrupt_parity {
                    shard[0] ^= 0x5a;
                }

                Some(BitrotReader::new(Cursor::new(shard), erasure.shard_size(), HashAlgorithm::None, false))
            })
            .collect::<Vec<_>>();

        let mut writers = (0..erasure.total_shard_count())
            .map(|index| {
                if index == missing_data {
                    Some(inline_writer(erasure.shard_size()))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        let err = erasure
            .heal(&mut writers, readers, data.len(), &[])
            .await
            .expect_err("heal should reject inconsistent source shards");
        assert!(err.to_string().contains("inconsistent heal source shards"));

        let written = writers[missing_data]
            .take()
            .expect("data writer should remain")
            .into_inline_data()
            .expect("inline writer should retain data");
        assert!(written.is_empty(), "heal must fail before writing rebuilt data");
    }

    // Regression for backlog#947 (ECA-06): a single replacement disk failing to
    // write a mid-object block must not abort healing on the other healthy
    // replacement disks. Before the fix, write_quorum == available_writers made
    // MultiWriter::write return Err on the first per-writer failure, so heal
    // aborted the whole object and left the healthy targets unhealed.
    #[tokio::test]
    async fn heal_completes_healthy_targets_when_one_target_disk_fails_midway() {
        // 2 data + 3 parity: two data shards are readable sources, the three
        // parity positions are empty replacement disks to be healed.
        let erasure = Erasure::new(2, 3, 64);
        // Multiple blocks so the injected failure lands on a mid-object block.
        let data = (0..erasure.block_size * 3)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let encoded = erasure.encode_data(&data).expect("encode should succeed");

        // Only the two data shards survive as readable sources.
        let readers = encoded
            .iter()
            .enumerate()
            .map(|(index, shard)| {
                if index < erasure.data_shards {
                    Some(BitrotReader::new(
                        Cursor::new(shard.to_vec()),
                        erasure.shard_size(),
                        HashAlgorithm::None,
                        false,
                    ))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        // Parity index that will fail mid-way; the other two parity targets stay healthy.
        let failing_target = erasure.data_shards + 1;
        let mut writers = (0..erasure.total_shard_count())
            .map(|index| {
                if index < erasure.data_shards {
                    // Source positions get no writer.
                    None
                } else if index == failing_target {
                    // Fail after the first block's shard has been written.
                    Some(BitrotWriterWrapper::new(
                        CustomWriter::new_tokio_writer(FailAfterBytes {
                            written: 0,
                            fail_at: erasure.shard_size(),
                        }),
                        erasure.shard_size(),
                        HashAlgorithm::None,
                    ))
                } else {
                    Some(BitrotWriterWrapper::new(
                        CustomWriter::new_inline_buffer(),
                        erasure.shard_size(),
                        HashAlgorithm::None,
                    ))
                }
            })
            .collect::<Vec<_>>();

        erasure
            .heal(&mut writers, readers, data.len(), &[])
            .await
            .expect("heal must succeed on the healthy targets despite one failing disk");

        // The failing target was dropped (marked None) so the ops layer skips it.
        assert!(writers[failing_target].is_none(), "failing target writer must be dropped, not committed");

        // Every healthy replacement target is fully healed.
        for index in erasure.data_shards..erasure.total_shard_count() {
            if index == failing_target {
                continue;
            }
            let healed = writers[index]
                .take()
                .expect("healthy target writer should remain")
                .into_inline_data()
                .expect("inline writer should retain data");
            assert_eq!(healed, encoded[index].to_vec(), "healthy target {index} must be fully healed");
        }
    }

    // Regression for backlog#947: when every replacement disk fails to write,
    // heal must return Err (nothing is falsely reported as healed) so the ops
    // layer cleans up the tmp staging directory instead of committing.
    #[tokio::test]
    async fn heal_fails_when_all_target_disks_fail_midway() {
        let erasure = Erasure::new(2, 3, 64);
        let data = (0..erasure.block_size * 3)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        let encoded = erasure.encode_data(&data).expect("encode should succeed");

        let readers = encoded
            .iter()
            .enumerate()
            .map(|(index, shard)| {
                if index < erasure.data_shards {
                    Some(BitrotReader::new(
                        Cursor::new(shard.to_vec()),
                        erasure.shard_size(),
                        HashAlgorithm::None,
                        false,
                    ))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>();

        let mut writers = (0..erasure.total_shard_count())
            .map(|index| {
                if index < erasure.data_shards {
                    None
                } else {
                    // Every replacement target fails after the first block.
                    Some(BitrotWriterWrapper::new(
                        CustomWriter::new_tokio_writer(FailAfterBytes {
                            written: 0,
                            fail_at: erasure.shard_size(),
                        }),
                        erasure.shard_size(),
                        HashAlgorithm::None,
                    ))
                }
            })
            .collect::<Vec<_>>();

        erasure
            .heal(&mut writers, readers, data.len(), &[])
            .await
            .expect_err("heal must fail when all replacement disks fail");
    }
}
