// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Temporary encrypted chunks let a different node verify an ordered whole-file
//! digest. Memory remains bounded independently of negotiated native part size.

use super::receipt::{Part, Pending};
use super::*;
use crate::storage::storage_api::ecstore_object::WriteCompletion;
use bytes::{Bytes, BytesMut};
use futures_util::{
    StreamExt,
    stream::{BoxStream, try_unfold},
};
use http_body_util::BodyExt;
use rustfs_gateway_stream::{Body, PayloadCaps, PayloadRead, PayloadStream, StreamError, TrailingHeaders};
use rustfs_s3_types::s3_error;
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use zeroize::Zeroizing;

const CHUNK: usize = 8 * 1024 * 1024;
const MAX_SEALED: usize = CHUNK + 64 * 1024;
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

struct Stage {
    store: Arc<ECStore>,
    prefix: String,
    key: Zeroizing<Vec<u8>>,
    size: u64,
}

impl Stage {
    fn prefix(key: Key, part: &Part) -> String {
        format!(
            "admin-v5/object-upload-data/{}/{}/{}/{}/{}/",
            key.deployment,
            faster_hex::hex_string(&key.owner),
            key.id,
            part.number,
            part.stage
        )
    }

    fn new(req: &AdminRequest, store: &Arc<ECStore>, key: Key, part: &Part) -> S3Result<Self> {
        let app = app_context_from_envelope(req.envelope())
            .filter(|app| Arc::ptr_eq(&app.object_store(), store))
            .ok_or_else(unavailable)?;
        let secret = rustfs_iam::keyring::encrypt_key()
            .or_else(|| {
                app.action_credentials_ref()
                    .get_shared()
                    .map(|cred| cred.secret_key.as_bytes().to_vec())
            })
            .filter(|value| !value.is_empty())
            .ok_or_else(unavailable)?;
        Ok(Self {
            store: store.clone(),
            prefix: Self::prefix(key, part),
            key: Zeroizing::new(secret),
            size: part.size,
        })
    }

    fn location(&self, index: u64) -> (String, Zeroizing<Vec<u8>>) {
        let path = format!("{}{index:06}", self.prefix);
        let mut password = self.key.clone();
        password.extend_from_slice(path.as_bytes());
        (path, password)
    }

    async fn write(&self, index: u64, bytes: Bytes) -> S3Result<()> {
        let (path, password) = self.location(index);
        let sealed = tokio::task::spawn_blocking(move || rustfs_crypto::encrypt_stream_io(&password, &bytes))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        let options = StorageObjectOptions {
            max_parity: true,
            write_completion: WriteCompletion::TailDrained,
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        com::save_config_with_opts_quiet(self.store.clone(), &path, sealed, &options)
            .await
            .map_err(|_| unavailable())
    }

    async fn read(&self, index: u64) -> S3Result<Bytes> {
        let (path, password) = self.location(index);
        let (sealed, _) = com::read_config_limited_preserve_empty_with_metadata_opts(
            self.store.clone(),
            &path,
            &StorageObjectOptions::default(),
            MAX_SEALED,
        )
        .await
        .map_err(|_| unavailable())?;
        let plain = tokio::task::spawn_blocking(move || rustfs_crypto::decrypt_stream_io(&password, &sealed))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        if plain.len() as u64 != (self.size - index * CHUNK as u64).min(CHUNK as u64) {
            return Err(unavailable());
        }
        Ok(Bytes::from(plain))
    }

    fn stream(self) -> BoxStream<'static, S3Result<Bytes>> {
        try_unfold((self, 0), |(stage, index)| async move {
            if index >= stage.size.div_ceil(CHUNK as u64) {
                return Ok(None);
            }
            let bytes = stage.read(index).await?;
            Ok(Some((bytes, (stage, index + 1))))
        })
        .boxed()
    }
}

async fn cleanup_part(store: &Arc<ECStore>, key: Key, part: &Part) -> S3Result<()> {
    let prefix = Stage::prefix(key, part);
    for index in 0..part.size.div_ceil(CHUNK as u64) {
        match com::delete_config(store.clone(), &format!("{prefix}{index:06}")).await {
            Ok(()) | Err(StorageError::ConfigNotFound) => {}
            Err(_) => return Err(unavailable()),
        }
    }
    Ok(())
}

struct Payload {
    stream: BoxStream<'static, S3Result<Bytes>>,
    remaining: u64,
    ended: bool,
}

impl PayloadStream for Payload {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<PayloadRead, StreamError>> {
        if self.ended {
            return Poll::Ready(Err(StreamError::polled_after_eof()));
        }
        match self.stream.poll_next_unpin(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(bytes))) if bytes.len() as u64 <= self.remaining => {
                self.remaining -= bytes.len() as u64;
                Poll::Ready(Ok(PayloadRead::Chunk(bytes)))
            }
            Poll::Ready(None) if self.remaining == 0 => {
                self.ended = true;
                Poll::Ready(Ok(PayloadRead::Eof {
                    trailers: TrailingHeaders::empty(),
                }))
            }
            Poll::Ready(_) => {
                self.ended = true;
                Poll::Ready(Err(StreamError::upstream(Box::new(std::io::Error::other("upload staging unavailable")))))
            }
        }
    }

    fn caps(&self) -> PayloadCaps {
        PayloadCaps::PUSH | PayloadCaps::KNOWN_LENGTH
    }

    fn len_hint(&self) -> Option<u64> {
        Some(self.remaining)
    }
}

impl Session {
    pub(super) fn staged_body(&self, req: &AdminRequest, store: &Arc<ECStore>, part: &Part) -> S3Result<Body> {
        Body::from_stream(Payload {
            stream: Stage::new(req, store, self.key, part)?.stream(),
            remaining: part.size,
            ended: false,
        })
        .map_err(|_| unavailable())
    }

    pub(super) async fn verify_manifest(&self, req: &AdminRequest, store: &Arc<ECStore>, input: &Complete) -> S3Result<()> {
        let mut whole = Sha256::new();
        for part in self.parts.values() {
            let mut digest = Sha256::new();
            let mut stream = Stage::new(req, store, self.key, part)?.stream();
            while let Some(bytes) = stream.next().await {
                let bytes = bytes?;
                digest.update(&bytes);
                whole.update(&bytes);
            }
            if faster_hex::hex_string(&digest.finalize()) != part.sha256 {
                return Err(unavailable());
            }
        }
        let actual = faster_hex::hex_string(&whole.finalize());
        if [&self.plan.file.sha256, &input.sha256]
            .into_iter()
            .flatten()
            .any(|expected| expected != &actual)
        {
            return Err(s3_error!(BadDigest));
        }
        Ok(())
    }

    pub(super) async fn cleanup_batch(&self, store: &Arc<ECStore>) -> (u64, bool) {
        // Progress is persisted after each small batch. Once cleanup starts
        // the part map is immutable and missing prior chunks are harmless.
        let mut next = self.cleanup_cursor;
        let mut skip = next;
        for part in self.parts.values().chain(self.pending.values().map(|p| &p.part)) {
            let count = part.size.div_ceil(CHUNK as u64);
            if skip >= count {
                skip -= count;
                continue;
            }
            let root = Stage::prefix(self.key, part);
            for index in skip..count {
                if next - self.cleanup_cursor >= 32 {
                    return (next, false);
                }
                match com::delete_config(store.clone(), &format!("{root}{index:06}")).await {
                    Ok(()) | Err(StorageError::ConfigNotFound) => next += 1,
                    Err(_) => return (next, false),
                }
            }
            skip = 0;
        }
        (next, skip == 0)
    }
}

async fn receive(mut body: rustfs_s3_types::Body, part: &Part, destination: Option<(&Stage, &WriteCommitGuard)>) -> S3Result<()> {
    let mut hash = Sha256::new();
    let mut remaining = part.size;
    let mut index = 0;
    let mut chunk = BytesMut::new();
    loop {
        let frame = tokio::time::timeout(READ_TIMEOUT, body.frame())
            .await
            .map_err(|_| s3_error!(RequestTimeout))?;
        let Some(frame) = frame else { break };
        let bytes = frame
            .map_err(|_| s3_error!(InvalidRequest))?
            .into_data()
            .map_err(|_| s3_error!(InvalidRequest))?;
        remaining = remaining
            .checked_sub(bytes.len() as u64)
            .ok_or_else(|| s3_error!(EntityTooLarge))?;
        hash.update(&bytes);
        if let Some((stage, guard)) = destination {
            let mut source = bytes.as_ref();
            while !source.is_empty() {
                let take = source.len().min(CHUNK - chunk.len());
                chunk.extend_from_slice(&source[..take]);
                source = &source[take..];
                if chunk.len() == CHUNK {
                    if guard.is_lock_lost() {
                        return Err(unavailable());
                    }
                    stage.write(index, chunk.split().freeze()).await?;
                    index += 1;
                }
            }
        }
    }
    if remaining != 0 {
        return Err(s3_error!(IncompleteBody));
    }
    if faster_hex::hex_string(&hash.finalize()) != part.sha256 {
        return Err(s3_error!(BadDigest));
    }
    if let Some((stage, guard)) = destination
        && !chunk.is_empty()
    {
        if guard.is_lock_lost() {
            return Err(unavailable());
        }
        stage.write(index, chunk.freeze()).await?;
    }
    Ok(())
}

impl Claim {
    pub(super) async fn write(
        &mut self,
        req: &mut AdminRequest,
        body: rustfs_s3_types::Body,
        number: u32,
        digest: String,
    ) -> S3Result<Value> {
        let row = self.session()?;
        row.active()?;
        let size = row.plan.bytes(number)?;
        row.authorize_part(req, &self.store, number, &digest).await?;
        protocol::check_length(req.headers(), size)?;
        if let Some(existing) = row.parts.get(&number) {
            if existing.sha256 != digest {
                return Err(conflict());
            }
            receive(body, existing, None).await?;
            row.key.reauthorize(req, &self.store).await?;
            row.authorize_part(req, &self.store, number, &digest).await?;
            return Ok(existing.render());
        }
        if let Some(pending) = row.pending.get(&number) {
            let part = &pending.part;
            if pending.native_started {
                if part.sha256 != digest {
                    return Err(conflict());
                }
                receive(body, part, None).await?;
                row.key.reauthorize(req, &self.store).await?;
                let envelope = row.authorize_part(req, &self.store, number, &digest).await?;
                let mut confirmed = part.clone();
                confirmed.native_etag = Some(match row.confirm_part(&self.store, part).await {
                    Ok(etag) => etag,
                    Err(_) => {
                        if !self
                            .store
                            .admin_multipart_part_available(
                                &row.plan.bucket,
                                &row.plan.file.object,
                                row.incarnation,
                                row.allocation,
                                row.created,
                                number as usize,
                            )
                            .await
                            .map_err(|_| unavailable())?
                        {
                            return Err(unavailable());
                        }
                        // Only a quorum still able to admit this ordinal may
                        // restart an attempt that did not reach native rename.
                        // Read the immutable original body, never replacement bytes.
                        row.active()?;
                        self.held()?;
                        row.native_part(req, envelope, part, row.staged_body(req, &self.store, part)?)
                            .await?
                    }
                });
                return self.acknowledge(confirmed).await;
            }
            cleanup_part(&self.store, row.key, part).await?;
        }
        let mut part = Part {
            number,
            size,
            sha256: digest.clone(),
            stage: Uuid::new_v4(),
            native_etag: None,
        };
        let stage = Stage::new(req, &self.store, row.key, &part)?;
        self.session_mut()?.pending.insert(
            number,
            Pending {
                part: part.clone(),
                native_started: false,
            },
        );
        self.save().await?;
        if let Err(error) = receive(body, &part, Some((&stage, &self.guard))).await {
            self.held()?;
            if cleanup_part(&self.store, self.session()?.key, &part).await.is_ok() {
                self.session_mut()?.pending.remove(&number);
                self.save().await?;
            }
            return Err(error);
        }
        let row = self.session()?;
        row.key.reauthorize(req, &self.store).await?;
        let envelope = row.authorize_part(req, &self.store, number, &digest).await?;
        row.active()?;
        if row.plan.multipart() {
            let body = row.staged_body(req, &self.store, &part)?;
            self.session_mut()?
                .pending
                .get_mut(&number)
                .ok_or_else(unavailable)?
                .native_started = true;
            self.save().await?;
            self.held()?;
            #[cfg(test)]
            super::tests::disconnect(self.session()?.key.id, super::tests::Cut::BeforePart)?;
            part.native_etag = Some(self.session()?.native_part(req, envelope, &part, body).await?);
            #[cfg(test)]
            super::tests::disconnect(self.session()?.key.id, super::tests::Cut::AfterPart)?;
        }
        self.acknowledge(part).await
    }

    async fn acknowledge(&mut self, part: Part) -> S3Result<Value> {
        let result = part.render();
        let row = self.session_mut()?;
        row.active()?;
        row.pending.remove(&part.number);
        row.parts.insert(part.number, part);
        row.parts_revision = Uuid::new_v4();
        self.save().await?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_upload_sweep_retires_expired_private_chunks_without_abort() {
        crate::app::gating_test_env::run_isolated_root_test("object-upload-cleanup", || async {
            let dir = tempfile::tempdir().unwrap();
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(dir.path())
                .init_bucket_metadata(true)
                .build()
                .await;
            let store = env.ecstore;
            let mut session = super::super::tests::open(3);
            session.key.deployment = store.id;
            session.created -= Duration::hours(25);
            let key = session.key;
            let part = Part {
                number: 1,
                size: 3,
                sha256: faster_hex::hex_string(&Sha256::digest(b"abc")),
                stage: Uuid::new_v4(),
                native_etag: None,
            };
            let location = format!("{}000000", Stage::prefix(key, &part));
            com::save_config_with_opts_quiet(
                store.clone(),
                &location,
                b"opaque chunk".to_vec(),
                &StorageObjectOptions::default(),
            )
            .await
            .unwrap();
            session.parts.insert(1, part);
            let current = store.clone();
            with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
                let mut claim = Claim::acquire(current, guard, key).await?;
                claim.row = Some(session);
                claim.save().await
            })
            .await
            .unwrap()
            .unwrap();
            assert!(sweep(store.clone(), None).await.unwrap().is_none());
            let (row, _) = key.read(&store).await.unwrap().unwrap();
            assert!(row.retired);
            assert!(row.parts.is_empty());
            assert!(row.cancellation.is_none());
            assert_eq!(row.render().unwrap()["state"], "EXPIRED");
            assert!(row.active().is_err());
            assert!(row.cancel_condition().is_ok());
            assert!(matches!(com::read_config(store, &location).await, Err(StorageError::ConfigNotFound)));
        });
    }

    #[tokio::test]
    async fn object_upload_replay_checks_every_body_byte() {
        let part = Part {
            number: 1,
            size: 3,
            sha256: faster_hex::hex_string(&Sha256::digest(b"abc")),
            stage: Uuid::new_v4(),
            native_etag: None,
        };
        receive("abc".into(), &part, None).await.unwrap();
        for invalid in ["ab", "abcd", "abd"] {
            assert!(receive(invalid.into(), &part, None).await.is_err());
        }
        let interrupted = rustfs_s3_types::Body::from_stream(futures_util::stream::iter([
            Ok(Bytes::from_static(b"abc")),
            Err(std::io::Error::other("interrupted")),
        ]));
        assert!(receive(interrupted, &part, None).await.is_err());
    }
}
